"""notes/05-histograms.md 의 증거. 고전 히스토그램의 histogram_quantile 보간, 집계 규칙, Summary 의 한계, NHCB 네이티브 히스토그램, exemplar."""
import time

import pytest
import requests
from prometheus_client import Counter, Histogram

from conftest import Target, expect, promql_test, wait_for

# 누적 버킷: (0,0.25]=1, (0.25,0.5]=2, (0.5,1]=0, (1,Inf)=1  → 총 4 (promtool 은 부동소수 정확 비교라 2진 분수 경계를 쓴다)
H = [
    {"series": 'h_bucket{le="0.25"}', "values": "1"},
    {"series": 'h_bucket{le="0.5"}', "values": "3"},
    {"series": 'h_bucket{le="1"}', "values": "3"},
    {"series": 'h_bucket{le="+Inf"}', "values": "4"},
    {"series": "h_count", "values": "4"},
    {"series": "h_sum", "values": "2.65"},
]


@pytest.fixture(scope="module")
def wd(tmp_path_factory):
    return tmp_path_factory.mktemp("promql05")


def test_histogram_quantile_interpolates_linearly(wd):
    # rank = 0.5*4 = 2 → (0.25,0.5] 버킷(누적 1→3) 의 절반 지점 = 0.375
    expect(wd, H, "histogram_quantile(0.5, h_bucket)", "0m", [("{}", 0.375)])
    # rank 0.4 → 첫 버킷: 하한은 0 으로 가정 → 0.25×0.4 = 0.1
    expect(wd, H, "histogram_quantile(0.1, h_bucket)", "0m", [("{}", 0.1)])
    # rank 3.96 → +Inf 버킷 → 마지막 유한 상한 1 을 돌려준다 (실제 값은 2.0 이었다). 분위수가 꼬리에 있으면 버킷 경계가 곧 답
    expect(wd, H, "histogram_quantile(0.99, h_bucket)", "0m", [("{}", 1)])
    expect(wd, H, "histogram_quantile(0.75, h_bucket)", "0m", [("{}", 0.5)])    # rank 3 = 정확히 0.5 버킷의 끝 → 그 버킷 상한 0.5 (다음 버킷 1 이 아니다)
    expect(wd, H, "histogram_quantile(1, h_bucket)", "0m", [("{}", 1)])
    expect(wd, H, "histogram_quantile(1.5, h_bucket)", "0m", [("{}", float("inf"))])
    expect(wd, H, "histogram_quantile(-1, h_bucket)", "0m", [("{}", float("-inf"))])
    # +Inf 버킷이 없으면 NaN (le 레이블 자체가 없는 경우와 달리 시계열은 남는다)
    r = promql_test(wd, H, [{"expr": 'histogram_quantile(0.5, h_bucket{le!="+Inf"})', "eval_time": "0m", "exp_samples": []}])
    assert "got: {} NaN" in r.stderr
    # 평균은 _sum/_count 로 정확하다
    expect(wd, H, "h_sum / h_count", "0m", [("{}", 0.6625)])


def test_aggregate_buckets_before_quantile(wd):
    """인스턴스가 여럿이면 분위수를 평균 내지 말고 버킷을 먼저 합친다."""
    two = [
        {"series": 'h_bucket{i="a", le="0.1"}', "values": "10"}, {"series": 'h_bucket{i="a", le="1"}', "values": "10"}, {"series": 'h_bucket{i="a", le="+Inf"}', "values": "10"},
        {"series": 'h_bucket{i="b", le="0.1"}', "values": "0"}, {"series": 'h_bucket{i="b", le="1"}', "values": "0"}, {"series": 'h_bucket{i="b", le="+Inf"}', "values": "90"},
    ]
    # a: 10개 전부 ≤0.1 (p50=0.05), b: 90개 전부 >1 (p50=1). 전체 100개의 p50 은 >1 구간 → 1
    expect(wd, two, "histogram_quantile(0.5, h_bucket)", "0m", [('{i="a"}', 0.05), ('{i="b"}', 1)])
    expect(wd, two, "avg(histogram_quantile(0.5, h_bucket))", "0m", [("{}", 0.525)])       # 틀린 답
    expect(wd, two, "histogram_quantile(0.5, sum by (le) (h_bucket))", "0m", [("{}", 1)])   # 맞는 답
    # by (le) 를 빼먹으면 le 가 사라져 계산 불가 → 빈 결과 + 경고
    expect(wd, two, "histogram_quantile(0.5, sum(h_bucket))", "0m", [])


def test_missing_le_warning_in_api(prom):
    r = prom.get("/api/v1/query", query='histogram_quantile(0.5, sum(prometheus_http_request_duration_seconds_bucket))')
    assert r["result"] == []
    body = prom.api("/api/v1/query", params={"query": 'histogram_quantile(0.5, sum(prometheus_http_request_duration_seconds_bucket))'}).json()
    assert any("le" in w for w in body.get("warnings", [])), body     # 3.x 는 warnings 배열로 알려준다


def test_live_classic_histogram_and_summary(prom, metrics_app):
    h = Histogram("learn_lat_seconds", "x", ["path"], registry=metrics_app.registry, buckets=(0.1, 0.5, 1.0))
    for p, xs in {"/a": (0.05, 0.3, 0.3, 2.0), "/b": (0.05, 0.05, 0.05, 0.05)}.items():
        for x in xs:
            h.labels(p).observe(x)
    me = f'instance="{metrics_app.address}"'
    prom.wait_value(f'learn_lat_seconds_count{{{me},path="/a"}}', lambda v: v == 4.0, timeout=15)
    assert prom.value(f'histogram_quantile(0.5, learn_lat_seconds_bucket{{{me},path="/a"}})') == pytest.approx(0.3)
    assert prom.value(f'histogram_quantile(0.5, sum by (le) (learn_lat_seconds_bucket{{{me}}}))') == pytest.approx(0.08)    # 8개 중 rank 4 → 첫 버킷(≤0.1 이 5개) 의 4/5 지점
    # Grafana/대시보드 관용구: 시간 창의 분위수는 rate 로 버킷 증가분을 먼저 낸다. 창 안에 관측이 없으면(증가 0) NaN
    time.sleep(3)
    (r,) = prom.query(f'histogram_quantile(0.9, sum by (le) (rate(learn_lat_seconds_bucket{{{me}}}[1m])))')
    assert r["value"][1] == "NaN"
    for _ in range(10):
        h.labels("/a").observe(0.7)
    time.sleep(3)
    (r,) = prom.query(f'histogram_quantile(0.9, sum by (le) (rate(learn_lat_seconds_bucket{{{me}}}[1m])))')
    assert 0.5 < float(r["value"][1]) <= 1.0                                 # 최근 1분 증가분은 전부 (0.5,1] 버킷


def test_nhcb_native_histogram_from_classic(prom, metrics_app):
    """convert_classic_histograms_to_nhcb: 같은 앱을 learn-nhcb 잡으로 긁으면 _bucket 시계열 대신 네이티브 히스토그램 하나로 저장된다."""
    h = Histogram("learn_nh_seconds", "x", registry=metrics_app.registry, buckets=(0.1, 0.5, 1.0))
    for x in (0.05, 0.3, 0.3, 2.0):
        h.observe(x)
    tg = Target("nhcb", metrics_app.address, {})
    me = f'job="learn-nhcb",instance="{metrics_app.address}"'
    try:
        (s,) = prom.wait_present(f"learn_nh_seconds{{{me}}}", timeout=20)
        assert "histogram" in s and "value" not in s                      # 결과 모양이 다르다
        ts, hist = s["histogram"]
        assert hist["count"] == "4" and hist["sum"] == "2.65"
        # buckets: [경계 규칙, 하한, 상한, 개수]. 고전 버킷 그대로 custom buckets, 누적이 아니라 구간별 개수. 첫 버킷 하한은 -Inf (le 는 "그 이하 전부")
        assert [(b[1], b[2], b[3]) for b in hist["buckets"]] == [("-Inf", "0.1", "1"), ("0.1", "0.5", "2"), ("1", "+Inf", "1")]   # 빈 버킷 (0.5,1] 은 생략
        assert prom.query(f"learn_nh_seconds_bucket{{{me}}}") == []       # 고전 시계열은 저장되지 않았다 (always_scrape_classic_histograms: false)
        assert prom.query(f"learn_nh_seconds_count{{{me}}}") == []
        # 전용 함수들
        assert prom.value(f"histogram_count(learn_nh_seconds{{{me}}})") == 4.0
        assert prom.value(f"histogram_sum(learn_nh_seconds{{{me}}})") == pytest.approx(2.65)
        assert prom.value(f"histogram_avg(learn_nh_seconds{{{me}}})") == pytest.approx(0.6625)
        assert prom.value(f"histogram_fraction(0, 0.5, learn_nh_seconds{{{me}}})") == pytest.approx(0.75)
        assert prom.value(f"histogram_quantile(0.5, learn_nh_seconds{{{me}}})") == pytest.approx(0.3)    # 같은 보간
        # 고전 쪽(learn-app 잡) 은 같은 데이터가 _bucket 으로 있다
        assert prom.value(f'learn_nh_seconds_bucket{{job="learn-app",instance="{metrics_app.address}",le="0.5"}}') == 3.0
        # 네이티브 히스토그램끼리는 레이블 없이도 합쳐진다 (sum by (le) 불필요)
        assert prom.value(f"histogram_count(sum(learn_nh_seconds{{{me}}}))") == 4.0
    finally:
        tg.remove()


def test_exemplars(prom, metrics_app):
    """exemplar 는 OpenMetrics 로만 노출되고, exemplar-storage 를 켠 Prometheus 가 저장해 /api/v1/query_exemplars 로 준다."""
    h = Histogram("learn_ex_seconds", "x", registry=metrics_app.registry, buckets=(0.5, 1.0))
    h.observe(0.3, exemplar={"trace_id": "abc123"})
    c = Counter("learn_ex_requests", "x", registry=metrics_app.registry)
    c.inc(exemplar={"trace_id": "def456", "span_id": "1"})
    text = metrics_app.scrape_text()
    assert "abc123" not in text                                            # 텍스트 포맷엔 없다
    om = requests.get(f"{metrics_app.local_url}/metrics", headers={"Accept": "application/openmetrics-text; version=1.0.0"}, timeout=5).text
    line = next(l for l in om.splitlines() if l.startswith('learn_ex_seconds_bucket{le="0.5"}'))
    assert '# {trace_id="abc123"} 0.3 ' in line                           # 값 뒤에 "# {레이블} 값 타임스탬프"
    assert any('learn_ex_requests_total 1.0 # {span_id="1",trace_id="def456"} 1.0' in l for l in om.splitlines())
    me = f'instance="{metrics_app.address}"'
    now = time.time()
    def fetch():
        return prom.get("/api/v1/query_exemplars", query=f"learn_ex_seconds_bucket{{{me}}}", start=now - 60, end=now + 60) or None
    ex = wait_for(fetch, timeout=20, what="exemplars")
    (entry,) = [e for e in ex if e["seriesLabels"].get("le") == "0.5"]
    assert entry["exemplars"][0]["labels"] == {"trace_id": "abc123"} and entry["exemplars"][0]["value"] == "0.3"
    # 너무 긴 exemplar 레이블(합계 128자 초과) 은 클라이언트가 거부한다
    with pytest.raises(ValueError):
        h.observe(0.1, exemplar={"trace_id": "x" * 129})
