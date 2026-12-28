"""notes/01-data-model.md 의 증거. 메트릭 타입/접미사/노출 포맷/레이블/카디널리티가 Prometheus 에 어떻게 저장되는지."""
import math
import time

import pytest
import requests
from prometheus_client import Counter, Enum, Gauge, Histogram, Info, Summary
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.openmetrics.parser import text_string_to_metric_families as om_families
from prometheus_client.parser import text_string_to_metric_families
from prometheus_client.registry import Collector

from conftest import wait_for


def families(text):
    return {f.name: f for f in text_string_to_metric_families(text)}


def om_text(app):
    return requests.get(f"{app.local_url}/metrics", headers={"Accept": "application/openmetrics-text; version=1.0.0"}, timeout=5).text


def test_counter_name_gets_total_suffix(prom, metrics_app):
    """Counter 이름 'learn_requests' → 노출/저장은 learn_requests_total (+ learn_requests_created)."""
    c = Counter("learn_requests", "요청 수", registry=metrics_app.registry)
    c.inc(3)
    text = metrics_app.scrape_text()
    assert "# TYPE learn_requests_total counter" in text
    assert "learn_requests_total 3.0" in text
    assert "learn_requests_created " in text               # 카운터가 시작된 시각(unix 초) 게이지
    # 텍스트 포맷 파서는 _created 를 별도 게이지 패밀리로 본다. OpenMetrics 파서는 카운터 패밀리 안의 샘플로 묶는다
    fams = families(text)
    assert {s.name for s in fams["learn_requests"].samples} == {"learn_requests_total"}
    assert fams["learn_requests_created"].type == "gauge"
    om = {f.name: f for f in om_families(om_text(metrics_app))}["learn_requests"]
    assert om.type == "counter" and {s.name for s in om.samples} == {"learn_requests_total", "learn_requests_created"}
    # 이름에 _total 을 이미 붙이면 두 번 붙지 않는다
    c2 = Counter("learn_hits_total", "x", registry=metrics_app.registry)
    c2.inc()
    assert "learn_hits_total_total" not in metrics_app.scrape_text()
    # Prometheus 에 저장된 이름
    assert prom.wait_value('learn_requests_total{job="learn-app"}', lambda v: v == 3.0) == 3.0
    assert prom.wait_present('learn_requests_created{job="learn-app"}')
    # 메타데이터는 OpenMetrics 로 긁었으므로 패밀리 이름(learn_requests) 으로 키가 잡힌다. _total 로 물으면 비어 있다
    assert prom.get("/api/v1/metadata", metric="learn_requests_total") == {}
    meta = prom.get("/api/v1/metadata", metric="learn_requests")
    assert meta["learn_requests"][0] == {"type": "counter", "help": "요청 수", "unit": ""}
    # 카운터는 줄일 수 없다
    with pytest.raises(ValueError):
        c.inc(-1)


def test_openmetrics_vs_text_format_negotiation(metrics_app):
    """같은 /metrics 가 Accept 헤더에 따라 두 포맷으로 나온다. Prometheus 는 OpenMetrics 를 먼저 요청한다."""
    url = f"{metrics_app.local_url}/metrics"
    text = requests.get(url, timeout=5)
    assert text.headers["Content-Type"].startswith("text/plain; version=0.0.4")
    om = requests.get(url, headers={"Accept": "application/openmetrics-text; version=1.0.0"}, timeout=5)
    assert om.headers["Content-Type"].startswith("application/openmetrics-text; version=1.0.0")
    assert om.text.rstrip().endswith("# EOF")               # OpenMetrics 는 끝 표식이 필수
    assert "# TYPE learn_requests counter" in om.text         # 패밀리 이름 (접미사 없음)
    assert "learn_requests_total 3.0" in om.text
    assert "# TYPE learn_requests_total counter" in text.text  # 옛 텍스트 포맷은 샘플 이름으로 TYPE 을 쓴다
    assert "# TYPE learn_requests_created gauge" in text.text  # 텍스트 포맷에선 _created 가 별도 게이지 패밀리


def test_gauge_and_set_to_current_time(prom, metrics_app):
    g = Gauge("learn_temp_celsius", "온도", registry=metrics_app.registry)
    g.set(21.5); g.inc(); g.dec(0.5)
    assert prom.wait_value('learn_temp_celsius{job="learn-app"}', lambda v: v == 22.0) == 22.0
    t = Gauge("learn_last_run_timestamp_seconds", "x", registry=metrics_app.registry)
    t.set_to_current_time()
    v = prom.wait_present('learn_last_run_timestamp_seconds{job="learn-app"}')[0]
    assert abs(float(v["value"][1]) - time.time()) < 30


def test_histogram_exposes_cumulative_buckets(prom, metrics_app):
    h = Histogram("learn_latency_seconds", "지연", registry=metrics_app.registry, buckets=(0.1, 0.5, 1.0))
    for x in (0.05, 0.3, 0.3, 2.0):
        h.observe(x)
    text = metrics_app.scrape_text()
    fam = families(text)["learn_latency_seconds"]
    assert fam.type == "histogram"
    buckets = {s.labels["le"]: s.value for s in fam.samples if s.name == "learn_latency_seconds_bucket"}
    assert buckets == {"0.1": 1.0, "0.5": 3.0, "1.0": 3.0, "+Inf": 4.0}      # 누적. +Inf == _count
    assert {s.name: s.value for s in fam.samples if s.name.endswith(("_count", "_sum"))} == \
           {"learn_latency_seconds_count": 4.0, "learn_latency_seconds_sum": pytest.approx(2.65)}
    assert prom.wait_value('learn_latency_seconds_bucket{job="learn-app",le="0.5"}', lambda v: v == 3.0) == 3.0
    assert prom.value('learn_latency_seconds_bucket{job="learn-app",le="+Inf"}') == prom.value('learn_latency_seconds_count{job="learn-app"}')
    # 기본 버킷은 .005 ~ 10 의 14개 + Inf
    assert len(Histogram.DEFAULT_BUCKETS) == 15 and Histogram.DEFAULT_BUCKETS[-1] == math.inf
    with pytest.raises(ValueError):
        Histogram("learn_bad_hist", "x", ["le"], registry=metrics_app.registry)   # le 는 예약 레이블


def test_summary_has_no_quantiles_in_python_client(prom, metrics_app):
    s = Summary("learn_req_size_bytes", "x", registry=metrics_app.registry)
    s.observe(100); s.observe(300)
    fam = {f.name: f for f in om_families(om_text(metrics_app))}["learn_req_size_bytes"]
    assert fam.type == "summary"
    assert {x.name for x in fam.samples} == {"learn_req_size_bytes_count", "learn_req_size_bytes_sum", "learn_req_size_bytes_created"}
    assert prom.wait_value('learn_req_size_bytes_sum{job="learn-app"}', lambda v: v == 400.0) == 400.0
    with pytest.raises(ValueError):
        Summary("learn_bad_summary", "x", ["quantile"], registry=metrics_app.registry)


def test_labels_children_and_cardinality(prom, metrics_app):
    c = Counter("learn_http_requests", "x", ["method", "code"], registry=metrics_app.registry)
    # 자식을 만들기 전엔 샘플이 없다 (HELP/TYPE 만)
    text = metrics_app.scrape_text()
    assert "# TYPE learn_http_requests_total counter" in text and "learn_http_requests_total{" not in text
    c.labels("GET", "200").inc(5)
    c.labels(method="POST", code="500").inc()
    c.labels("GET", "404")                                    # 0 으로 미리 만들기 (rate 가 0 부터 보이게)
    text = metrics_app.scrape_text()
    assert 'learn_http_requests_total{code="200",method="GET"} 5.0' in text     # 레이블은 이름순 정렬
    assert 'learn_http_requests_total{code="404",method="GET"} 0.0' in text
    wait_for(lambda: len(prom.query('learn_http_requests_total{job="learn-app"}')) == 3, what="3 series")
    assert prom.value('sum(learn_http_requests_total{job="learn-app"})') == 6.0
    with pytest.raises(ValueError):
        c.labels("GET")                                       # 레이블 수가 안 맞으면 오류
    with pytest.raises(ValueError):
        Counter("learn_reserved", "x", ["__secret"], registry=metrics_app.registry)   # __ 로 시작하는 레이블은 예약
    # 카디널리티: 레이블 값 하나 = 시계열 하나. 50 개 값 → 50 시계열
    card = Gauge("learn_card", "x", ["id"], registry=metrics_app.registry)
    for i in range(50):
        card.labels(str(i)).set(i)
    assert prom.wait_value('count(learn_card{job="learn-app"})', lambda v: v == 50.0) == 50.0
    # 이번 스크레이프에서 새로 생긴 시계열 수를 Prometheus 가 세어 준다
    assert prom.value(f'max_over_time(scrape_series_added{{job="learn-app",instance="{metrics_app.address}"}}[30s])') >= 50


def test_info_and_enum(prom, metrics_app):
    i = Info("learn_build", "빌드 정보", registry=metrics_app.registry)
    i.info({"version": "1.2.3", "commit": "abc"})
    e = Enum("learn_state", "상태", states=["starting", "running", "stopped"], registry=metrics_app.registry)
    e.state("running")
    text = metrics_app.scrape_text()
    assert 'learn_build_info{commit="abc",version="1.2.3"} 1.0' in text     # Info = 값이 1 인 게이지 + 레이블
    assert 'learn_state{learn_state="running"} 1.0' in text and 'learn_state{learn_state="stopped"} 0.0' in text
    # OpenMetrics 로는 info/stateset 타입
    om = requests.get(f"{metrics_app.local_url}/metrics", headers={"Accept": "application/openmetrics-text; version=1.0.0"}, timeout=5).text
    assert "# TYPE learn_build info" in om and "# TYPE learn_state stateset" in om
    assert prom.wait_value('learn_build_info{job="learn-app",version="1.2.3"}', lambda v: v == 1.0) == 1.0
    assert prom.value('learn_state{job="learn-app",learn_state="running"}') == 1.0
    # 조인 패턴: info 메트릭의 레이블을 다른 메트릭에 붙인다
    r = prom.query('learn_temp_celsius{job="learn-app"} * on(job, instance) group_left(version) learn_build_info{job="learn-app"}')
    assert r and r[0]["metric"]["version"] == "1.2.3"


def test_unit_suffix_and_openmetrics_unit_line(metrics_app):
    c = Counter("learn_sent", "x", unit="bytes", registry=metrics_app.registry)
    c.inc(10)
    om = requests.get(f"{metrics_app.local_url}/metrics", headers={"Accept": "application/openmetrics-text; version=1.0.0"}, timeout=5).text
    assert "# UNIT learn_sent_bytes bytes" in om and "learn_sent_bytes_total 10.0" in om   # 이름_단위_total
    # 0.27 클라이언트는 UTF-8 이름을 허용하므로 '-' 가 든 이름도 오류가 아니다 (옛 버전은 ValueError)
    Counter("learn_bad-name", "x", registry=metrics_app.registry).inc()
    assert "learn_bad_name_total 1.0" in metrics_app.scrape_text()          # 옛 포맷으로 노출할 땐 _ 로 치환


def test_exposed_timestamps_are_honored(prom, metrics_app):
    """노출 포맷의 타임스탬프(ms) 는 honor_timestamps(기본 true) 로 그대로 저장된다. 없으면 스크레이프 시각."""
    fixed = int(time.time()) - 60

    class Fixed(Collector):
        def collect(self):
            g = GaugeMetricFamily("learn_fixed_ts", "x")
            g.add_metric([], 7, timestamp=fixed)
            yield g
    metrics_app.registry.register(Fixed())
    assert f"learn_fixed_ts 7.0 {fixed * 1000}" in metrics_app.scrape_text()
    # 같은 모듈의 이전 실행이 남긴 시계열이 5분 lookback 안에 남아 있을 수 있어 instance 로 좁힌다 (02장 staleness)
    me = f'job="learn-app",instance="{metrics_app.address}"'
    assert prom.wait_value(f'timestamp(learn_fixed_ts{{{me}}})', lambda v: v == fixed, timeout=20) == fixed
    # 스크레이프 시각이 붙는 보통 메트릭은 timestamp() 가 '지금' 근처
    now_ts = prom.value(f'timestamp(learn_temp_celsius{{{me}}})')
    assert abs(now_ts - time.time()) < 10


def test_float64_precision(prom, metrics_app):
    g = Gauge("learn_big", "x", registry=metrics_app.registry)
    g.set(2 ** 53 + 1)
    assert prom.wait_present('learn_big{job="learn-app"}')[0]["value"][1] == "9007199254740992"   # 샘플 값은 float64


def test_utf8_metric_names(prom, metrics_app):
    """3.x 는 UTF-8 메트릭/레이블 이름을 허용한다. 노출은 따옴표 표기, PromQL 도 {"이름"} 표기."""
    g = Gauge("learn.dotted/name", "x", ["label.with.dots"], registry=metrics_app.registry)
    g.labels("v").set(1)
    om = requests.get(f"{metrics_app.local_url}/metrics",
                      headers={"Accept": "application/openmetrics-text; version=1.0.0; escaping=allow-utf-8"}, timeout=5).text
    assert '{"learn.dotted/name","label.with.dots"="v"} 1.0' in om
    legacy = metrics_app.scrape_text()
    assert "learn_dotted_name" in legacy                      # 옛 클라이언트/포맷에는 _ 로 치환해 준다
    assert prom.wait_value('{"learn.dotted/name", job="learn-app"}', lambda v: v == 1.0) == 1.0
    (s,) = prom.query('{"learn.dotted/name", job="learn-app"}')
    assert s["metric"]["__name__"] == "learn.dotted/name" and s["metric"]["label.with.dots"] == "v"
