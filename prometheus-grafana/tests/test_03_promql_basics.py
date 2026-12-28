"""notes/03-promql-basics.md 의 증거. 셀렉터/연산자/벡터 매칭/집계/함수. 결정적 검증은 promtool test rules, 모양 검증은 live API."""
import math
import time

import pytest
from prometheus_client import Gauge

from conftest import expect, promql_test, wait_for

SERIES = [
    {"series": 'a{k="x"}', "values": "1 2 3 4 5"},          # 0m..4m
    {"series": 'a{k="y"}', "values": "10 20 30 40 50"},
    {"series": 'b{k="x"}', "values": "100 100 100 100 100"},
    {"series": 'b{k="z"}', "values": "7 7 7 7 7"},
    {"series": 'info{k="x", owner="alice"}', "values": "1 1 1 1 1"},
    {"series": 'info{k="y", owner="bob"}', "values": "1 1 1 1 1"},
    {"series": 'req{k="x", path="/a"}', "values": "1 1 1 1 1"},
    {"series": 'req{k="x", path="/b"}', "values": "2 2 2 2 2"},
]


@pytest.fixture(scope="module")
def wd(tmp_path_factory):
    return tmp_path_factory.mktemp("promql03")


def test_promtool_harness_detects_mismatch(wd):
    """틀린 기대값은 promtool 이 잡아낸다 (이 장의 검증 도구가 정말 검증하는지)."""
    r = promql_test(wd, SERIES, [{"expr": 'a{k="x"}', "eval_time": "2m", "exp_samples": [{"labels": 'a{k="x"}', "value": 999}]}])
    out = r.stdout + r.stderr
    assert r.returncode != 0 and "exp:" in out and "got:" in out            # 실패 내역은 stderr 로 온다
    expect(wd, SERIES, 'a{k="x"}', "2m", [('a{k="x"}', 3)])


def test_selectors_and_matchers(wd):
    expect(wd, SERIES, 'a{k=~"x|y"}', "0m", [('a{k="x"}', 1), ('a{k="y"}', 10)])
    expect(wd, SERIES, 'a{k=~"x"}', "0m", [('a{k="x"}', 1)])                   # 정규식은 전체 일치 (x 만, xy 아님)
    expect(wd, SERIES, 'a{k!="x"}', "0m", [('a{k="y"}', 10)])
    expect(wd, SERIES, '{__name__=~"a|b", k="x"}', "0m", [('a{k="x"}', 1), ('b{k="x"}', 100)])
    expect(wd, SERIES, 'req{path=""}', "0m", [])                                 # 빈 문자열 matcher = 레이블 없음. req 는 모두 path 가 있다
    expect(wd, SERIES, 'a{path=""}', "0m", [('a{k="x"}', 1), ('a{k="y"}', 10)])  # a 엔 path 가 없으므로 매치
    expect(wd, SERIES, 'a{owner!=""}', "0m", [])
    # lookback: 마지막 샘플(4m) 뒤 5분 안이면 보이고, 넘으면 사라진다
    expect(wd, SERIES, 'a{k="x"}', "8m", [('a{k="x"}', 5)])
    expect(wd, SERIES, 'a{k="x"}', "9m1s", [])


def test_offset_and_at_modifiers(wd, prom):
    expect(wd, SERIES, 'a{k="x"} offset 2m', "4m", [('a{k="x"}', 3)])
    expect(wd, SERIES, 'a{k="x"} @ 60', "4m", [('a{k="x"}', 2)])                 # @ 는 절대 unix 초 (테스트 시계는 0 부터)
    # promtool 단위 테스트는 eval_time 까지의 샘플만 '존재' 하는 가상 시계다. eval_time 뒤를 보는 @ / 음수 offset 은 마지막 값으로 잘린다
    expect(wd, SERIES, 'a{k="x"} @ 240', "3m", [('a{k="x"}', 4)])
    expect(wd, SERIES, 'a{k="x"} offset -1m', "2m", [('a{k="x"}', 3)])
    # 그래서 @ 와 offset 의 결합 순서는 실제 서버에서 timestamp() 로 본다: 어느 순서로 써도 "@ 시각에서 offset 만큼 더 과거"
    t = int(time.time()) - 60
    base = prom.value(f'timestamp(up{{job="prometheus"}} @ {t})')
    assert t - 5 < base <= t
    for expr in (f'up{{job="prometheus"}} @ {t} offset 30s', f'up{{job="prometheus"}} offset 30s @ {t}'):
        assert t - 35 < prom.value(f"timestamp({expr})") <= t - 30, expr
    # 음수 offset = 미래 방향 (3.x 기본 허용). 단독으로는 평가 시각을 앞으로 민다
    assert prom.value(f'timestamp(up{{job="prometheus"}} @ {t + 30})') > t + 20
    assert prom.value('timestamp(up{job="prometheus"} offset -30s)') > time.time() - 10      # "지금+30s" 에서 본 최신 샘플 = 최신 샘플
    # 관찰(3.17): @ 와 음수 offset 을 함께 쓰면 @ 시각 이후의 샘플은 보이지 않는다 (@ 시각이 데이터 상한으로 잡힌다)
    assert t - 5 < prom.value(f'timestamp(up{{job="prometheus"}} @ {t} offset -30s)') <= t


def test_binary_ops_drop_name_and_match_labels(wd):
    # 산술 결과엔 메트릭 이름이 없다
    expect(wd, SERIES, 'a{k="x"} * 2', "0m", [('{k="x"}', 2)])
    # 벡터끼리는 레이블 집합이 '완전히 같은' 쌍만 계산된다: k=x 만 양쪽에 있다
    expect(wd, SERIES, "a + b", "0m", [('{k="x"}', 101)])
    # k 를 무시하면 좌우 모두 {} 가 여러 개 → 다대다 오류
    r = promql_test(wd, SERIES, [{"expr": "a + ignoring(k) b", "eval_time": "0m", "exp_samples": []}])
    assert "many-to-many matching not allowed" in r.stdout + r.stderr
    expect(wd, SERIES, 'a{k="x"} + ignoring(k) b{k="z"}', "0m", [("{}", 8)])     # 1:1 이면 무시한 레이블은 결과에서 빠진다
    expect(wd, SERIES, 'a{k="x"} + on() b{k="z"}', "0m", [("{}", 8)])
    # group_left: 다대일. req{k, path} 는 여러 개, info{k} 는 하나 → 왼쪽 기준, owner 레이블을 복사
    expect(wd, SERIES, "req * on(k) group_left(owner) info", "0m",
           [('{k="x", path="/a", owner="alice"}', 1), ('{k="x", path="/b", owner="alice"}', 2)])
    r = promql_test(wd, SERIES, [{"expr": "req * on(k) info", "eval_time": "0m", "exp_samples": []}])
    assert "group_left/group_right" in r.stdout + r.stderr                       # 지정 없이 다대일이면 오류
    # 비교: 필터(값 유지) vs bool(0/1)
    expect(wd, SERIES, "a > 5", "0m", [('a{k="y"}', 10)])                        # 비교 필터는 이름을 유지한다
    expect(wd, SERIES, "a > bool 5", "0m", [('{k="x"}', 0), ('{k="y"}', 1)])
    # 집합 연산
    expect(wd, SERIES, "a and b", "0m", [('a{k="x"}', 1)])                       # b 에 같은 레이블이 있는 a
    expect(wd, SERIES, "a unless b", "0m", [('a{k="y"}', 10)])
    expect(wd, SERIES, "a or b", "0m", [('a{k="x"}', 1), ('a{k="y"}', 10), ('b{k="z"}', 7)])   # b{k="x"} 는 a 쪽이 이김
    # 스칼라 연산과 우선순위
    expect(wd, SERIES, "2 * 3 ^ 2", "0m", [("{}", 18)])
    expect(wd, SERIES, "2 ^ 3 ^ 2", "0m", [("{}", 512)])                         # ^ 는 우결합
    expect(wd, SERIES, "7 % 3 + 10 atan2 0", "0m", [("{}", 1 + math.atan2(10, 0))])


def test_aggregations(wd):
    expect(wd, SERIES, "sum(a)", "0m", [("{}", 11)])
    expect(wd, SERIES, "sum by (k) (a)", "0m", [('{k="x"}', 1), ('{k="y"}', 10)])
    expect(wd, SERIES, "sum without (path) (req)", "0m", [('{k="x"}', 3)])
    expect(wd, SERIES, "count(a)", "0m", [("{}", 2)])
    expect(wd, SERIES, "avg(a)", "0m", [("{}", 5.5)])
    expect(wd, SERIES, "topk(1, a)", "0m", [('a{k="y"}', 10)])                   # topk/bottomk 는 이름을 유지
    expect(wd, SERIES, "bottomk(1, a)", "0m", [('a{k="x"}', 1)])
    expect(wd, SERIES, 'count_values("val", b)', "0m", [('{val="100"}', 1), ('{val="7"}', 1)])
    expect(wd, SERIES, "quantile(0.5, b)", "0m", [("{}", 53.5)])                 # 두 값(7,100) 의 중앙값은 선형 보간
    expect(wd, SERIES, "group(a)", "0m", [("{}", 1)])
    expect(wd, SERIES, "max(a) - min(a)", "0m", [("{}", 9)])
    expect(wd, SERIES, "sum by (k) (a) / on(k) group_left sum by (k) (b)", "0m", [('{k="x"}', 0.01)])


def test_label_functions_absent_vector(wd):
    expect(wd, SERIES, 'label_replace(a, "kk", "$1-copy", "k", "(.*)")', "0m",
           [('a{k="x", kk="x-copy"}', 1), ('a{k="y", kk="y-copy"}', 10)])
    expect(wd, SERIES, 'label_replace(a, "kk", "never", "k", "zzz")', "0m", [('a{k="x"}', 1), ('a{k="y"}', 10)])   # 안 맞으면 그대로
    expect(wd, SERIES, 'label_join(req, "kp", "/", "k", "path")', "0m",
           [('req{k="x", path="/a", kp="x//a"}', 1), ('req{k="x", path="/b", kp="x//b"}', 2)])
    expect(wd, SERIES, "absent(nothing)", "0m", [("{}", 1)])
    expect(wd, SERIES, 'absent(nothing{job="api", k=~"x"})', "0m", [('{job="api"}', 1)])   # = matcher 레이블만 결과에 붙는다
    expect(wd, SERIES, "absent(a)", "0m", [])
    expect(wd, SERIES, "vector(1)", "0m", [("{}", 1)])
    expect(wd, SERIES, "scalar(sum(a)) * 2", "0m", [("{}", 22)])
    expect(wd, SERIES, "sort_desc(a)", "0m", [('a{k="y"}', 10), ('a{k="x"}', 1)])
    expect(wd, SERIES, "clamp(a, 2, 4)", "0m", [('{k="x"}', 2), ('{k="y"}', 4)])
    expect(wd, SERIES, "round(a / 3, 0.5)", "0m", [('{k="x"}', 0.5), ('{k="y"}', 3.5)])


def test_range_selector_is_left_open_in_v3(wd):
    """3.x: a[2m] 는 (t-2m, t] — 정확히 t-2m 에 있는 샘플은 빠진다. 2.x 는 [t-2m, t] 였다."""
    expect(wd, SERIES, 'count_over_time(a{k="x"}[2m])', "2m", [('{k="x"}', 2)])       # 1m, 2m 의 2개 (0m 제외)
    expect(wd, SERIES, 'count_over_time(a{k="x"}[2m1ms])', "2m", [('{k="x"}', 3)])
    expect(wd, SERIES, 'sum_over_time(a{k="x"}[5m])', "4m", [('{k="x"}', 15)])         # (-1m, 4m] = 0m..4m 전부
    expect(wd, SERIES, 'last_over_time(a{k="x"}[1h])', "10m", [('a{k="x"}', 5)])        # _over_time 중 이름을 유지하는 건 last_over_time 뿐
    expect(wd, SERIES, 'max_over_time(a{k="x"}[1h])', "10m", [('{k="x"}', 5)])


def test_nan_inf_and_empty_results(wd, prom):
    expect(wd, SERIES, "1 / 0", "0m", [("{}", float("inf"))])
    expect(wd, SERIES, "-1 / 0", "0m", [("{}", float("-inf"))])
    r = promql_test(wd, SERIES, [{"expr": "(0 / 0) == (0 / 0)", "eval_time": "0m", "exp_samples": []}])
    assert "comparisons between scalars must use BOOL modifier" in r.stderr   # 스칼라끼리 필터 비교는 문법 오류
    expect(wd, SERIES, "(0 / 0) == bool (0 / 0)", "0m", [("{}", 0)])          # NaN == NaN 은 거짓
    expect(wd, SERIES, "vector(0 / 0) == vector(0 / 0)", "0m", [])            # 벡터 필터 비교에선 사라진다
    expect(wd, SERIES, "a / (b - 100)", "0m", [('{k="x"}', float("inf"))])      # 1/0
    # NaN 은 promtool 로 단정할 수 없다 (NaN != NaN 이라 기대값 비교가 항상 실패). 서버 JSON 표기로 본다
    r = promql_test(wd, SERIES, [{"expr": "0 / 0", "eval_time": "0m", "exp_samples": [{"labels": "{}", "value": float("nan")}]}])
    assert r.returncode != 0 and "exp: {} NaN" in r.stderr and "got: {} NaN" in r.stderr
    assert prom.query_full("0 / 0")["result"][1] == "NaN"
    assert prom.query_full("1 / 0")["result"][1] == "+Inf" and prom.query_full("-1 / 0")["result"][1] == "-Inf"
    assert prom.query_full("scalar(up)")["result"][1] == "NaN"                   # 시계열이 둘 이상이면 NaN


def test_live_api_shapes(prom, metrics_app):
    """같은 것을 실제 서버에서: JSON 의 NaN/Inf 표기, 이름 제거, query_range 의 step 정렬과 값 반복."""
    g = Gauge("learn_pq", "x", ["k"], registry=metrics_app.registry)
    g.labels("x").set(2); g.labels("y").set(0)
    me = f'instance="{metrics_app.address}"'
    wait_for(lambda: len(prom.query(f"learn_pq{{{me}}}")) == 2, what="2 series")
    r = prom.query_full(f"learn_pq{{{me}}} / learn_pq{{{me}}}")["result"]
    assert {s["metric"].get("__name__") for s in r} == {None}
    assert {s["metric"]["k"]: s["value"][1] for s in r} == {"x": "1", "y": "NaN"}
    # query_range: 타임스탬프는 start + i*step 으로 정렬되고, 샘플이 없는 step 은 lookback 으로 직전 값을 반복한다 (보간 없음)
    time.sleep(3)
    end = int(time.time()); start = end - 20
    (m,) = prom.query_range(f'learn_pq{{{me},k="x"}}', start, end, 5)
    ts = [p[0] for p in m["values"]]
    assert ts[-1] == end and all(x % 5 == end % 5 for x in ts)       # 격자 시각만 나온다. 시계열이 생기기 전의 격자점은 빠진다
    assert all(p[1] == "2" for p in m["values"])
    assert prom.query_range(f'learn_pq{{{me},k="x"}}', start, end - 6, 7) == []   # 격자(start,+7,+14=end-6) 에 샘플이 아직 없던 시각뿐이면 빈 결과
    (m,) = prom.query_range('up{job="prometheus"}', start, end, 10)   # 5s 간격 샘플을 10s step 으로: 격자 시각마다 직전 샘플
    assert [p[0] for p in m["values"]] == [start, start + 10, end]
    # step 이 lookback(5m) 보다 크면 중간이 비지 않고 각 step 시각에서 직전 5분을 본다
    (m2,) = prom.query_range('up{job="prometheus"}', end - 1200, end, 600)
    assert len(m2["values"]) == 3
    # 매트릭스 결과 타입
    assert prom.query_full("up[10s]")["resultType"] == "matrix"
