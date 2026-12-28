"""notes/12-query-execution.md 의 증거. /api/ds/query 의 data frame, step/매크로 계산, instant, 오류, 서버측 표현식(__expr__), 리소스/프록시 API."""
import time

import pytest

from conftest import PROM_URL, GrafanaError

DS = {"type": "prometheus", "uid": "prom-main"}
EXPR = {"type": "__expr__", "uid": "__expr__"}


def query(grafana, expr, from_="now-1h", to="now", **kw):
    """패널 하나의 쿼리 A 를 보낸다. (status, results.A)"""
    q = {"refId": "A", "datasource": DS, "expr": expr, "range": True, "intervalMs": 15000, "maxDataPoints": 240, **kw}
    r = grafana.req("POST", "/api/ds/query", json={"from": from_, "to": to, "queries": [q]}, ok=None)
    return r.status_code, r.json()["results"]["A"]


def executed(res):
    return res["frames"][0]["schema"]["meta"]["executedQueryString"]


def step_of(res):
    return executed(res).split("Step: ")[1]


def test_data_frame_shape(grafana):
    st, res = query(grafana, 'up{job="prometheus"}')
    assert st == 200 and res["status"] == 200
    (frame,) = res["frames"]                                                     # 시계열마다 frame 하나 (timeseries-multi)
    schema, data = frame["schema"], frame["data"]
    assert schema["refId"] == "A" and schema["meta"]["type"] == "timeseries-multi" and schema["meta"]["custom"]["resultType"] == "matrix"
    assert executed(res) == 'Expr: up{job="prometheus"}\nStep: 15s'
    t, v = schema["fields"]
    assert t == {"name": "Time", "type": "time", "typeInfo": {"frame": "time.Time"}, "config": {"interval": 15000}}
    assert v["name"] == "up" and v["type"] == "number" and v["labels"] == {"__name__": "up", "instance": "localhost:9090", "job": "prometheus"}
    assert v["config"]["displayNameFromDS"] == 'up{instance="localhost:9090", job="prometheus"}'
    times, values = data["values"]                                              # 열 지향: values[열][행]
    assert len(times) == len(values) == 241 and all(b - a == 15000 for a, b in zip(times, times[1:]))   # 1h/15s + 1, ms 단위
    assert set(values) == {1}


@pytest.mark.parametrize("kw, from_, step", [
    ({}, "now-1h", "15s"),                                          # 1h / 240 = 15s
    ({"intervalMs": 1000}, "now-1h", "15s"),                        # intervalMs 가 작아도 maxDataPoints 가 막는다
    ({"intervalMs": 1000, "maxDataPoints": 100000}, "now-5m", "1s"),   # 데이터소스 timeInterval(5s) 은 서버 하한이 아니다 (프런트가 intervalMs 를 계산할 때 쓴다)
    ({"intervalMs": 60000}, "now-1h", "1m0s"),                      # 프런트가 계산해 준 intervalMs 는 올려 쓴다
    ({"maxDataPoints": 10}, "now-1h", "5m0s"),                      # 360s → "보기 좋은" 값으로 올림
    ({}, "now-7d", "30m0s"),                                        # 7d/240 = 42m → 30m
    ({"interval": "1m"}, "now-1h", "1m0s"),                         # 쿼리의 Min step
    ({"interval": "1m", "maxDataPoints": 10}, "now-1h", "5m0s"),    # Min step 은 하한일 뿐
])
def test_step_calculation(grafana, kw, from_, step):
    st, res = query(grafana, "up", from_=from_, **kw)
    assert st == 200 and step_of(res) == step


def test_macros_are_interpolated_server_side(grafana):
    st, res = query(grafana, "rate(prometheus_http_requests_total[$__rate_interval])")
    assert executed(res).startswith("Expr: rate(prometheus_http_requests_total[20s])")     # max(4*5s, 15s+5s)
    st, res = query(grafana, "rate(x[$__rate_interval])", intervalMs=60000)
    assert executed(res).startswith("Expr: rate(x[1m5s])")                                # step 1m + scrape 5s
    st, res = query(grafana, "rate(x[$__interval]) $__interval_ms", intervalMs=60000)
    assert executed(res).startswith("Expr: rate(x[1m]) 60000")
    st, res = query(grafana, "x[$__range] $__range_s $__range_ms")
    assert executed(res).startswith("Expr: x[3600s] 3600 3600000")
    assert st == 400                                                                      # 치환은 됐지만 PromQL 로는 틀린 식


def test_instant_query(grafana):
    st, res = query(grafana, 'up{job="prometheus"}', range=False, instant=True)
    (frame,) = res["frames"]
    assert frame["schema"]["meta"]["custom"]["resultType"] == "vector"
    times, values = frame["data"]["values"]
    assert len(times) == 1 and values == [1] and abs(times[0] / 1000 - time.time()) < 60     # to 시각 하나
    # range + instant 둘 다 켜면 frame 이 둘 (matrix + vector)
    st, res = query(grafana, 'up{job="prometheus"}', range=True, instant=True)
    assert sorted(f["schema"]["meta"]["custom"]["resultType"] for f in res["frames"]) == ["matrix", "vector"]   # 순서는 보장 안 됨(동시 실행)


def test_errors_and_hidden_queries(grafana):
    st, res = query(grafana, "up{")
    assert st == 400 and res["status"] == 400 and res["errorSource"] == "downstream"
    assert "parse error" in res["error"] and res["frames"][0]["data"]["values"] == []          # 빈 frame + executedQueryString 은 남는다
    # 여러 쿼리 중 하나만 틀리면 전체는 400 이지만 다른 refId 는 정상
    r = grafana.req("POST", "/api/ds/query", json={"from": "now-5m", "to": "now", "queries": [
        {"refId": "A", "datasource": DS, "expr": "up{", "range": True, "intervalMs": 15000, "maxDataPoints": 100},
        {"refId": "B", "datasource": DS, "expr": 'up{job="prometheus"}', "range": True, "intervalMs": 15000, "maxDataPoints": 100}]}, ok=None)
    assert r.status_code == 400 and r.json()["results"]["B"]["status"] == 200 and r.json()["results"]["A"]["status"] == 400
    # hide: true 는 프런트엔드 규약이라 서버는 그대로 실행한다
    st, res = query(grafana, "up", hide=True)
    assert st == 200 and len(res["frames"]) > 0
    # 없는 데이터소스 uid
    r = grafana.req("POST", "/api/ds/query", json={"from": "now-5m", "to": "now", "queries": [{"refId": "A", "datasource": {"uid": "nope"}, "expr": "up"}]}, ok=None)
    assert r.status_code == 404 and "not found" in r.text.lower()


def test_multiple_datasources_in_one_request(grafana):
    r = grafana.post("/api/ds/query", {"from": "now-5m", "to": "now", "queries": [
        {"refId": "A", "datasource": DS, "expr": 'count(up{job="prometheus"})', "range": False, "instant": True},
        {"refId": "B", "datasource": {"type": "prometheus", "uid": "prom-remote"}, "expr": 'count(up{job="prometheus"})', "range": False, "instant": True}]})
    assert r["results"]["A"]["frames"][0]["data"]["values"][1] == [1]
    assert r["results"]["B"]["frames"][0]["data"]["values"][1][0] >= 1            # remote write 로 받은 up (+ 자기 스크레이프) 이 있다
    assert r["results"]["B"]["frames"][0]["schema"]["fields"][1]["labels"] == {}  # count 라 레이블 없음


def test_server_side_expressions(grafana):
    def expr(ref, **kw):
        return {"refId": ref, "datasource": EXPR, **kw}
    r = grafana.post("/api/ds/query", {"from": "now-5m", "to": "now", "queries": [
        {"refId": "A", "datasource": DS, "expr": 'up{job=~"prometheus|node"}', "range": True, "intervalMs": 15000, "maxDataPoints": 100},
        {"refId": "Z", "datasource": DS, "expr": 'up{job="prometheus"} * 10', "range": True, "intervalMs": 15000, "maxDataPoints": 100},
        expr("B", type="math", expression="$A * 100"),
        expr("C", type="reduce", expression="B", reducer="last"),
        expr("D", type="threshold", expression="C", conditions=[{"evaluator": {"type": "gt", "params": [50]}}]),
        expr("E", type="resample", expression="A", window="1m", downsampler="mean", upsampler="pad"),
        expr("F", type="math", expression="$A + $Z"),                             # 레이블이 같은 시계열끼리 결합
        expr("G", type="reduce", expression="A", reducer="mean", settings={"mode": "dropNN"}),
    ]})
    res = r["results"]
    labels = lambda k: sorted(f["schema"]["fields"][-1]["labels"]["job"] for f in res[k]["frames"])
    last = lambda k: {f["schema"]["fields"][-1]["labels"]["job"]: f["data"]["values"][-1][-1] for f in res[k]["frames"]}
    assert labels("A") == ["node", "prometheus"]
    assert last("B") == {"node": 100, "prometheus": 100}                          # math 는 시계열마다 적용
    assert last("C") == {"node": 100, "prometheus": 100} and all(len(f["data"]["values"][0]) == 1 for f in res["C"]["frames"])   # reduce → 숫자 하나
    assert last("D") == {"node": 1, "prometheus": 1}                              # threshold → 0/1
    n_a = len(res["A"]["frames"][0]["data"]["values"][0]); n_e = len(res["E"]["frames"][0]["data"]["values"][0])
    assert n_a > n_e >= 5                                                          # 15s → 1m 리샘플
    assert labels("F") == ["prometheus"] and last("F") == {"prometheus": 11}      # node 는 Z 에 짝이 없어 빠진다
    assert last("G") == {"node": 1, "prometheus": 1}
    assert res["B"]["frames"][0]["schema"]["meta"]["type"] == "timeseries-multi"
    assert res["C"]["frames"][0]["schema"]["meta"]["type"] == "numeric-multi"


def test_resource_and_proxy_apis(grafana):
    # 변수(label_values) 가 쓰는 길: 데이터소스 플러그인의 리소스 핸들러가 Prometheus API 로 넘긴다
    vals = grafana.get("/api/datasources/uid/prom-main/resources/api/v1/label/job/values")
    assert vals["status"] == "success" and {"prometheus", "node", "learn-down"} <= set(vals["data"])
    series = grafana.req("POST", "/api/datasources/uid/prom-main/resources/api/v1/series", data={"match[]": 'up{job="prometheus"}'}).json()
    assert series["data"] == [{"__name__": "up", "instance": "localhost:9090", "job": "prometheus"}]
    meta = grafana.get("/api/datasources/uid/prom-main/resources/api/v1/metadata", metric="up")
    assert meta["status"] == "success"
    # 옛 프록시 경로: Grafana 가 자격 증명을 붙여 그대로 전달한다 (브라우저가 Prometheus 를 직접 못 봐도 된다)
    r = grafana.get("/api/datasources/proxy/uid/prom-main/api/v1/query", query='count(up{job="prometheus"})')
    assert r["status"] == "success" and r["data"]["result"][0]["value"][1] == "1"
    with pytest.raises(GrafanaError) as e:
        grafana.get("/api/datasources/proxy/uid/prom-main/-/reload")              # 접근 가능한 경로지만 lifecycle 은 POST 라야 한다
    assert e.value.status == 405
