"""notes/13-grafana-alerting.md 의 증거. Grafana 관리 알림 규칙(A→B→C), provisioning API, 평가 그룹/for/상태, contact point·policy·mute timing, 내장 Alertmanager silence, 이력, 데이터소스 관리 규칙 보기."""
import json
import time
import uuid

import pytest

from conftest import GRAFANA_WEBHOOK_PORT, HOST_FROM_CONTAINER, GrafanaError, wait_for

PROV = "/api/v1/provisioning"
EXPR_DS = "__expr__"
TAG = f"learn-13-{uuid.uuid4().hex[:6]}"


def rule_body(title, folder_uid, expr, *, for_="10s", threshold=0, labels=None, annotations=None, no_data="NoData", exec_err="Error", instant=True):
    return {
        "title": title, "ruleGroup": "learn-13", "folderUID": folder_uid, "condition": "C", "for": for_,
        "noDataState": no_data, "execErrState": exec_err,
        "labels": {"learn": TAG, **(labels or {})},
        "annotations": {"summary": "B={{ $values.B }} job={{ $labels.job }}", **(annotations or {})},
        "data": [
            {"refId": "A", "relativeTimeRange": {"from": 300, "to": 0}, "datasourceUid": "prom-main",
             "model": {"refId": "A", "expr": expr, "instant": instant, "range": not instant}},
            {"refId": "B", "datasourceUid": EXPR_DS, "model": {"refId": "B", "type": "reduce", "expression": "A", "reducer": "last"}},
            {"refId": "C", "datasourceUid": EXPR_DS, "model": {"refId": "C", "type": "threshold", "expression": "B",
                                                               "conditions": [{"evaluator": {"type": "gt", "params": [threshold]}}]}},
        ],
    }


@pytest.fixture(scope="module")
def setup(grafana, grafana_receiver):
    """폴더 + webhook contact point + 라우트(learn=<TAG> → webhook, group_wait 2s) + 평가 그룹 10s. 끝나면 전부 원상복구."""
    folder = grafana.post("/api/folders", {"title": f"alerts-{TAG}"})
    cp = grafana.post(f"{PROV}/contact-points", {"name": f"hook-{TAG}", "type": "webhook",
                                                 "settings": {"url": f"http://{HOST_FROM_CONTAINER}:{GRAFANA_WEBHOOK_PORT}/grafana/{TAG}", "httpMethod": "POST"}})
    mt = grafana.post(f"{PROV}/mute-timings", {"name": f"always-{TAG}", "time_intervals": [{"times": [{"start_time": "00:00", "end_time": "24:00"}]}]})
    original = grafana.get(f"{PROV}/policies")
    tree = {"receiver": "empty", "group_by": ["grafana_folder", "alertname"], "routes": [
        {"receiver": cp["name"], "object_matchers": [["learn", "=", TAG], ["muted", "=", "yes"]], "mute_time_intervals": [mt["name"]],
         "group_wait": "2s", "group_interval": "5s", "repeat_interval": "1m"},
        {"receiver": cp["name"], "object_matchers": [["learn", "=", TAG]], "group_by": ["alertname"],
         "group_wait": "2s", "group_interval": "5s", "repeat_interval": "1m"},
    ]}
    grafana.put(f"{PROV}/policies", tree)
    # 저장된 설정이 내장 Alertmanager 에 적용되는 건 폴링(alertmanager_config_poll_interval 60s) 이라 적용될 때까지 기다린다
    t0 = time.time()
    wait_for(lambda: cp["name"] in json.dumps(grafana.get("/api/alertmanager/grafana/api/v2/status")["config"]), timeout=120, interval=1, what="AM config applied")
    ctx = {"folder": folder, "cp": cp, "mt": mt, "rules": {}, "config_apply_seconds": time.time() - t0}
    yield ctx
    for r in grafana.get(f"{PROV}/alert-rules"):
        if r["folderUID"] == folder["uid"]:
            grafana.delete(f"{PROV}/alert-rules/{r['uid']}")
    grafana.put(f"{PROV}/policies", {k: v for k, v in original.items() if k in ("receiver", "group_by", "routes")})
    grafana.delete(f"{PROV}/mute-timings/{mt['name']}")
    grafana.delete(f"{PROV}/contact-points/{cp['uid']}")
    grafana.delete(f"/api/folders/{folder['uid']}")


def grafana_rules(grafana, folder_uid):
    out = {}
    for grp in grafana.get("/api/prometheus/grafana/api/v1/rules")["data"]["groups"]:
        if grp["folderUid"] == folder_uid:
            for r in grp["rules"]:
                out[r["name"]] = {**r, "group_interval": grp["interval"]}
    return out


def hooks(receiver, alertname=None, status=None):
    out = []
    for r in receiver.received:
        if r["path"] != f"/grafana/{TAG}":
            continue
        p = r["json"]
        if status and p["status"] != status:
            continue
        if alertname and not any(a["labels"]["alertname"] == alertname for a in p["alerts"]):
            continue
        out.append(p)
    return out


def test_provisioning_api_and_group_interval(grafana, setup):
    folder = setup["folder"]
    assert setup["config_apply_seconds"] <= 65                                                   # 설정 반영은 최대 1분
    r = grafana.post(f"{PROV}/alert-rules", rule_body(f"Always-{TAG}", folder["uid"], 'up{job="prometheus"}'))
    setup["rules"]["always"] = r
    assert r["uid"] and r["provenance"] == "api" and r["for"] == "10s" and r["condition"] == "C"
    assert r["data"][1]["datasourceUid"] == EXPR_DS and r["data"][0]["relativeTimeRange"] == {"from": 300, "to": 0}
    grp = grafana.get(f"{PROV}/folder/{folder['uid']}/rule-groups/learn-13")
    assert grp["interval"] == 60 and [x["title"] for x in grp["rules"]] == [f"Always-{TAG}"]   # 새 그룹의 기본 평가 간격 60s
    with pytest.raises(GrafanaError) as e:
        grafana.put(f"{PROV}/folder/{folder['uid']}/rule-groups/learn-13", {**grp, "interval": 5})
    assert e.value.status == 400 and "divided exactly by scheduler interval: 10" in e.value.body["message"]   # 스케줄러 기본 간격(min_interval 10s) 의 배수만
    grafana.put(f"{PROV}/folder/{folder['uid']}/rule-groups/learn-13", {**grp, "interval": 10})
    assert grafana.get(f"{PROV}/folder/{folder['uid']}/rule-groups/learn-13")["interval"] == 10
    # for 가 간격의 배수가 아니어도 되지만, 같은 그룹의 규칙은 같은 간격을 공유한다
    with pytest.raises(GrafanaError) as e:
        grafana.post(f"{PROV}/alert-rules", {**rule_body(f"Dup-{TAG}", folder["uid"], "up"), "uid": r["uid"]})
    assert e.value.status in (400, 409)
    # 프로비저닝 규칙은 provenance 가 api 라 UI 수정 경로(ruler API) 로는 못 고친다
    export = grafana.req("GET", f"{PROV}/alert-rules/{r['uid']}/export", params={"format": "yaml"}).text
    assert "apiVersion: 1" in export and f"Always-{TAG}" in export and "__expr__" in export


def test_pending_then_firing_and_webhook(grafana, grafana_receiver, setup):
    folder = setup["folder"]
    name = f"Always-{TAG}"
    seen = []

    def state():
        r = grafana_rules(grafana, folder["uid"]).get(name)
        if r and (not seen or seen[-1][1] != r["state"]):
            seen.append((time.time(), r["state"]))
        return r and r["state"] == "firing"
    wait_for(state, timeout=90, interval=0.5, what="rule firing")
    states = [s for _, s in seen]
    assert states[-1] == "firing" and "pending" in states                                   # inactive → pending → firing
    i = states.index("pending")
    pending_for = seen[-1][0] - seen[i][0]
    assert 8 <= pending_for <= 22                                                            # for 10s: 다음 평가(10s 뒤) 에 firing
    r = grafana_rules(grafana, folder["uid"])[name]
    assert r["type"] == "alerting" and r["health"] == "ok" and r["group_interval"] == 10 and r["duration"] == 10
    (a,) = r["alerts"]
    assert a["labels"]["alertname"] == name and a["labels"]["grafana_folder"] == folder["title"] and a["labels"]["learn"] == TAG
    assert a["labels"]["job"] == "prometheus" and a["labels"]["instance"] == "localhost:9090"    # 쿼리 결과 레이블이 합쳐진다
    assert a["annotations"]["summary"] == "B=1 job=prometheus"                                 # $values / $labels 템플릿
    assert a["value"] == "1e+00" and a["state"] == "Alerting" and a["activeAt"]                # 규칙 API 의 value 는 숫자 문자열
    # /api/prometheus/grafana/api/v1/alerts 에도, 내장 Alertmanager 에도 있다
    al = [x for x in grafana.get("/api/prometheus/grafana/api/v1/alerts")["data"]["alerts"] if x["labels"]["alertname"] == name]
    assert len(al) == 1 and al[0]["state"] == "Alerting"
    am = wait_for(lambda: [x for x in grafana.get("/api/alertmanager/grafana/api/v2/alerts") if x["labels"]["alertname"] == name] or None, timeout=30, what="alert in AM")
    assert am[0]["receivers"] == [{"name": setup["cp"]["name"]}] and am[0]["status"]["state"] == "active"
    # webhook: Grafana 포맷
    (h,) = grafana_receiver.wait(lambda x: x["path"] == f"/grafana/{TAG}" and x["json"]["status"] == "firing" and any(a["labels"]["alertname"] == name for a in x["json"]["alerts"]), timeout=60)
    p = h["json"]
    assert p["version"] == "1" and p["receiver"] == setup["cp"]["name"] and p["state"] == "alerting" and p["orgId"] == 1
    assert p["groupLabels"] == {"alertname": name} and p["commonLabels"]["learn"] == TAG
    assert p["title"].startswith("[FIRING:1]") and name in p["title"] and p["message"]
    (wa,) = p["alerts"]
    assert wa["status"] == "firing" and wa["values"] == {"A": 1, "B": 1, "C": 1}
    assert wa["valueString"].startswith("[ var='A' labels={__name__=up, instance=localhost:9090, job=prometheus} type='query' value=1 ], [ var='B'")
    assert wa["fingerprint"] and wa["generatorURL"]
    assert wa["silenceURL"].startswith("http://localhost:3000/alerting/silence/new?alertmanager=grafana&matcher=__alert_rule_uid__")   # root_url 미설정이라 localhost:3000
    assert wa["endsAt"] == "0001-01-01T00:00:00Z"
    assert h["at"] - seen[-1][0] < 15                                                          # firing 뒤 group_wait(2s)+α


def test_silence_via_builtin_alertmanager(grafana, grafana_receiver, setup):
    name = f"Always-{TAG}"
    now = time.time()
    iso = lambda t: time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t)) + "Z"
    s = grafana.post("/api/alertmanager/grafana/api/v2/silences", {"matchers": [{"name": "alertname", "value": name, "isRegex": False, "isEqual": True}],
                                                                   "startsAt": iso(now), "endsAt": iso(now + 600), "createdBy": "learn", "comment": "13"})
    sid = s["silenceID"]
    try:
        am = wait_for(lambda: [x for x in grafana.get("/api/alertmanager/grafana/api/v2/alerts") if x["labels"]["alertname"] == name and x["status"]["state"] == "suppressed"] or None, timeout=30, what="suppressed")
        assert am[0]["status"]["silencedBy"] == [sid]
        assert grafana_rules(grafana, setup["folder"]["uid"])[name]["state"] == "firing"     # 규칙 상태는 그대로, 통지만 막힌다
        sl = grafana.get("/api/alertmanager/grafana/api/v2/silences", filter=f'alertname="{name}"')
        assert [x["id"] for x in sl] == [sid] and sl[0]["status"]["state"] == "active"
    finally:
        grafana.delete(f"/api/alertmanager/grafana/api/v2/silence/{sid}")
    assert grafana.get(f"/api/alertmanager/grafana/api/v2/silence/{sid}")["status"]["state"] == "expired"


def test_resolve_by_threshold_change_and_history(grafana, grafana_receiver, setup):
    folder = setup["folder"]
    name = f"Always-{TAG}"
    rule = setup["rules"]["always"]
    body = grafana.get(f"{PROV}/alert-rules/{rule['uid']}")
    body["data"][2]["model"]["conditions"][0]["evaluator"]["params"] = [5]                  # up(=1) > 5 는 거짓
    grafana.put(f"{PROV}/alert-rules/{rule['uid']}", body)
    wait_for(lambda: grafana_rules(grafana, folder["uid"])[name]["state"] == "inactive", timeout=60, what="resolved")
    try:
        (h,) = grafana_receiver.wait(lambda x: x["path"] == f"/grafana/{TAG}" and x["json"]["status"] == "resolved" and any(a["labels"]["alertname"] == name for a in x["json"]["alerts"]), timeout=90)
    except AssertionError as err:
        raise AssertionError(f"{err}; hooks so far: {[(p['status'], p['title']) for p in hooks(grafana_receiver)]}") from None
    assert h["json"]["title"].startswith("[RESOLVED]") and h["json"]["alerts"][0]["endsAt"] != "0001-01-01T00:00:00Z"
    # 이력(annotations 백엔드): 상태 전이가 data frame 으로 온다. 규칙 uid 가 필수
    hist = grafana.get("/api/v1/rules/history", ruleUID=rule["uid"], **{"from": int(time.time()) - 600, "to": int(time.time())})
    fields = {f["name"]: i for i, f in enumerate(hist["schema"]["fields"])}
    assert set(fields) == {"time", "text", "prev", "next", "data"}
    rows = list(zip(*hist["data"]["values"]))
    transitions = [(r[fields["prev"]], r[fields["next"]]) for r in rows]
    assert ("Normal", "Pending") in transitions and ("Pending", "Alerting") in transitions and ("Alerting", "Normal") in transitions
    with pytest.raises(GrafanaError) as e:
        grafana.get("/api/v1/rules/history", **{"from": int(time.time()) - 600, "to": int(time.time())})
    assert e.value.status == 400 and "ruleUID is required" in e.value.body["message"]


def test_nodata_and_error_states(grafana, setup):
    folder = setup["folder"]
    nd = grafana.post(f"{PROV}/alert-rules", rule_body(f"NoData-{TAG}", folder["uid"], "learn_no_such_metric_13"))
    ok = grafana.post(f"{PROV}/alert-rules", rule_body(f"NoDataOK-{TAG}", folder["uid"], "learn_no_such_metric_13", no_data="OK"))
    err = grafana.post(f"{PROV}/alert-rules", rule_body(f"Error-{TAG}", folder["uid"], "up{"))
    try:
        # NoData/Error 도 for(10s) 동안 "Pending (NoData)"/"Pending (Error)" 를 거친 뒤 NoData/Error 가 된다. Error 규칙은 3회 재시도라 평가가 느리다
        def settled():
            r = grafana_rules(grafana, folder["uid"])
            st = lambda n: [a["state"] for a in r.get(n, {}).get("alerts", [])]
            return r if st(f"NoData-{TAG}") == ["NoData"] and st(f"NoDataOK-{TAG}") == ["Normal (NoData)"] and st(f"Error-{TAG}") == ["Error"] else None
        rules = wait_for(settled, timeout=150, what="nodata/error settled")
        nd_rule, ok_rule, err_rule = rules[f"NoData-{TAG}"], rules[f"NoDataOK-{TAG}"], rules[f"Error-{TAG}"]
        a = nd_rule["alerts"][0]
        assert nd_rule["health"] == "nodata" and nd_rule["state"] == "inactive" and nd_rule["totals"] == {"nodata": 1}   # 규칙 상태는 firing 이 아니다
        assert a["value"] == "" and a["labels"]["alertname"] == f"NoData-{TAG}"
        assert a["labels"]["datasource_uid"] == "prom-main" and a["labels"]["ref_id"] == "A" and a["labels"]["learn"] == TAG
        assert a["annotations"]["summary"] == "B=[no value] job=[no value]"
        assert ok_rule["health"] == "ok" and ok_rule["state"] == "inactive"                   # noDataState: OK → Normal (NoData), 통지 없음
        e = err_rule["alerts"][0]
        assert err_rule["health"] == "error" and "parse error" in err_rule["lastError"]
        assert e["labels"]["datasource_uid"] == "prom-main" and e["labels"]["ref_id"] == "A" and e["annotations"]["Error"]
        # 내장 Alertmanager 로는 alertname 이 DatasourceNoData/DatasourceError 로 바뀌고 원래 이름은 rulename 레이블에. for 를 기다리지 않고 바로 간다
        am = wait_for(lambda: (lambda xs: xs if len(xs) == 2 else None)([x for x in grafana.get("/api/alertmanager/grafana/api/v2/alerts") if x["labels"].get("rulename", "").endswith(TAG)]), timeout=30, what="special alerts in AM")
        assert {(x["labels"]["alertname"], x["labels"]["rulename"]) for x in am} == {("DatasourceNoData", f"NoData-{TAG}"), ("DatasourceError", f"Error-{TAG}")}
        assert all(x["labels"]["learn"] == TAG and x["receivers"] == [{"name": setup["cp"]["name"]}] for x in am)   # 규칙 레이블이 유지돼 같은 라우트로 간다
    finally:
        for r in (nd, ok, err):
            grafana.delete(f"{PROV}/alert-rules/{r['uid']}")


def test_pause_and_mute_timing(grafana, grafana_receiver, setup):
    folder = setup["folder"]
    muted = grafana.post(f"{PROV}/alert-rules", rule_body(f"Muted-{TAG}", folder["uid"], 'up{job="prometheus"}', for_="0s", labels={"muted": "yes"}))
    try:
        wait_for(lambda: grafana_rules(grafana, folder["uid"])[f"Muted-{TAG}"]["state"] == "firing", timeout=60, what="muted firing")
        t0 = time.time()
        am = wait_for(lambda: [x for x in grafana.get("/api/alertmanager/grafana/api/v2/alerts") if x["labels"]["alertname"] == f"Muted-{TAG}"] or None, timeout=30, what="in AM")
        assert am[0]["receivers"] == [{"name": setup["cp"]["name"]}] and am[0]["status"]["state"] == "active"   # mute timing 은 status 에 안 보인다 (mutedBy 없음)
        assert "mutedBy" not in am[0]["status"]
        time.sleep(max(0, 20 - (time.time() - t0)))
        assert hooks(grafana_receiver, alertname=f"Muted-{TAG}") == []                        # 하지만 mute timing 동안 통지는 없다
        # 일시정지: 평가가 멈추고 알림이 Normal 로 돌아간다
        body = grafana.get(f"{PROV}/alert-rules/{muted['uid']}")
        grafana.put(f"{PROV}/alert-rules/{muted['uid']}", {**body, "isPaused": True})
        r = wait_for(lambda: (lambda x: x if x["isPaused"] and x["state"] == "inactive" else None)(grafana_rules(grafana, folder["uid"])[f"Muted-{TAG}"]), timeout=30, what="paused+inactive")
        assert "alerts" not in r and r["health"] == "ok"
        assert not [x for x in grafana.get("/api/alertmanager/grafana/api/v2/alerts") if x["labels"]["alertname"] == f"Muted-{TAG}"]   # AM 에서도 해소
    finally:
        grafana.delete(f"{PROV}/alert-rules/{muted['uid']}")


def test_datasource_managed_rules_are_visible_read_only(grafana):
    data = grafana.get("/api/prometheus/prom-main/api/v1/rules")["data"]
    (grp,) = [g for g in data["groups"] if g["name"] == "learn-base"]
    names = {r["name"]: r for r in grp["rules"]}
    assert names["job:up:sum"]["type"] == "recording" and names["TargetDown"]["type"] == "alerting"
    assert names["TargetDown"]["state"] == "firing" and names["TargetDown"]["duration"] == 30            # learn-down 때문에 항상
    # Prometheus 는 ruler API 가 없으므로 Grafana 에서 수정은 불가 (Mimir/Loki 만)
    r = grafana.req("GET", "/api/ruler/prom-main/api/v1/rules", ok=None)
    assert r.status_code in (400, 404, 500) and "ruler" in r.text.lower() or r.status_code >= 400
    # 외부 Alertmanager(am-main) 의 알림도 Grafana 를 통해 본다
    ext = grafana.get("/api/alertmanager/am-main/api/v2/alerts")
    assert any(a["labels"]["alertname"] == "TargetDown" for a in ext)
