"""notes/07-alertmanager.md 의 증거. 라우팅 트리/continue, 그룹핑 타이밍(group_wait/group_interval/repeat_interval), webhook payload, 해소, 억제, 침묵, amtool, Prometheus 연동."""
import shutil
import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest
import requests

from conftest import AM_URL, ROOT, amtool, wait_for


def post_alerts(alerts):
    r = requests.post(f"{AM_URL}/api/v2/alerts", json=alerts, timeout=10)
    assert r.status_code == 200, r.text


def am_alerts(**filters):
    r = requests.get(f"{AM_URL}/api/v2/alerts", params={"filter": [f'{k}="{v}"' for k, v in filters.items()]}, timeout=10)
    r.raise_for_status()
    return r.json()


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def hooks(receiver, alertname, path=None, status=None):
    out = []
    for r in receiver.received:
        if path and r["path"] != path:
            continue
        body = r["json"]
        if not isinstance(body, dict) or body.get("groupLabels", {}).get("alertname") != alertname:
            continue
        if status and body["status"] != status:
            continue
        out.append(r)
    return out


def wait_hooks(receiver, alertname, n=1, timeout=20, **kw):
    """alertname 그룹의 통지가 n 개 이상 올 때까지 기다렸다가 목록을 돌려준다."""
    return wait_for(lambda: (lambda hs: hs if len(hs) >= n else None)(hooks(receiver, alertname, **kw)), timeout=timeout,
                    what=f"{n} hook(s) for {alertname} {kw}")


def test_status_and_config(alertmanager):
    st = requests.get(f"{AM_URL}/api/v2/status", timeout=10).json()
    assert st["versionInfo"]["version"] == "0.35.1"
    assert st["cluster"]["status"] == "ready"
    assert "group_wait: 2s" in st["config"]["original"]
    receivers = {r["name"] for r in requests.get(f"{AM_URL}/api/v2/receivers", timeout=10).json()}
    assert receivers == {"default", "db-team", "critical", "blackhole"}


def test_first_notification_after_group_wait_and_payload_shape(alertmanager, am_receiver):
    name = f"L07a-{uuid.uuid4().hex[:6]}"
    am_receiver.clear()
    t0 = time.time()
    post_alerts([{"labels": {"alertname": name, "job": "api", "instance": "i1", "severity": "warning"},
                  "annotations": {"summary": "disk 90%"}, "generatorURL": "http://prom/graph?g0.expr=x"}])
    (hook,) = wait_hooks(am_receiver, name, path="/hook/default")
    delay = hook["at"] - t0
    assert 1.5 < delay < 5, delay                                              # group_wait 2s
    b = hook["json"]
    assert b["version"] == "4" and b["status"] == "firing" and b["receiver"] == "default"
    assert b["groupLabels"] == {"alertname": name, "job": "api"}              # group_by
    assert b["commonLabels"] == {"alertname": name, "job": "api", "instance": "i1", "severity": "warning"}
    assert b["commonAnnotations"] == {"summary": "disk 90%"}
    assert b["groupKey"] == f'{{}}:{{alertname="{name}", job="api"}}'
    assert b["truncatedAlerts"] == 0 and b["externalURL"].startswith("http://")
    (a,) = b["alerts"]
    assert a["status"] == "firing" and a["generatorURL"] == "http://prom/graph?g0.expr=x" and len(a["fingerprint"]) == 16
    assert a["startsAt"] and a["endsAt"] == "0001-01-01T00:00:00Z"            # firing 알림의 endsAt 은 0 값
    # Alertmanager 가 보기엔 endsAt = now + resolve_timeout(1m)
    (cur,) = am_alerts(alertname=name)
    ends = datetime.fromisoformat(cur["endsAt"].replace("Z", "+00:00"))
    assert 50 < (ends - datetime.now(timezone.utc)).total_seconds() <= 61
    assert cur["status"] == {"state": "active", "silencedBy": [], "inhibitedBy": [], "mutedBy": []}
    assert cur["receivers"] == [{"name": "default"}]


def test_grouping_and_group_interval(alertmanager, am_receiver):
    """같은 alertname+job 은 한 통지로 묶이고, 그룹에 나중에 합류한 알림은 group_interval 뒤에 그룹 전체와 함께 다시 온다."""
    name = f"L07b-{uuid.uuid4().hex[:6]}"
    am_receiver.clear()
    post_alerts([{"labels": {"alertname": name, "job": "api", "instance": f"i{i}"}} for i in range(3)])
    (h1,) = wait_hooks(am_receiver, name)
    assert {a["labels"]["instance"] for a in h1["json"]["alerts"]} == {"i0", "i1", "i2"}
    assert h1["json"]["commonLabels"] == {"alertname": name, "job": "api"}      # instance 는 공통이 아니다
    t1 = h1["at"]
    post_alerts([{"labels": {"alertname": name, "job": "api", "instance": "i3"}}])
    h2 = wait_hooks(am_receiver, name, n=2)[1]
    assert 4 < h2["at"] - t1 < 9, h2["at"] - t1                                 # group_interval 5s (다음 틱)
    assert {a["labels"]["instance"] for a in h2["json"]["alerts"]} == {"i0", "i1", "i2", "i3"}   # 새 것만이 아니라 그룹 전체
    # 다른 job 은 다른 그룹 → 별도 통지
    post_alerts([{"labels": {"alertname": name, "job": "db", "instance": "i0"}}])
    wait_for(lambda: any(h["json"]["groupLabels"]["job"] == "db" for h in hooks(am_receiver, name)), timeout=15, what="db group")


def test_routing_tree_and_continue(alertmanager, am_receiver):
    name = f"L07c-{uuid.uuid4().hex[:6]}"
    am_receiver.clear()
    post_alerts([
        {"labels": {"alertname": name, "job": "j", "instance": "both", "team": "db", "severity": "critical"}},   # db-team + continue → critical
        {"labels": {"alertname": name, "job": "j", "instance": "dbonly", "team": "db", "severity": "warning"}},  # db-team 만 (형제 중 더 맞는 것 없음)
        {"labels": {"alertname": name, "job": "j", "instance": "crit", "severity": "critical"}},                # critical
        {"labels": {"alertname": name, "job": "j", "instance": "info", "severity": "info"}},                    # blackhole
        {"labels": {"alertname": name, "job": "j", "instance": "plain"}},                                       # 아무 라우트도 안 맞음 → 루트 default
    ])
    wait_for(lambda: len({h["path"] for h in hooks(am_receiver, name)}) == 3, timeout=15, what="3 receivers")
    time.sleep(3)
    by_path = {h["path"]: {a["labels"]["instance"] for a in h["json"]["alerts"]} for h in hooks(am_receiver, name)}
    assert by_path == {"/hook/db-team": {"both", "dbonly"}, "/hook/critical": {"both", "crit"}, "/hook/default": {"plain"}}
    recv = {a["labels"]["instance"]: sorted(r["name"] for r in a["receivers"]) for a in am_alerts(alertname=name)}
    assert recv == {"both": ["critical", "db-team"], "dbonly": ["db-team"], "crit": ["critical"], "info": ["blackhole"], "plain": ["default"]}


def test_amtool_routes_test_and_check_config(tmp_path):
    shutil.copy(ROOT / "config" / "alertmanager" / "alertmanager.yml", tmp_path / "am.yml")
    r = amtool("check-config", "/t/am.yml", workdir=tmp_path)
    assert "SUCCESS" in r.stdout and "4 receivers" in r.stdout
    def route(*labels):
        return amtool("config", "routes", "test", "--config.file=/t/am.yml", *labels, workdir=tmp_path).stdout.strip()
    assert route("team=db", "severity=critical") == "db-team,critical"
    assert route("team=db") == "db-team"
    assert route("severity=info") == "blackhole"
    assert route("foo=bar") == "default"
    tree = amtool("config", "routes", "show", "--config.file=/t/am.yml", workdir=tmp_path).stdout
    assert "default" in tree and "db-team" in tree


def test_resolved_notification(alertmanager, am_receiver):
    name = f"L07d-{uuid.uuid4().hex[:6]}"
    am_receiver.clear()
    labels = {"alertname": name, "job": "api", "instance": "i1"}
    post_alerts([{"labels": labels}])
    t_fire = wait_hooks(am_receiver, name, status="firing")[0]["at"]
    # endsAt 을 과거로 다시 보내면 해소
    post_alerts([{"labels": labels, "endsAt": iso(datetime.now(timezone.utc) - timedelta(seconds=1))}])
    (h,) = wait_hooks(am_receiver, name, status="resolved")
    assert h["json"]["alerts"][0]["status"] == "resolved" and h["json"]["alerts"][0]["endsAt"] != "0001-01-01T00:00:00Z"
    assert h["at"] - t_fire < 9                                                 # 다음 group_interval 틱
    assert am_alerts(alertname=name) == []                                     # 해소된 알림은 목록에서 빠진다 (active 필터 기본)
    assert any(a["labels"]["alertname"] == name for a in requests.get(f"{AM_URL}/api/v2/alerts", params={"active": "false", "silenced": "false", "inhibited": "false"}, timeout=10).json()) is False


def test_repeat_interval(alertmanager, am_receiver):
    """변화가 없어도 repeat_interval(1m) 마다 다시 보낸다. 알림은 resolve_timeout 안에 다시 받아야 살아 있다."""
    name = f"L07e-{uuid.uuid4().hex[:6]}"
    am_receiver.clear()
    labels = {"alertname": name, "job": "api", "instance": "i1"}
    post_alerts([{"labels": labels}])
    t1 = wait_hooks(am_receiver, name)[0]["at"]
    stop = time.time() + 45
    while time.time() < stop:                                                   # Prometheus 처럼 주기적으로 재전송 (resolve_timeout 1m 전에)
        post_alerts([{"labels": labels}])
        time.sleep(10)
    h2 = wait_hooks(am_receiver, name, n=2, timeout=60)[1]
    assert 55 < h2["at"] - t1 < 75, h2["at"] - t1
    assert h2["json"]["status"] == "firing"


def test_inhibition(alertmanager, am_receiver):
    name = f"L07f-{uuid.uuid4().hex[:6]}"
    am_receiver.clear()
    post_alerts([{"labels": {"alertname": name, "job": "api", "instance": "i1", "severity": "critical"}},
                 {"labels": {"alertname": name, "job": "api", "instance": "i1", "severity": "warning"}},
                 {"labels": {"alertname": name, "job": "api", "instance": "i2", "severity": "warning"}}])    # 다른 instance → 억제 안 됨
    wait_hooks(am_receiver, name, path="/hook/critical")
    wait_hooks(am_receiver, name, path="/hook/default")
    time.sleep(3)
    default_instances = {a["labels"]["instance"] for h in hooks(am_receiver, name, path="/hook/default") for a in h["json"]["alerts"]}
    assert default_instances == {"i2"}                                          # i1 warning 은 억제돼 안 왔다
    st = {(a["labels"]["instance"], a["labels"]["severity"]): a["status"] for a in am_alerts(alertname=name)}
    crit_fp = next(a["fingerprint"] for a in am_alerts(alertname=name) if a["labels"]["severity"] == "critical")
    assert st[("i1", "warning")]["state"] == "suppressed" and st[("i1", "warning")]["inhibitedBy"] == [crit_fp]
    assert st[("i2", "warning")]["state"] == "active" and st[("i1", "critical")]["state"] == "active"


def test_silence(alertmanager, am_receiver):
    name = f"L07g-{uuid.uuid4().hex[:6]}"
    am_receiver.clear()
    now = datetime.now(timezone.utc)
    r = requests.post(f"{AM_URL}/api/v2/silences", json={
        "matchers": [{"name": "alertname", "value": name, "isRegex": False, "isEqual": True},
                     {"name": "instance", "value": "i[0-9]", "isRegex": True, "isEqual": True}],
        "startsAt": iso(now), "endsAt": iso(now + timedelta(minutes=5)), "createdBy": "test", "comment": "learn"}, timeout=10)
    assert r.status_code == 200
    sid = r.json()["silenceID"]
    assert requests.get(f"{AM_URL}/api/v2/silence/{sid}", timeout=10).json()["status"]["state"] == "active"
    post_alerts([{"labels": {"alertname": name, "job": "api", "instance": "i1"}},
                 {"labels": {"alertname": name, "job": "api", "instance": "zz"}}])      # 정규식 밖 → 침묵 안 됨
    (h,) = wait_hooks(am_receiver, name)
    assert {a["labels"]["instance"] for a in h["json"]["alerts"]} == {"zz"}
    st = {a["labels"]["instance"]: a["status"] for a in am_alerts(alertname=name)}
    assert st["i1"]["state"] == "suppressed" and st["i1"]["silencedBy"] == [sid]
    assert st["zz"]["state"] == "active"
    # 침묵 만료 → 알림이 다시 살아나고 통지가 간다
    assert requests.delete(f"{AM_URL}/api/v2/silence/{sid}", timeout=10).status_code == 200
    assert requests.get(f"{AM_URL}/api/v2/silence/{sid}", timeout=10).json()["status"]["state"] == "expired"
    wait_for(lambda: am_alerts(alertname=name, instance="i1")[0]["status"]["state"] == "active", timeout=10, what="unsilenced")
    wait_for(lambda: any("i1" in {a["labels"]["instance"] for a in h["json"]["alerts"]} for h in hooks(am_receiver, name)), timeout=20, what="i1 notified")


def test_prometheus_sends_alerts_with_external_labels(prom, alertmanager, am_receiver):
    """Prometheus 의 TargetDown(learn-down) 은 Alertmanager 에 external_labels 가 붙어 도착한다."""
    (a,) = [a for a in am_alerts(alertname="TargetDown") if a["labels"].get("job") == "learn-down"]
    assert a["labels"]["cluster"] == "learn" and a["labels"]["replica"] == "main"
    assert "/graph?g0.expr=" in a["generatorURL"]
    assert a["annotations"]["summary"].startswith("learn-down/")
    assert prom.value('prometheus_notifications_alertmanagers_discovered{job="prometheus"}') == 1.0
    assert prom.value('prometheus_notifications_sent_total{job="prometheus"}') > 0
    assert prom.value('prometheus_notifications_errors_total{job="prometheus"}') == 0
    # webhook 수신기에도 repeat_interval 마다 온다 (default receiver, severity=warning)
    assert am_receiver.wait(lambda r: r["json"].get("groupLabels", {}).get("alertname") == "TargetDown", timeout=90)
