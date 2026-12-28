"""notes/11-dashboard-json.md 의 증거. 대시보드 JSON 모델, /api/dashboards/db 의 overwrite/version/409, 버전 이력과 복원, 중첩 폴더와 이동, 라이브러리 패널, 애노테이션, k8s 스타일 API."""
import time
import uuid

import pytest

from conftest import GrafanaError

TAG = f"learn-11-{uuid.uuid4().hex[:6]}"


def panel(pid, title, expr, kind="timeseries", x=0, y=0, w=12, h=8, **extra):
    return {"id": pid, "type": kind, "title": title, "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "datasource": {"type": "prometheus", "uid": "prom-main"},
            "targets": [{"refId": "A", "expr": expr}], **extra}


def dashboard(uid, title, panels, **extra):
    return {"uid": uid, "title": title, "tags": [TAG], "time": {"from": "now-15m", "to": "now"}, "panels": panels, **extra}


@pytest.fixture(scope="module")
def folder(grafana):
    f = grafana.post("/api/folders", {"title": f"learn-11-{uuid.uuid4().hex[:6]}"})
    yield f
    grafana.delete(f"/api/folders/{f['uid']}")                                  # 폴더를 지우면 안의 대시보드도 지워진다


@pytest.fixture(scope="module")
def dash(grafana, folder):
    uid = f"learn-11-{uuid.uuid4().hex[:8]}"
    body = dashboard(uid, f"Learn 11 {uid}", [
        panel(1, "Up", "sum(up)", kind="stat", w=6, h=4,
              fieldConfig={"defaults": {"unit": "none", "thresholds": {"mode": "absolute", "steps": [{"color": "red", "value": None}, {"color": "green", "value": 1}]}}, "overrides": []}),
        panel(2, "Scrape duration", 'scrape_duration_seconds{job="prometheus"}', y=4,
              fieldConfig={"defaults": {"unit": "s", "custom": {"lineWidth": 2}},
                           "overrides": [{"matcher": {"id": "byName", "options": "foo"}, "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "red"}}]}]}),
    ], links=[{"title": "Prometheus", "type": "link", "url": "http://127.0.0.1:19090", "targetBlank": True}])
    r = grafana.post("/api/dashboards/db", {"dashboard": body, "folderUid": folder["uid"], "message": "first"})
    assert r["status"] == "success" and r["version"] == 1 and r["uid"] == uid and r["url"].startswith(f"/d/{uid}/")
    return uid


def test_dashboard_json_is_stored_as_is_and_meta(grafana, dash, folder):
    d = grafana.get(f"/api/dashboards/uid/{dash}")
    db, meta = d["dashboard"], d["meta"]
    assert db["uid"] == dash and db["version"] == 1 and db["tags"] == [TAG]
    assert [p["type"] for p in db["panels"]] == ["stat", "timeseries"]
    assert db["panels"][1]["fieldConfig"]["defaults"]["unit"] == "s" and db["panels"][1]["fieldConfig"]["overrides"][0]["matcher"]["id"] == "byName"
    assert db["links"][0]["url"] == "http://127.0.0.1:19090"
    assert "schemaVersion" not in db                                            # 서버는 JSON 을 해석/마이그레이션하지 않고 저장한다 (프런트가 로드할 때 올린다)
    assert meta["folderUid"] == folder["uid"] and meta["provisioned"] is False and meta["canSave"] is True
    assert meta["slug"] == f"learn-11-{dash}" and meta["url"] == f"/d/{dash}/{meta['slug']}"
    assert meta["createdBy"] == "admin" and meta["version"] == 1
    # 검색: 태그/폴더/타입
    assert [x["uid"] for x in grafana.get("/api/search", tag=TAG)] == [dash]
    assert [x["uid"] for x in grafana.get("/api/search", folderUIDs=folder["uid"], type="dash-db")] == [dash]


def test_save_semantics_overwrite_version_and_409(grafana, dash, folder):
    # 같은 uid 로 version 없이 다시 POST → 409 (덮어쓰기 금지)
    with pytest.raises(GrafanaError) as e:
        grafana.post("/api/dashboards/db", {"dashboard": dashboard(dash, "renamed", []), "folderUid": folder["uid"]})
    assert e.value.status == 409 and "already exists" in e.value.body["message"]
    # 현재 version 을 넣으면 낙관적 잠금이 통과해 다음 버전이 된다
    r = grafana.post("/api/dashboards/db", {"dashboard": {**dashboard(dash, "renamed", []), "version": 1}, "folderUid": folder["uid"]})
    assert r["version"] == 2
    # 낡은 version 은 409
    with pytest.raises(GrafanaError) as e:
        grafana.post("/api/dashboards/db", {"dashboard": {**dashboard(dash, "renamed again", []), "version": 1}, "folderUid": folder["uid"]})
    assert e.value.status == 409
    # overwrite: true 면 version 과 무관하게 덮어쓴다 (프로비저닝/배포 스크립트가 쓰는 방식)
    r = grafana.post("/api/dashboards/db", {"dashboard": dashboard(dash, "renamed again", []), "folderUid": folder["uid"], "overwrite": True})
    assert r["version"] == 3
    assert grafana.get(f"/api/dashboards/uid/{dash}")["dashboard"]["panels"] == []   # 패널을 안 보냈으니 사라졌다 (부분 갱신 아님)
    # 다른 uid 로 같은 제목은 허용된다 (같은 폴더라도)
    other = grafana.post("/api/dashboards/db", {"dashboard": dashboard(f"{dash}-dup", "renamed again", []), "folderUid": folder["uid"]})
    assert other["version"] == 1
    grafana.delete(f"/api/dashboards/uid/{dash}-dup")
    # 검증: title 없음 → 400, gridPos 범위(w=40 > 24) 는 검증하지 않는다
    with pytest.raises(GrafanaError) as e:
        grafana.post("/api/dashboards/db", {"dashboard": {"uid": "learn-11-notitle"}})
    assert e.value.status == 400 and "title" in e.value.body["message"]
    r = grafana.post("/api/dashboards/db", {"dashboard": dashboard(dash, "wide", [panel(1, "wide", "up", w=40)]), "folderUid": folder["uid"], "overwrite": True})
    assert grafana.get(f"/api/dashboards/uid/{dash}")["dashboard"]["panels"][0]["gridPos"]["w"] == 40


def test_versions_and_restore(grafana, dash, folder):
    vs = grafana.get(f"/api/dashboards/uid/{dash}/versions")["versions"]
    assert [v["version"] for v in vs] == [4, 3, 2, 1]                            # 최신부터
    assert vs[-1]["message"] == "Initial save" and vs[-1]["parentVersion"] == 0 and vs[0]["parentVersion"] == 3   # 첫 저장의 message 는 무시된다
    v1 = grafana.get(f"/api/dashboards/uid/{dash}/versions/1")
    assert v1["data"]["title"] == f"Learn 11 {dash}" and len(v1["data"]["panels"]) == 2   # 버전마다 JSON 전체가 저장된다
    r = grafana.post(f"/api/dashboards/uid/{dash}/restore", {"version": 1})
    assert r["version"] == 5                                                     # 복원 = 옛 JSON 으로 새 버전
    d = grafana.get(f"/api/dashboards/uid/{dash}")["dashboard"]
    assert d["title"] == f"Learn 11 {dash}" and len(d["panels"]) == 2 and d["version"] == 5
    top = grafana.get(f"/api/dashboards/uid/{dash}/versions")["versions"][0]
    assert top["restoredFrom"] == 1 and top["parentVersion"] == 4


def test_nested_folders_and_move(grafana, dash, folder):
    child = grafana.post("/api/folders", {"title": f"child-{uuid.uuid4().hex[:6]}", "parentUid": folder["uid"]})
    assert child["parentUid"] == folder["uid"] and [p["uid"] for p in child["parents"]] == [folder["uid"]]
    cur = grafana.get(f"/api/dashboards/uid/{dash}")["dashboard"]
    r = grafana.post("/api/dashboards/db", {"dashboard": cur, "folderUid": child["uid"], "overwrite": True})
    assert r["folderUid"] == child["uid"] and r["version"] == 6                # 이동도 새 버전
    assert [x["uid"] for x in grafana.get("/api/search", folderUIDs=child["uid"])] == [dash]
    assert grafana.get(f"/api/dashboards/uid/{dash}")["meta"]["folderUid"] == child["uid"]
    assert [x["uid"] for x in grafana.get("/api/search", folderUIDs=folder["uid"], type="dash-folder")] == [child["uid"]]   # 자식 폴더가 검색에 나온다
    # 다시 부모로 (모듈 픽스처가 부모를 지우므로 자식도 같이 지워지지만 명시적으로 되돌린다)
    grafana.post("/api/dashboards/db", {"dashboard": grafana.get(f"/api/dashboards/uid/{dash}")["dashboard"], "folderUid": folder["uid"], "overwrite": True})
    grafana.delete(f"/api/folders/{child['uid']}")


def test_library_panel_is_shared_by_reference(grafana, dash, folder):
    lp = grafana.post("/api/library-elements", {"folderUid": folder["uid"], "name": f"lib-{TAG}", "kind": 1,
                                                "model": panel(0, "Shared up", "sum(up)", kind="stat")})["result"]
    assert lp["kind"] == 1 and lp["model"]["title"] == "Shared up" and lp["meta"]["connectedDashboards"] == 0
    cur = grafana.get(f"/api/dashboards/uid/{dash}")["dashboard"]
    cur["panels"].append({"id": 9, "gridPos": {"x": 12, "y": 0, "w": 6, "h": 4}, "libraryPanel": {"uid": lp["uid"], "name": lp["name"]}})
    grafana.post("/api/dashboards/db", {"dashboard": cur, "folderUid": folder["uid"], "overwrite": True})
    # 대시보드 JSON 엔 참조만 저장되고 본문은 라이브러리에 있다
    stored = grafana.get(f"/api/dashboards/uid/{dash}")["dashboard"]["panels"][-1]
    assert stored == {"id": 9, "gridPos": {"x": 12, "y": 0, "w": 6, "h": 4}, "libraryPanel": {"uid": lp["uid"], "name": lp["name"]}}
    conns = grafana.get(f"/api/library-elements/{lp['uid']}/connections")["result"]
    assert [c["connectionUid"] for c in conns] == [dash]
    assert grafana.get(f"/api/library-elements/{lp['uid']}")["result"]["meta"]["connectedDashboards"] == 1
    # 라이브러리 패널을 고치면 모든 대시보드에 반영 (참조이므로)
    grafana.patch(f"/api/library-elements/{lp['uid']}", {"kind": 1, "name": lp["name"], "version": lp["version"], "model": panel(0, "Shared up v2", "sum(up)", kind="stat")})
    assert grafana.get(f"/api/library-elements/{lp['uid']}")["result"]["model"]["title"] == "Shared up v2"
    # 연결된 동안은 삭제 불가
    with pytest.raises(GrafanaError) as e:
        grafana.delete(f"/api/library-elements/{lp['uid']}")
    assert e.value.status == 403 and "has connections" in e.value.body["message"]
    cur = grafana.get(f"/api/dashboards/uid/{dash}")["dashboard"]
    cur["panels"] = [p for p in cur["panels"] if "libraryPanel" not in p]
    grafana.post("/api/dashboards/db", {"dashboard": cur, "folderUid": folder["uid"], "overwrite": True})
    grafana.delete(f"/api/library-elements/{lp['uid']}")


def test_annotations_api(grafana, dash):
    now = int(time.time() * 1000)
    point = grafana.post("/api/annotations", {"dashboardUID": dash, "panelId": 2, "time": now - 60_000, "tags": [TAG, "deploy"], "text": "deploy v2"})
    region = grafana.post("/api/annotations", {"dashboardUID": dash, "time": now - 120_000, "timeEnd": now - 90_000, "tags": [TAG, "incident"], "text": "outage"})
    org_wide = grafana.post("/api/annotations", {"time": now - 30_000, "tags": [TAG, "org"], "text": "no dashboard"})   # 대시보드 없이 조직 전체
    assert point["message"] == "Annotation added"
    got = {a["id"]: a for a in grafana.get("/api/annotations", dashboardUID=dash)}
    assert set(got) == {point["id"], region["id"]}
    assert got[point["id"]]["timeEnd"] == got[point["id"]]["time"] and got[point["id"]]["panelId"] == 2     # 점 애노테이션은 timeEnd == time
    assert got[region["id"]]["timeEnd"] - got[region["id"]]["time"] == 30_000 and "panelId" not in got[region["id"]]   # 패널 없이 대시보드 전체
    # 태그로 조회 (대시보드 무관), 시간 범위, matchAny
    assert {a["id"] for a in grafana.get("/api/annotations", tags=TAG, type="annotation")} == {point["id"], region["id"], org_wide["id"]}
    assert [a["id"] for a in grafana.get("/api/annotations", tags=["deploy", "org"], matchAny="true", type="annotation") if TAG in a["tags"]] == [org_wide["id"], point["id"]]   # 최신부터
    assert {a["id"] for a in grafana.get("/api/annotations", tags=TAG, **{"from": now - 100_000, "to": now})} == {point["id"], region["id"], org_wide["id"]}   # 구간이 겹치면 포함
    assert {a["id"] for a in grafana.get("/api/annotations", tags=TAG, **{"from": now - 70_000, "to": now})} == {point["id"], org_wide["id"]}
    grafana.patch(f"/api/annotations/{point['id']}", {"text": "deploy v2 (patched)"})
    assert grafana.get(f"/api/annotations/{point['id']}")["text"] == "deploy v2 (patched)"
    for a in (point, region, org_wide):
        grafana.delete(f"/api/annotations/{a['id']}")
    assert grafana.get("/api/annotations", tags=TAG) == []


def test_k8s_style_dashboard_api(grafana, dash, folder):
    base = "/apis/dashboard.grafana.app/v1beta1/namespaces/default/dashboards"
    obj = grafana.get(f"{base}/{dash}")
    assert obj["kind"] == "Dashboard" and obj["apiVersion"] == "dashboard.grafana.app/v1beta1"
    assert obj["metadata"]["name"] == dash and obj["metadata"]["annotations"]["grafana.app/folder"] == folder["uid"]
    assert obj["spec"]["title"] == grafana.get(f"/api/dashboards/uid/{dash}")["dashboard"]["title"]
    assert "version" not in obj["spec"] and obj["metadata"]["generation"] == grafana.get(f"/api/dashboards/uid/{dash}")["dashboard"]["version"]   # 버전은 metadata.generation
    dto = grafana.get(f"{base}/{dash}/dto")
    assert dto["kind"] == "DashboardWithAccessInfo" and dto["access"]["canSave"] is True
    lst = grafana.get(base, labelSelector=f"grafana.app/deprecatedInternalID={grafana.get(f'/api/dashboards/uid/{dash}')['dashboard']['id']}")
    assert [i["metadata"]["name"] for i in lst["items"]] == [dash]
    # 레거시 삭제 → k8s 경로에서도 404
    grafana.delete(f"/api/dashboards/uid/{dash}")
    with pytest.raises(GrafanaError) as e:
        grafana.get(f"{base}/{dash}")
    assert e.value.status == 404
