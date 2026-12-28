"""notes/10-grafana-setup.md 의 증거. Grafana 설정(env), 데이터소스/대시보드 프로비저닝과 readOnly, 인증(basic/서비스 계정 토큰), 조직/사용자/팀/폴더 권한."""
import json
import time
import uuid

import pytest
import requests

from conftest import GRAFANA_AUTH, GRAFANA_URL, ROOT, Grafana, GrafanaError, wait_for

DASH_FILE = ROOT / "config" / "grafana" / "dashboards" / "learn-overview.json"


def test_health_settings_and_env_config(grafana):
    h = requests.get(f"{GRAFANA_URL}/api/health", timeout=5).json()               # 인증 불필요
    assert h["database"] == "ok" and h["version"] == "13.4.1"
    fs = grafana.get("/api/frontend/settings")
    assert fs["buildInfo"]["version"] == "13.4.1"
    assert fs["defaultDatasource"] == "Prometheus"
    assert fs["datasources"]["Prometheus"]["uid"] == "prom-main" and fs["datasources"]["Prometheus"]["type"] == "prometheus"
    assert fs["disableUserSignUp"] is True and fs["minRefreshInterval"] == "1s"
    # GF_<SECTION>_<KEY> 환경 변수가 grafana.ini 를 덮어쓴 것이 /api/admin/settings 에 보인다
    st = grafana.get("/api/admin/settings")
    assert st["users"]["allow_sign_up"] == "false" and st["analytics"]["reporting_enabled"] == "false"
    assert st["dashboards"]["min_refresh_interval"] == "1s" and st["unified_alerting"]["min_interval"] == "10s"
    assert st["security"]["admin_password"] == "*********"                        # 비밀은 가려진다
    assert st["users"]["auto_assign_org_role"] == "Viewer" and st["rbac"]["permission_cache"] == "true"
    assert requests.get(f"{GRAFANA_URL}/metrics", timeout=5).status_code == 200    # 자체 메트릭은 익명 허용


def test_authentication_modes(grafana):
    r = requests.get(f"{GRAFANA_URL}/api/dashboards/uid/learn-overview", timeout=5)
    assert r.status_code == 401 and r.json()["message"] == "Unauthorized"
    r = requests.get(f"{GRAFANA_URL}/api/dashboards/uid/learn-overview", auth=("admin", "wrong"), timeout=5)
    assert r.status_code == 401 and "invalid username or password" in r.json()["message"].lower()
    me = grafana.get("/api/user")
    assert me["login"] == "admin" and me["isGrafanaAdmin"] is True
    assert grafana.get("/api/org")["name"] == "Main Org."
    # 서비스 계정 + 토큰 (API key 의 후신)
    sa = grafana.post("/api/serviceaccounts", {"name": f"learn-sa-{uuid.uuid4().hex[:6]}", "role": "Viewer"})
    try:
        tok = grafana.post(f"/api/serviceaccounts/{sa['id']}/tokens", {"name": "t1"})
        assert tok["key"].startswith("glsa_")
        viewer = Grafana(GRAFANA_URL, token=tok["key"])
        assert viewer.get("/api/dashboards/uid/learn-overview")["dashboard"]["uid"] == "learn-overview"
        with pytest.raises(GrafanaError) as e:
            viewer.post("/api/dashboards/db", {"dashboard": {"title": "nope", "uid": "learn-10-nope"}, "overwrite": True})
        assert e.value.status == 403                                               # Viewer 는 쓰기 불가
        with pytest.raises(GrafanaError) as e:
            viewer.get("/api/admin/settings")
        assert e.value.status == 403
        grafana.patch(f"/api/serviceaccounts/{sa['id']}", {"role": "Editor"})     # 역할 승격은 토큰 재발급 없이 되지만 권한 캐시 때문에 몇 초 걸린다

        def try_post():
            try:
                return viewer.post("/api/dashboards/db", {"dashboard": {"title": "sa-made", "uid": "learn-10-sa"}, "overwrite": True})
            except GrafanaError as err:
                assert err.status == 403
                return None
        assert try_post() is None                                                   # 직후엔 아직 Viewer 로 평가된다 (캐시)
        assert wait_for(try_post, timeout=120, interval=1, what="permission cache refresh")["status"] == "success"
        grafana.delete("/api/dashboards/uid/learn-10-sa")
        grafana.delete(f"/api/serviceaccounts/{sa['id']}/tokens/{tok['id']}")
        r = requests.get(f"{GRAFANA_URL}/api/user", headers={"Authorization": f"Bearer {tok['key']}"}, timeout=5)
        assert r.status_code == 401                                                # 폐기된 토큰
    finally:
        grafana.delete(f"/api/serviceaccounts/{sa['id']}")


def test_datasource_provisioning_is_read_only(grafana):
    ds = {d["uid"]: d for d in grafana.get("/api/datasources")}
    assert set(ds) == {"prom-main", "prom-remote", "am-main"}
    p = ds["prom-main"]
    assert p["isDefault"] is True and p["readOnly"] is True and p["url"] == "http://prometheus:9090" and p["access"] == "proxy"
    assert p["jsonData"]["timeInterval"] == "5s" and p["jsonData"]["httpMethod"] == "POST"
    assert ds["am-main"]["type"] == "alertmanager" and ds["am-main"]["jsonData"]["implementation"] == "prometheus"
    for method, path, body in (("DELETE", "/api/datasources/uid/prom-main", None),
                               ("PUT", "/api/datasources/uid/prom-main", {**p, "name": "renamed"})):
        with pytest.raises(GrafanaError) as e:
            grafana.req(method, path, json=body)
        assert e.value.status == 403 and "read-only" in e.value.body["message"]
    # 프로비저닝 안 된 데이터소스는 API 로 만들고 지울 수 있다
    made = grafana.post("/api/datasources", {"name": f"learn-tmp-{uuid.uuid4().hex[:6]}", "type": "prometheus", "url": "http://prometheus:9090", "access": "proxy"})
    assert made["datasource"]["readOnly"] is False
    grafana.delete(f"/api/datasources/uid/{made['datasource']['uid']}")
    # 헬스체크: 데이터소스 백엔드가 실제로 Prometheus 에 붙는다
    hc = grafana.get("/api/datasources/uid/prom-main/health")
    assert hc["status"] == "OK"


def test_dashboard_provisioning_and_file_reload(grafana):
    d = grafana.get("/api/dashboards/uid/learn-overview")
    m = d["meta"]
    assert m["provisioned"] is True and m["provisionedExternalId"] == "learn-overview.json"
    assert m["folderUid"] == "learn" and m["folderTitle"] == "Learn"
    assert d["dashboard"]["title"] == "Learn Overview" and len(d["dashboard"]["panels"]) == 3
    s = grafana.get("/api/search", query="Learn")
    assert {(x["type"], x["title"]) for x in s} >= {("dash-folder", "Learn"), ("dash-db", "Learn Overview")}
    # API 로 덮어쓰기는 거부 (파일이 원본, allowUiUpdates: false)
    with pytest.raises(GrafanaError) as e:
        grafana.post("/api/dashboards/db", {"dashboard": {**d["dashboard"], "title": "hacked"}, "overwrite": True, "folderUid": "learn"})
    assert e.value.status == 400 and e.value.body["message"] == "Cannot save provisioned dashboard"
    with pytest.raises(GrafanaError) as e:
        grafana.delete("/api/dashboards/uid/learn-overview")
    assert e.value.status == 400 and "provisioned dashboard cannot be deleted" in e.value.body["message"]
    # 파일을 고치면 updateIntervalSeconds(5s) 안에 반영된다
    original = DASH_FILE.read_text()
    doc = json.loads(original)
    doc["title"] = "Learn Overview (edited)"
    version_before = d["dashboard"]["version"]
    try:
        DASH_FILE.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n")
        wait_for(lambda: grafana.get("/api/dashboards/uid/learn-overview")["dashboard"]["title"] == "Learn Overview (edited)", timeout=30, what="file reload")
        assert grafana.get("/api/dashboards/uid/learn-overview")["dashboard"]["version"] > version_before
    finally:
        DASH_FILE.write_text(original)
        wait_for(lambda: grafana.get("/api/dashboards/uid/learn-overview")["dashboard"]["title"] == "Learn Overview", timeout=30, what="file restore")


def test_orgs_users_teams_and_folder_permissions(grafana):
    tag = uuid.uuid4().hex[:6]
    # 사용자 생성 (서버 관리자 전용) → 기본 역할 Viewer 로 Main Org 에 들어간다
    u = grafana.post("/api/admin/users", {"login": f"learn-{tag}", "password": "learn-pw-123", "name": "Learn User"})
    uid = u["id"]
    folder = None
    team = None
    org = None
    try:
        (ou,) = [x for x in grafana.get("/api/org/users") if x["userId"] == uid]
        assert ou["role"] == "Viewer"
        user = Grafana(GRAFANA_URL, auth=(f"learn-{tag}", "learn-pw-123"))
        assert user.get("/api/user")["isGrafanaAdmin"] is False
        folder = grafana.post("/api/folders", {"title": f"learn-10-private-{tag}"})
        perms = grafana.get(f"/api/folders/{folder['uid']}/permissions")
        assert {(p.get("role"), p["permissionName"]) for p in perms if p.get("role")} == {("Viewer", "View"), ("Editor", "Edit")}
        assert [(p["userLogin"], p["permissionName"]) for p in perms if p.get("userId")] == [("admin", "Admin")]   # 만든 사람에게 Admin

        def legacy():
            try:
                return user.get(f"/api/folders/{folder['uid']}") and 200
            except GrafanaError as err:
                return err.status

        def k8s():
            return requests.get(f"{GRAFANA_URL}/apis/folder.grafana.app/v1beta1/namespaces/default/folders/{folder['uid']}", auth=user.s.auth, timeout=5).status_code

        def both(code):
            return wait_for(lambda: legacy() == code and k8s() == code, timeout=90, interval=1, what=f"both APIs {code}")
        # 기본 권한: Viewer 역할이 볼 수 있다. 단 권한 캐시(최대 ~30초) 때문에 레거시 /api/folders 와 새 /apis 경로가 서로 다른 시점에 반영된다
        both(200)
        assert folder["uid"] in {x.get("uid") for x in user.get("/api/search", type="dash-folder")}
        # 폴더 권한을 Admin 만 남기면 Viewer 는 403
        grafana.post(f"/api/folders/{folder['uid']}/permissions", {"items": [{"role": "Admin", "permission": 4}]})
        both(403)
        assert folder["uid"] not in {x.get("uid") for x in user.get("/api/search", type="dash-folder")}
        # 팀에 권한을 주면 팀원이 다시 본다
        team = grafana.post("/api/teams", {"name": f"learn-team-{tag}"})
        grafana.post(f"/api/teams/{team['teamId']}/members", {"userId": uid})
        grafana.post(f"/api/folders/{folder['uid']}/permissions", {"items": [{"role": "Admin", "permission": 4}, {"teamId": team["teamId"], "permission": 1}]})
        both(200)
        # 역할을 Editor 로 올리면 대시보드를 만들 수 있다 (Viewer 는 403)
        with pytest.raises(GrafanaError) as e:
            user.post("/api/dashboards/db", {"dashboard": {"title": f"u-{tag}", "uid": f"learn-10-u-{tag}"}})
        assert e.value.status == 403
        grafana.patch(f"/api/org/users/{uid}", {"role": "Editor"})

        def try_post():
            try:
                return user.post("/api/dashboards/db", {"dashboard": {"title": f"u-{tag}", "uid": f"learn-10-u-{tag}"}})
            except GrafanaError as err:
                assert err.status == 403
                return None
        assert wait_for(try_post, timeout=120, interval=1, what="editor role")["status"] == "success"
        grafana.delete(f"/api/dashboards/uid/learn-10-u-{tag}")
        # 조직은 완전히 분리된다: 새 조직엔 프로비저닝된 데이터소스가 없다 (프로비저닝은 orgId 1 기본)
        org = grafana.post("/api/orgs", {"name": f"learn-org-{tag}"})
        r = grafana.req("GET", "/api/datasources", headers={"X-Grafana-Org-Id": str(org["orgId"])})
        assert r.json() == []
        assert grafana.req("GET", "/api/search", headers={"X-Grafana-Org-Id": str(org["orgId"])}).json() == []
    finally:
        if org:
            grafana.delete(f"/api/orgs/{org['orgId']}")
        if team:
            grafana.delete(f"/api/teams/{team['teamId']}")
        if folder:
            grafana.delete(f"/api/folders/{folder['uid']}")
        grafana.delete(f"/api/admin/users/{uid}")
