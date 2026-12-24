"""notes/06-project.md 의 증거. AppProject 의 소스/목적지/리소스 제한, 역할 토큰, sync window, 고아 리소스 경고."""
import json
import subprocess
import time

import pytest

from conftest import (ARGOCD_CONFIG, ARGOCD_NS, MANIFESTS, app_get, app_status, argocd, argocd_json, get_json,
                      kubectl, refresh, wait_app, wait_for)

NS = "learn-argocd-06"
SRC = MANIFESTS / "06-project"
SERVER = "https://kubernetes.default.svc"
PROJ = "learn-06"
APP = "learn-06-app"


@pytest.fixture(scope="module", autouse=True)
def pushed(repo):
    for d in ["app", "cluster-scoped", "with-secret"]:
        repo.add_dir(SRC / d)
    repo.commit_push("v1")
    return repo


@pytest.fixture(scope="module", autouse=True)
def project(repo, ns):
    text = (SRC / "project.yaml").read_text().replace("REPO_URL", repo.internal_url).replace("DEST_NS", ns)
    kubectl("apply", "-f", "-", input=text)
    yield PROJ
    kubectl("delete", "appproject", PROJ, "--ignore-not-found", ns=ARGOCD_NS, check=False)


def conditions(name):
    return {c["type"]: c["message"] for c in app_get(name).get("status", {}).get("conditions", [])}


def test_project_spec_and_allowed_app(repo, ns, apps):
    proj = get_json("get", "appproject", PROJ, ns=ARGOCD_NS)["spec"]
    assert proj["sourceRepos"] == [repo.internal_url]
    assert proj["destinations"] == [{"server": SERVER, "namespace": ns}]
    assert "clusterResourceWhitelist" not in proj or proj["clusterResourceWhitelist"] == []
    assert argocd_json("proj", "get", PROJ)["metadata"]["name"] == PROJ
    apps.append(APP)
    argocd("app", "create", APP, "--project", PROJ, "--repo", repo.internal_url, "--path", "app",
           "--dest-server", SERVER, "--dest-namespace", ns)
    argocd("app", "sync", APP)
    wait_app(APP)
    assert app_get(APP)["spec"]["project"] == PROJ


def test_source_and_destination_restrictions(repo, ns, apps):
    # CLI 는 만들기 전에 검증해 거부한다
    r = subprocess.run(["argocd", "--config", str(ARGOCD_CONFIG), "--port-forward", "--port-forward-namespace", ARGOCD_NS,
                        "app", "create", "learn-06-badrepo", "--project", PROJ,
                        "--repo", "https://github.com/argoproj/argocd-example-apps.git", "--path", "guestbook",
                        "--dest-server", SERVER, "--dest-namespace", ns], capture_output=True, text=True)
    assert r.returncode != 0 and "is not permitted in project" in r.stderr
    r = subprocess.run(["argocd", "--config", str(ARGOCD_CONFIG), "--port-forward", "--port-forward-namespace", ARGOCD_NS,
                        "app", "create", "learn-06-badns", "--project", PROJ, "--repo", repo.internal_url,
                        "--path", "app", "--dest-server", SERVER, "--dest-namespace", "default"],
                       capture_output=True, text=True)
    assert r.returncode != 0 and "do not match any of the allowed destinations in project" in r.stderr
    # kubectl 로는 만들 수 있지만 InvalidSpecError 조건이 붙고 아무것도 하지 않는다
    name = "learn-06-badns"
    apps.append(name)
    kubectl("apply", "-f", "-", ns=ARGOCD_NS, input=json.dumps({
        "apiVersion": "argoproj.io/v1alpha1", "kind": "Application", "metadata": {"name": name},
        "spec": {"project": PROJ, "source": {"repoURL": repo.internal_url, "path": "app"},
                 "destination": {"server": SERVER, "namespace": "default"},
                 "syncPolicy": {"automated": {}}}}))
    conds = wait_for(lambda: "InvalidSpecError" in conditions(name) and conditions(name), what="InvalidSpecError")
    assert "allowed destinations in project" in conds["InvalidSpecError"]
    assert app_status(name) == ("Unknown", "Unknown")             # 비교조차 하지 않는다
    assert kubectl("get", "cm", "app-config", "--ignore-not-found", ns="default") == ""


def test_cluster_scoped_resources_need_whitelist(repo, ns, apps):
    name = "learn-06-cluster"
    apps.append(name)
    argocd("app", "create", name, "--project", PROJ, "--repo", repo.internal_url, "--path", "cluster-scoped",
           "--dest-server", SERVER, "--dest-namespace", ns)
    r = argocd("app", "sync", name, check=False)
    st = wait_for(lambda: app_get(name)["status"].get("operationState", {}).get("phase") == "Failed"
                  and app_get(name)["status"]["operationState"], what="sync Failed")
    msgs = [x["message"] for x in st["syncResult"]["resources"]]
    assert any("ClusterRole is not permitted in project" in m for m in msgs)
    assert kubectl("get", "clusterrole", "learn-06-reader", "--ignore-not-found") == ""

    argocd("proj", "allow-cluster-resource", PROJ, "rbac.authorization.k8s.io", "ClusterRole")
    assert get_json("get", "appproject", PROJ, ns=ARGOCD_NS)["spec"]["clusterResourceWhitelist"] == [
        {"group": "rbac.authorization.k8s.io", "kind": "ClusterRole"}]
    argocd("app", "sync", name)
    wait_app(name)
    assert kubectl("get", "clusterrole", "learn-06-reader", "-o", "name") == "clusterrole.rbac.authorization.k8s.io/learn-06-reader"


def test_namespace_resource_blacklist(repo, ns, apps):
    name = "learn-06-secret"
    apps.append(name)
    argocd("app", "create", name, "--project", PROJ, "--repo", repo.internal_url, "--path", "with-secret",
           "--dest-server", SERVER, "--dest-namespace", ns)
    argocd("app", "sync", name, check=False)
    st = wait_for(lambda: app_get(name)["status"].get("operationState", {}).get("phase") == "Failed"
                  and app_get(name)["status"]["operationState"], what="sync Failed")
    assert any("Secret is not permitted in project" in x["message"] for x in st["syncResult"]["resources"])
    argocd("proj", "allow-namespace-resource", PROJ, "", "Secret")   # 블랙리스트에서 제거
    assert "namespaceResourceBlacklist" not in get_json("get", "appproject", PROJ, ns=ARGOCD_NS)["spec"]
    argocd("app", "sync", name)
    wait_app(name)


def test_project_role_token_is_scoped_by_policy(ns):
    argocd("proj", "role", "create", PROJ, "reader", "--description", "읽기 전용")
    argocd("proj", "role", "add-policy", PROJ, "reader", "--action", "get", "--permission", "allow", "--object", "*")
    role = [r for r in get_json("get", "appproject", PROJ, ns=ARGOCD_NS)["spec"]["roles"] if r["name"] == "reader"][0]
    assert role["policies"] == [f"p, proj:{PROJ}:reader, applications, get, {PROJ}/*, allow"]
    token = argocd("proj", "role", "create-token", PROJ, "reader", "-e", "10m", "--token-only")
    assert token.count(".") == 2                                  # JWT
    assert len(get_json("get", "appproject", PROJ, ns=ARGOCD_NS)["status"]["jwtTokensByRole"]["reader"]["items"]) == 1

    def as_reader(*args, check=True):
        return argocd("--auth-token", token, *args, check=check)
    assert as_reader("account", "get-user-info", "-o", "json") == json.dumps(
        {"loggedIn": True, "username": f"proj:{PROJ}:reader", "iss": "argocd"}, indent=2)
    assert as_reader("app", "get", APP, "-o", "json")              # get 은 허용
    assert [a["metadata"]["name"] for a in json.loads(as_reader("app", "list", "-o", "json"))] \
        == sorted(a["metadata"]["name"] for a in get_json("get", "app", ns=ARGOCD_NS)["items"]
                  if a["spec"]["project"] == PROJ)                 # list 는 이 프로젝트 것만 보인다
    with pytest.raises(RuntimeError, match="PermissionDenied.*applications, sync"):   # sync 는 정책에 없다
        as_reader("app", "sync", APP)
    with pytest.raises(RuntimeError, match="PermissionDenied"):    # 다른 프로젝트는 안 보인다
        as_reader("proj", "get", "default")

    argocd("proj", "role", "delete-token", PROJ, "reader",
           str(get_json("get", "appproject", PROJ, ns=ARGOCD_NS)["status"]["jwtTokensByRole"]["reader"]["items"][0]["iat"]))
    with pytest.raises(RuntimeError):                              # 폐기된 토큰
        as_reader("app", "get", APP)


def test_sync_window_deny_blocks_sync(ns):
    argocd("proj", "windows", "add", PROJ, "--kind", "deny", "--schedule", "* * * * *", "--duration", "1h",
           "--applications", "*")                                  # 지금 항상 활성인 deny 윈도우
    win = get_json("get", "appproject", PROJ, ns=ARGOCD_NS)["spec"]["syncWindows"][0]
    assert win == {"kind": "deny", "schedule": "* * * * *", "duration": "1h", "applications": ["*"], "timeZone": "UTC"}
    assert "SyncWindow:         Sync Denied" in argocd("app", "get", APP)
    with pytest.raises(RuntimeError, match="blocked by sync window"):
        argocd("app", "sync", APP)
    # manualSync: 수동은 허용, 자동만 막는다
    argocd("proj", "windows", "enable-manual-sync", PROJ, "0")
    assert get_json("get", "appproject", PROJ, ns=ARGOCD_NS)["spec"]["syncWindows"][0]["manualSync"] is True
    assert "SyncWindow:         Manual Allowed" in argocd("app", "get", APP)
    argocd("app", "sync", APP)
    wait_app(APP)
    argocd("proj", "windows", "delete", PROJ, "0")
    assert "syncWindows" not in get_json("get", "appproject", PROJ, ns=ARGOCD_NS)["spec"]
    assert "SyncWindow:         Sync Allowed" in argocd("app", "get", APP)


def test_orphaned_resources_warning(ns):
    kubectl("create", "cm", "made-by-hand", "--from-literal=k=v", ns=ns)
    def warned():
        refresh(APP)
        return conditions(APP).get("OrphanedResourceWarning")
    msg = wait_for(warned, timeout=60, what="OrphanedResourceWarning")
    assert msg == "Application has 1 orphaned resources"       # 어떤 리소스인지는 UI(Show Orphaned)/API 로 본다
    assert app_status(APP) == ("Synced", "Healthy")               # 경고일 뿐 상태는 그대로
    kubectl("delete", "cm", "made-by-hand", ns=ns)
    wait_for(lambda: (refresh(APP) or True) and "OrphanedResourceWarning" not in conditions(APP), timeout=60,
             what="경고 해제")


def test_project_with_apps_cannot_be_deleted():
    with pytest.raises(RuntimeError, match="project is referenced by 4 applications"):
        argocd("proj", "delete", PROJ)
    assert kubectl("get", "appproject", PROJ, "-o", "name", ns=ARGOCD_NS) == f"appproject.argoproj.io/{PROJ}"
