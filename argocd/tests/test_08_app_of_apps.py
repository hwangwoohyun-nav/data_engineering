"""notes/08-app-of-apps.md 의 증거. 부모 앱이 자식 Application 을 만들 때의 소유/health/wave, 그리고 finalizer 에 따른 삭제 의미."""
import json
import time
from datetime import datetime, timezone

import pytest

from conftest import (ARGOCD_NS, MANIFESTS, app_get, app_status, argocd, get_json, kubectl, refresh, resources,
                      wait_app, wait_for)

NS = "learn-argocd-08"
SRC = MANIFESTS / "08-app-of-apps"
SERVER = "https://kubernetes.default.svc"
ROOT = "learn-08-root"
A, B, C = "learn-08-child-a", "learn-08-child-b", "learn-08-child-c"


@pytest.fixture(scope="module", autouse=True)
def pushed(repo, ns):
    for d in ["child-a", "child-b", "child-c"]:
        repo.add_dir(SRC / d)
    for f in ["child-a.yaml", "child-b.yaml", "child-c.yaml"]:
        repo.write(f"apps/{f}", (SRC / "apps" / f).read_text().replace("REPO_URL", repo.internal_url)
                   .replace("DEST_NS", ns))
    repo.commit_push("v1")
    return repo


@pytest.fixture(scope="module", autouse=True)
def cleanup(apps):
    yield
    for n in [A, B, C]:                                   # 부모가 못 지운 자식이 있으면 치운다
        if kubectl("get", "app", n, "--ignore-not-found", ns=ARGOCD_NS):
            apps.append(n)


@pytest.fixture(scope="module")
def argocd_cm():
    original = get_json("get", "cm", "argocd-cm", ns=ARGOCD_NS).get("data", {})
    yield
    for key in set(get_json("get", "cm", "argocd-cm", ns=ARGOCD_NS).get("data", {})) - set(original):
        kubectl("patch", "cm", "argocd-cm", "--type=json", "-p",
                json.dumps([{"op": "remove", "path": "/data/" + key.replace("/", "~1")}]), ns=ARGOCD_NS)


def ts(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def exists(kind, name, ns):
    return kubectl("get", kind, name, "--ignore-not-found", "-o", "name", ns=ns) != ""


def test_parent_sync_creates_child_applications(repo, ns, apps):
    apps.append(ROOT)
    argocd("app", "create", ROOT, "--repo", repo.internal_url, "--path", "apps", "--dest-server", SERVER,
           "--dest-namespace", ARGOCD_NS)                  # 자식 Application 은 argocd 네임스페이스에 만든다
    argocd("app", "sync", ROOT)
    root = wait_app(ROOT)
    assert {(r["kind"], r["name"]) for r in root["status"]["resources"]} == {("Application", A), ("Application", B),
                                                                              ("Application", C)}
    for child in (A, B, C):
        wait_app(child)                                   # 자식은 automated 라 스스로 sync 한다
    assert app_get(A)["metadata"]["annotations"]["argocd.argoproj.io/tracking-id"] == f"{ROOT}:argoproj.io/Application:{ARGOCD_NS}/{A}"
    assert app_get(A)["metadata"]["finalizers"] == ["resources-finalizer.argocd.argoproj.io"]
    assert "finalizers" not in app_get(C)["metadata"]
    # Application 종류에는 내장 health 가 없다 → 자식 health 는 비어 있고 부모는 Healthy
    assert {k: v[1] for k, v in resources(ROOT).items()} == {f"Application/{A}": None, f"Application/{B}": None,
                                                              f"Application/{C}": None}
    assert exists("deploy", "child-a", ns) and exists("cm", "child-b", ns) and exists("cm", "child-c", ns)


def test_waves_do_not_wait_without_application_health(ns):
    # 첫 sync 때 wave 0(child-a) 와 wave 1(child-b) 앱이 거의 동시에 만들어졌다: Application 에 health 가 없어 기다릴 것이 없다
    a, b = ts(app_get(A)["metadata"]["creationTimestamp"]), ts(app_get(B)["metadata"]["creationTimestamp"])
    assert 0 <= (b - a).total_seconds() <= 3
    avail = [c for c in get_json("get", "deploy", "child-a", ns=ns)["status"]["conditions"] if c["type"] == "Available"][0]
    assert ts(avail["lastTransitionTime"]) >= b           # child-a 가 Healthy 가 되기 전에 child-b 가 이미 있었다


def test_waves_wait_with_application_health_lua(repo, ns, argocd_cm):
    kubectl("patch", "cm", "argocd-cm", "--type=merge", "-p", (SRC / "application-health-lua.yaml").read_text(),
            ns=ARGOCD_NS)
    def healthy_children():
        refresh(ROOT)
        return {k: v[1] for k, v in resources(ROOT).items()} == {f"Application/{A}": "Healthy", f"Application/{B}": "Healthy",
                                                                  f"Application/{C}": "Healthy"}
    wait_for(healthy_children, timeout=90, what="자식 health 가 보임")
    # child-a 를 롤아웃 중(Progressing) 으로 만들고 child-b 를 지운 뒤 부모를 sync 하면, wave 1 은 child-a 가 Healthy 가 될 때까지 기다린다
    repo.write("child-a/deployment.yaml", (repo.local / "child-a/deployment.yaml").read_text().replace("1.27", "1.28"))
    repo.commit_push("bump child-a")
    argocd("app", "delete", B, "--yes", "--cascade=true")
    wait_for(lambda: not exists("app", B, ARGOCD_NS) and not exists("cm", "child-b", ns), what="child-b 삭제")
    refresh(A)                                            # child-a 자동 sync 시작 → Progressing
    wait_for(lambda: app_status(A)[1] == "Progressing", timeout=60, what="child-a Progressing")
    refresh(ROOT)
    assert app_status(A)[1] == "Progressing"              # sync 를 시작하는 순간 wave 0 자식은 아직 Progressing
    argocd("app", "sync", ROOT)
    wait_app(ROOT)
    # wave 1 의 child-b 는 child-a 의 Deployment 가 Available(Healthy) 이 된 뒤에야 만들어졌다
    avail = [c for c in get_json("get", "deploy", "child-a", ns=ns)["status"]["conditions"] if c["type"] == "Available"][0]
    assert ts(app_get(B)["metadata"]["creationTimestamp"]) >= ts(avail["lastTransitionTime"])
    assert app_get(ROOT)["status"]["operationState"]["syncResult"]["resources"][-1]["name"] == B   # wave 1 이 마지막
    wait_app(B)


def test_delete_without_finalizer_leaves_resources_then_parent_adopts(ns):
    kubectl("delete", "app", C, ns=ARGOCD_NS)             # finalizer 없음 → 앱만 사라진다
    assert exists("cm", "child-c", ns)
    assert get_json("get", "cm", "child-c", ns=ns)["metadata"]["annotations"]["argocd.argoproj.io/tracking-id"] \
        == f"{C}:/ConfigMap:{ns}/child-c"                 # 추적 애노테이션은 그대로
    refresh(ROOT)
    assert resources(ROOT)[f"Application/{C}"][0] == "OutOfSync"
    argocd("app", "sync", ROOT)
    wait_app(ROOT)
    app = wait_app(C)                                     # 같은 이름으로 다시 생기자마자 Synced: 남아 있던 리소스를 입양
    assert "operationState" not in app["status"] and "history" not in app["status"]   # sync 를 한 번도 안 돌았다


def test_argocd_delete_adds_finalizer_and_propagation_policy(ns):
    argocd("app", "delete", C, "--yes", "--cascade=true", "--propagation-policy", "background")
    # 삭제 중 잠깐 finalizer 가 보인다 (controller 가 리소스를 지운 뒤 뗀다)
    fin = wait_for(lambda: (kubectl("get", "app", C, "--ignore-not-found", "-o", "jsonpath={.metadata.finalizers}", ns=ARGOCD_NS)
                            or "gone"), interval=0.2, timeout=10, what="finalizer")
    assert fin in ('["resources-finalizer.argocd.argoproj.io/background"]', "gone")
    wait_for(lambda: not exists("app", C, ARGOCD_NS) and not exists("cm", "child-c", ns), what="cascade 삭제")
    argocd("app", "sync", ROOT)                           # 부모가 다시 만든다 (이번엔 리소스도 새로)
    wait_app(ROOT)
    app = wait_app(C)
    assert app["status"]["operationState"]["syncResult"]["resources"][0]["message"] == "configmap/child-c created"


def test_prune_children_from_git(repo, ns):
    repo.remove("apps/child-c.yaml")
    repo.remove("apps/child-b.yaml")
    repo.commit_push("drop child-b and child-c")
    refresh(ROOT)
    assert app_status(ROOT)[0] == "OutOfSync"
    argocd("app", "sync", ROOT, "--prune")
    wait_app(ROOT)
    wait_for(lambda: not exists("app", B, ARGOCD_NS) and not exists("app", C, ARGOCD_NS), what="자식 앱 prune")
    wait_for(lambda: not exists("cm", "child-b", ns), what="finalizer 있는 자식의 리소스 삭제")
    time.sleep(3)
    assert exists("cm", "child-c", ns)                    # finalizer 없는 자식의 리소스는 고아로 남는다
    assert {r["name"] for r in app_get(ROOT)["status"]["resources"]} == {A}


def test_parent_cascade_delete_removes_everything(ns, apps):
    argocd("app", "delete", ROOT, "--yes", "--cascade=true")
    wait_for(lambda: not exists("app", ROOT, ARGOCD_NS), what="부모 삭제")
    apps.remove(ROOT)
    wait_for(lambda: not exists("app", A, ARGOCD_NS) and not exists("deploy", "child-a", ns), what="자식과 리소스 삭제")
    assert exists("cm", "child-c", ns)                    # 아까 고아가 된 리소스는 아무도 안 지운다
