"""notes/02-sync-policy.md 의 증거. 자동 sync / prune / selfHeal / allowEmpty / sync 옵션 / retry 의 동작."""
import time

import pytest

from conftest import (MANIFESTS, app_get, app_status, argocd, get_json, kubectl, refresh, resources, wait_app,
                      wait_for)

NS = "learn-argocd-02"
APP = "learn-02-auto"
OPTS = "learn-02-opts"
SRC = MANIFESTS / "02-sync-policy"
SERVER = "https://kubernetes.default.svc"


@pytest.fixture(scope="module", autouse=True)
def pushed(repo):
    repo.add_dir(SRC / "app")
    repo.write("app/README.md", "매니페스트가 모두 지워져도 디렉터리가 남도록 (Git 은 빈 디렉터리를 저장하지 않는다)\n")
    repo.add_dir(SRC / "app", "opts")
    repo.add_dir(SRC / "broken")
    repo.commit_push("v1")
    return repo


def op_state(name):
    return app_get(name)["status"].get("operationState", {})


def sync_result(name):
    return [(r["kind"], r["name"], r["message"]) for r in op_state(name)["syncResult"].get("resources", [])]


def test_automated_sync_deploys_without_manual_sync(repo, ns, apps):
    apps.append(APP)
    argocd("app", "create", APP, "--repo", repo.internal_url, "--path", "app", "--dest-server", SERVER,
           "--dest-namespace", ns, "--sync-policy", "automated")
    app = wait_app(APP)
    assert app["spec"]["syncPolicy"] == {"automated": {}}         # prune/selfHeal 기본 false
    assert app["status"]["history"][0]["initiatedBy"] == {"automated": True}
    assert get_json("get", "deploy", "web", ns=ns)["status"]["readyReplicas"] == 2
    assert op_state(APP)["operation"]["retry"] == {"limit": 5}    # 자동 sync 의 기본 retry 는 5회


def test_git_change_is_applied_automatically(repo, ns):
    repo.write("app/configmap.yaml", (repo.local / "app/configmap.yaml").read_text().replace("hello", "bonjour"))
    sha = repo.commit_push("greeting")
    refresh(APP)                                                   # 폴링(기본 3분) 대신 즉시 비교 → 자동 sync
    app = wait_for(lambda: app_get(APP)["status"]["sync"]["revision"] == sha
                   and app_status(APP) == ("Synced", "Healthy") and app_get(APP), what="auto sync")
    assert app["status"]["operationState"]["syncResult"]["revision"] == sha
    assert get_json("get", "cm", "web-config", ns=ns)["data"]["greeting"] == "bonjour"


def test_removed_resource_is_not_pruned_by_default(repo, ns):
    repo.remove("app/configmap.yaml")
    repo.commit_push("drop configmap")
    refresh(APP)
    app = wait_for(lambda: app_status(APP)[0] == "OutOfSync" and app_get(APP), what="OutOfSync")
    cm = [r for r in app["status"]["resources"] if r["kind"] == "ConfigMap" and r["name"] == "web-config"][0]
    assert cm["status"] == "OutOfSync" and cm["requiresPruning"] is True
    time.sleep(5)
    assert kubectl("get", "cm", "web-config", "-o", "name", ns=ns) == "configmap/web-config"   # 살아 있다
    assert app_status(APP)[0] == "OutOfSync"                       # prune 없이는 자동 sync 자체를 건너뛴다
    assert len(app["status"]["history"]) == 2                      # (prune 만 필요한 커밋은 sync 시도도 안 한다)


def test_enabling_auto_prune_takes_effect_on_next_refresh(ns):
    before = app_get(APP)["status"]["reconciledAt"]
    argocd("app", "set", APP, "--auto-prune")
    assert app_get(APP)["spec"]["syncPolicy"]["automated"] == {"prune": True}
    time.sleep(3)
    # syncPolicy 변경은 재비교(refresh) 사유가 아니다: 다음 refresh(주기 3분 또는 수동) 까지 아무 일도 없다
    assert app_get(APP)["status"]["reconciledAt"] == before
    assert kubectl("get", "cm", "web-config", "-o", "name", ns=ns) == "configmap/web-config"
    refresh(APP)
    wait_app(APP)
    assert kubectl("get", "cm", "web-config", "--ignore-not-found", ns=ns) == ""
    res = dict(((k, n), m) for k, n, m in sync_result(APP))
    assert res[("ConfigMap", "web-config")] == "pruned"
    assert res[("Deployment", "web")] == "deployment.apps/web unchanged"   # 전체 sync 는 모든 리소스를 거친다


def test_prune_false_annotation(repo, ns):
    repo.remove("app/configmap-keep.yaml")
    repo.commit_push("drop keep-me")
    refresh(APP)
    app = wait_for(lambda: app_get(APP)["status"]["sync"]["revision"] == repo.head() and app_get(APP),
                   what="revision")
    keep = [r for r in app["status"]["resources"] if r["name"] == "keep-me"][0]
    assert keep["requiresPruning"] is True and keep["status"] == "OutOfSync"
    time.sleep(5)
    assert kubectl("get", "cm", "keep-me", "-o", "name", ns=ns) == "configmap/keep-me"
    assert app_status(APP)[0] == "OutOfSync"                       # prune 못 하는 리소스가 있으면 앱도 OutOfSync 로 남는다
    kubectl("delete", "cm", "keep-me", ns=ns)                      # 직접 지워야 Synced
    refresh(APP)
    wait_app(APP)


def test_drift_stays_without_self_heal_then_heals(ns):
    kubectl("scale", "deploy/web", "--replicas=3", ns=ns)
    refresh(APP)
    assert wait_for(lambda: app_status(APP)[0] == "OutOfSync", what="drift OutOfSync")
    time.sleep(8)
    assert get_json("get", "deploy", "web", ns=ns)["spec"]["replicas"] == 3    # 같은 커밋이라 자동 sync 는 다시 안 돈다
    assert app_status(APP)[0] == "OutOfSync"
    hist_before = len(app_get(APP)["status"]["history"])

    argocd("app", "set", APP, "--self-heal")
    assert app_get(APP)["spec"]["syncPolicy"]["automated"] == {"prune": True, "selfHeal": True}
    refresh(APP)
    wait_app(APP, timeout=90)
    assert get_json("get", "deploy", "web", ns=ns)["spec"]["replicas"] == 2
    op = op_state(APP)
    assert op["operation"]["initiatedBy"] == {"automated": True}
    # selfHeal 은 OutOfSync 인 리소스만 골라 sync 한다 (부분 sync) → history 에는 남지 않는다
    assert [(r["kind"], r["name"]) for r in op["operation"]["sync"]["resources"]] == [("Deployment", "web")]
    assert len(app_get(APP)["status"]["history"]) == hist_before

    kubectl("scale", "deploy/web", "--replicas=3", ns=ns)         # refresh 없이도 watch 이벤트로 바로 고친다
    wait_for(lambda: get_json("get", "deploy", "web", ns=ns)["spec"]["replicas"] == 2, timeout=90, what="self heal")


def test_empty_git_is_refused_unless_allow_empty(repo, ns):
    repo.remove("app/deployment.yaml")                             # README.md 만 남는다 = 리소스 0개
    repo.commit_push("delete everything")
    refresh(APP)
    app = wait_for(lambda: any(c["type"] == "SyncError" for c in app_get(APP)["status"].get("conditions", []))
                   and app_get(APP), what="SyncError")
    msg = [c["message"] for c in app["status"]["conditions"] if c["type"] == "SyncError"][0]
    assert "auto-sync will wipe out all resources" in msg
    assert kubectl("get", "deploy", "web", "-o", "name", ns=ns) == "deployment.apps/web"   # 안전장치: 안 지웠다

    argocd("app", "set", APP, "--allow-empty")
    refresh(APP)
    wait_for(lambda: kubectl("get", "deploy", "web", "--ignore-not-found", ns=ns) == "", what="pruned all")
    app = wait_app(APP)                                            # 리소스 0개여도 Synced/Healthy
    assert app["status"].get("resources", []) == []
    assert not any(c["type"] == "SyncError" for c in app["status"].get("conditions", []))


def test_sync_fails_without_create_namespace(repo, apps):
    name = "learn-02-ns"
    apps.append(name)
    other_ns = "learn-argocd-02-created"
    kubectl("delete", "ns", other_ns, "--ignore-not-found", "--wait=true", check=False)
    argocd("app", "create", name, "--repo", repo.internal_url, "--path", "opts", "--dest-server", SERVER,
           "--dest-namespace", other_ns)
    argocd("app", "sync", name, check=False)
    st = wait_for(lambda: op_state(name).get("phase") in ("Failed", "Error") and op_state(name), what="sync 실패")
    assert st["phase"] == "Failed"
    assert any("not found" in r.get("message", "") for r in st["syncResult"]["resources"])   # namespaces "..." not found
    assert kubectl("get", "ns", other_ns, "--ignore-not-found") == ""

    argocd("app", "set", name, "--sync-option", "CreateNamespace=true")
    assert app_get(name)["spec"]["syncPolicy"] == {"syncOptions": ["CreateNamespace=true"]}
    argocd("app", "sync", name)
    wait_app(name)
    assert kubectl("get", "ns", other_ns, "-o", "name") == f"namespace/{other_ns}"
    # 만들어진 네임스페이스는 앱 리소스 목록에 들어가지 않고(관리 대상 아님) 앱을 지워도 남는다
    assert "Namespace" not in {r["kind"] for r in app_get(name)["status"]["resources"]}
    kubectl("delete", "ns", other_ns, "--wait=false", check=False)


def test_apply_out_of_sync_only(repo, ns, apps):
    apps.append(OPTS)
    argocd("app", "create", OPTS, "--repo", repo.internal_url, "--path", "opts", "--dest-server", SERVER,
           "--dest-namespace", ns, "--sync-policy", "automated", "--auto-prune",
           "--sync-option", "ApplyOutOfSyncOnly=true")
    wait_app(OPTS)
    assert sorted(m for _, _, m in sync_result(OPTS)) == [
        "configmap/keep-me created", "configmap/web-config created", "deployment.apps/web created"]
    kubectl("delete", "cm", "web-config", ns=ns)
    refresh(OPTS)
    wait_for(lambda: resources(OPTS)["ConfigMap/web-config"][0] == "OutOfSync", what="OutOfSync")
    time.sleep(3)
    assert app_status(OPTS)[0] == "OutOfSync"                      # 같은 커밋 + selfHeal 없음 → 자동 sync 안 함
    argocd("app", "sync", OPTS)                                    # 수동 sync: OutOfSync 인 것만 apply
    wait_app(OPTS)
    assert sync_result(OPTS) == [("ConfigMap", "web-config", "configmap/web-config created")]


def test_replace_vs_apply(ns):
    kubectl("patch", "app", OPTS, "--type=merge", "-p", '{"spec":{"syncPolicy":{"syncOptions":[]}}}', ns="argocd")
    kubectl("label", "cm", "web-config", "manual=yes", ns=ns)      # 라이브에만 있는 라벨: diff 가 아니다
    refresh(OPTS)
    assert app_status(OPTS) == ("Synced", "Healthy")
    argocd("app", "sync", OPTS)
    wait_app(OPTS)
    assert ("ConfigMap", "web-config", "configmap/web-config unchanged") in sync_result(OPTS)
    assert get_json("get", "cm", "web-config", ns=ns)["metadata"]["labels"]["manual"] == "yes"   # apply 는 남긴다

    kubectl("patch", "app", OPTS, "--type=merge", "-p", '{"spec":{"syncPolicy":{"syncOptions":["Replace=true"]}}}',
            ns="argocd")
    argocd("app", "sync", OPTS)
    wait_app(OPTS)
    assert all(m.endswith("replaced") for _, _, m in sync_result(OPTS))
    assert "manual" not in get_json("get", "cm", "web-config", ns=ns)["metadata"].get("labels", {})   # replace 는 덮어쓴다


def test_retry_limit(repo, ns, apps):
    name = "learn-02-retry"
    apps.append(name)
    argocd("app", "create", name, "--repo", repo.internal_url, "--path", "broken", "--dest-server", SERVER,
           "--dest-namespace", ns, "--sync-retry-limit", "2",
           "--sync-retry-backoff-duration", "1s", "--sync-retry-backoff-factor", "2",
           "--sync-retry-backoff-max-duration", "10s")
    assert app_get(name)["spec"]["syncPolicy"]["retry"] == {
        "limit": 2, "backoff": {"duration": "1s", "factor": 2, "maxDuration": "10s"}}
    argocd("app", "sync", name, check=False)
    st = wait_for(lambda: op_state(name).get("phase") == "Failed" and op_state(name).get("retryCount") == 2
                  and op_state(name), timeout=90, what="retry 2회 뒤 Failed")
    assert any("Bad_Name" in r.get("message", "") or "Invalid value" in r.get("message", "")
               for r in st["syncResult"]["resources"])
    assert app_status(name) == ("OutOfSync", "Missing")


def test_declared_policy_yaml(repo, apps):
    name = "learn-02-declared"
    dest = "learn-argocd-02-declared"
    apps.append(name)
    text = (SRC / "application-automated.yaml").read_text().replace("REPO_URL", repo.internal_url) \
        .replace("DEST_NS", dest)
    kubectl("apply", "-f", "-", input=text)
    app = wait_app(name)
    assert app["spec"]["syncPolicy"]["automated"] == {"prune": True, "selfHeal": True}
    assert app["status"]["history"][0]["initiatedBy"] == {"automated": True}
    assert kubectl("get", "cm", "web-config", "-o", "name", ns=dest) == "configmap/web-config"
    # enabled=false 로 설정은 남기고 자동 sync 만 끌 수 있다
    kubectl("patch", "app", name, "--type=merge", "-p", '{"spec":{"syncPolicy":{"automated":{"enabled":false}}}}',
            ns="argocd")
    assert app_get(name)["spec"]["syncPolicy"]["automated"] == {"enabled": False, "prune": True, "selfHeal": True}
    kubectl("delete", "cm", "web-config", ns=dest)
    refresh(name)
    time.sleep(8)
    assert app_status(name)[0] == "OutOfSync"
    assert kubectl("get", "cm", "web-config", "--ignore-not-found", ns=dest) == ""
    kubectl("delete", "ns", dest, "--wait=false", check=False)
