"""notes/05-waves-hooks.md 의 증거. sync wave 순서, 앞 wave 의 health 대기, 훅 단계와 삭제 정책, Helm 훅 매핑, PostDelete."""
from datetime import datetime, timezone

import pytest

from conftest import (ARGOCD_NS, MANIFESTS, app_get, app_status, argocd, get_json, kubectl, resources, wait_app,
                      wait_for)

NS = "learn-argocd-05"
SRC = MANIFESTS / "05-waves-hooks"
SERVER = "https://kubernetes.default.svc"
WAVES, BLOCKED, HOOKS, FAIL, HELM, PD = ("learn-05-waves", "learn-05-blocked", "learn-05-hooks", "learn-05-fail",
                                        "learn-05-helm", "learn-05-postdelete")


@pytest.fixture(scope="module", autouse=True)
def pushed(repo):
    for d in ["waves", "blocked", "hooks", "hooks-fail", "helm-hooks", "postdelete", "postdelete-clean"]:
        repo.add_dir(SRC / d)
    repo.commit_push("v1")
    return repo


def create(name, repo, ns, path, apps, *extra):
    apps.append(name)
    argocd("app", "create", name, "--repo", repo.internal_url, "--path", path, "--dest-server", SERVER,
           "--dest-namespace", ns, *extra)


def op(name):
    return app_get(name)["status"].get("operationState", {})


def ts(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def created_at(kind, name, ns):
    return ts(get_json("get", kind, name, ns=ns)["metadata"]["creationTimestamp"])


def test_waves_apply_in_order_and_wait_for_health(repo, ns, apps):
    create(WAVES, repo, ns, "waves", apps)
    argocd("app", "sync", WAVES)
    wait_app(WAVES)
    t_minus1, t0, t_plus1 = (created_at("cm", "wave-minus1", ns), created_at("deploy", "wave0", ns),
                             created_at("cm", "wave-plus1", ns))
    assert t_minus1 <= t0 < t_plus1
    # wave 1 은 wave 0 의 Deployment 가 Available(minReadySeconds 3초) 이 된 뒤에야 만들어졌다
    avail = [c for c in get_json("get", "deploy", "wave0", ns=ns)["status"]["conditions"] if c["type"] == "Available"][0]
    assert ts(avail["lastTransitionTime"]) <= t_plus1
    assert (t_plus1 - t0).total_seconds() >= 3
    # syncResult 에는 wave 순서대로 들어간다
    assert [r["name"] for r in op(WAVES)["syncResult"]["resources"]] == ["wave-minus1", "wave0", "wave-plus1"]


def test_unhealthy_wave_blocks_later_waves(repo, ns, apps):
    create(BLOCKED, repo, ns, "blocked", apps)
    out = argocd("app", "sync", BLOCKED, "--timeout", "20", check=False)   # 20초 뒤 CLI 만 돌아온다
    st = op(BLOCKED)
    assert st["phase"] == "Running"                                      # operation 은 계속 진행 중
    assert "waiting for healthy state" in st["message"]
    assert kubectl("get", "cm", "after", "--ignore-not-found", ns=ns) == ""   # wave 1 은 시작도 안 했다
    assert {r["name"]: r["status"] for r in st["syncResult"]["resources"]} == {"never-healthy": "Synced"}
    argocd("app", "terminate-op", BLOCKED)
    st = wait_for(lambda: op(BLOCKED)["phase"] != "Running" and op(BLOCKED), what="terminate")
    assert st["phase"] == "Failed" and "terminated" in st["message"]
    assert app_status(BLOCKED)[0] == "OutOfSync"                          # after 가 없으니 OutOfSync


def test_hook_phases_and_delete_policies(repo, ns, apps):
    create(HOOKS, repo, ns, "hooks", apps)
    argocd("app", "sync", HOOKS)
    app = wait_app(HOOKS)
    # status.resources: 본 리소스는 sync 상태가 있고, 클러스터에 남아 있는 훅은 hook=true 로, Skip 리소스는 상태 없이 들어간다
    st = {f"{r['kind']}/{r['name']}": (r.get("status"), r.get("hook")) for r in app["status"]["resources"]}
    assert st == {"Deployment/web": ("Synced", None), "Service/web": ("Synced", None),
                  "Job/smoke-test": (None, True), "ConfigMap/not-applied": (None, None)}
    # `app manifests` 는 훅을 빼고 보여 준다 (Skip 은 포함)
    import yaml
    assert sorted(m["metadata"]["name"] for m in yaml.safe_load_all(argocd("app", "manifests", HOOKS)) if m) == \
        ["not-applied", "web", "web"]
    res = {r["name"]: r for r in app["status"]["operationState"]["syncResult"]["resources"]}
    assert res["db-migrate"]["hookType"] == "PreSync" and res["db-migrate"]["hookPhase"] == "Succeeded"
    assert res["smoke-test"]["hookType"] == "PostSync" and res["smoke-test"]["hookPhase"] == "Succeeded"
    assert res["db-migrate"]["syncPhase"] == "PreSync" and res["web"]["syncPhase"] == "Sync"
    assert "on-failure" not in res and "not-applied" not in res          # SyncFail 은 안 돌았고 Skip 은 적용 안 됨
    assert kubectl("get", "cm", "not-applied", "--ignore-not-found", ns=ns) == ""
    # 삭제 정책: HookSucceeded 는 사라졌고, 기본(BeforeHookCreation) 인 PostSync Job 은 남아 있다
    wait_for(lambda: kubectl("get", "job", "db-migrate", "--ignore-not-found", ns=ns) == "", what="HookSucceeded 삭제")
    first = get_json("get", "job", "smoke-test", ns=ns)
    assert first["status"].get("succeeded") == 1
    # 훅은 매번 다시 돈다: 다음 sync 에서 기존 Job 을 지우고 새로 만든다 (uid 가 바뀐다)
    argocd("app", "sync", HOOKS)
    wait_app(HOOKS)
    second = get_json("get", "job", "smoke-test", ns=ns)
    assert second["metadata"]["uid"] != first["metadata"]["uid"]
    # 훅은 history/상태에 영향 없이 Synced 를 유지한다
    assert app_status(HOOKS) == ("Synced", "Healthy")
    # 다시 만들어진 훅에는 hook-finalizer 가 붙어 있다 (첫 번째 Job 에는 없었다)
    assert "finalizers" not in first["metadata"]
    assert second["metadata"]["finalizers"] == ["argocd.argoproj.io/hook-finalizer"]


def test_leftover_hook_finalizer_blocks_cascade_delete(ns, apps):
    """3.6.7 에서 관찰: finalizer 가 남은 훅 Job 이 있으면 앱 cascade 삭제가 끝나지 않는다. finalizer 를 떼면 바로 끝난다."""
    argocd("app", "delete", HOOKS, "--yes", "--cascade=true")
    apps.remove(HOOKS)
    import time
    time.sleep(15)
    assert kubectl("get", "application", HOOKS, "-o", "jsonpath={.metadata.deletionTimestamp}", ns=ARGOCD_NS)
    job = get_json("get", "job", "smoke-test", ns=ns)["metadata"]
    assert job.get("deletionTimestamp") and job["finalizers"] == ["argocd.argoproj.io/hook-finalizer"]
    assert kubectl("get", "deploy", "web", "--ignore-not-found", ns=ns) == ""        # 관리 리소스는 이미 지워졌다
    kubectl("patch", "job", "smoke-test", "--type=json", "-p", '[{"op":"remove","path":"/metadata/finalizers"}]', ns=ns)
    wait_for(lambda: kubectl("get", "application", HOOKS, "--ignore-not-found", ns=ARGOCD_NS) == "", timeout=30,
             what="앱 삭제 완료")


def test_failed_presync_hook_stops_sync_and_runs_syncfail(repo, ns, apps):
    create(FAIL, repo, ns, "hooks-fail", apps)
    argocd("app", "sync", FAIL, check=False)
    st = wait_for(lambda: op(FAIL).get("phase") == "Failed" and op(FAIL), what="Failed")
    res = {r["name"]: r for r in st["syncResult"]["resources"]}
    assert res["precheck"]["hookPhase"] == "Failed"
    assert "main" not in res                                             # Sync 단계는 시작도 안 했다
    assert kubectl("get", "cm", "main", "--ignore-not-found", ns=ns) == ""
    assert res["on-failure"]["hookType"] == "SyncFail" and res["on-failure"]["hookPhase"] == "Succeeded"
    assert app_status(FAIL) == ("OutOfSync", "Missing")
    assert get_json("get", "job", "precheck", ns=ns)["status"].get("failed") == 1   # 실패한 훅은 조사용으로 남는다


def test_helm_hooks_are_mapped(repo, ns, apps):
    create(HELM, repo, ns, "helm-hooks", apps)
    import yaml
    wait_for(lambda: app_get(HELM).get("status", {}).get("sourceType"), what="sourceType")
    names = [m["metadata"]["name"] for m in yaml.safe_load_all(argocd("app", "manifests", HELM)) if m]
    assert names == [f"{HELM}-config"]                                   # 훅(pre-install Job) 은 미리보기에 안 나온다
    argocd("app", "sync", HELM)
    wait_app(HELM)
    res = [(r["name"], r.get("hookType"), r.get("hookPhase")) for r in op(HELM)["syncResult"]["resources"]]
    assert res[0] == (f"{HELM}-pre-install", "PreSync", "Succeeded")   # pre-install → PreSync, weight -5 → 먼저
    assert res[1][:2] == (f"{HELM}-config", None)                       # 일반 리소스엔 hookType 이 없다
    # hook-succeeded → HookSucceeded: 성공한 Job 은 지워진다
    wait_for(lambda: kubectl("get", "job", f"{HELM}-pre-install", "--ignore-not-found", ns=ns) == "", what="삭제")


def test_postdelete_hook_runs_on_app_deletion(repo, ns, apps):
    create(PD, repo, ns, "postdelete", apps)
    argocd("app", "sync", PD)
    wait_app(PD)
    assert kubectl("get", "job", "cleanup-external", "--ignore-not-found", ns=ns) == ""   # sync 중엔 안 돈다
    argocd("app", "delete", PD, "--yes", "--cascade=true")
    # 리소스가 지워진 뒤 PostDelete Job 이 생겨 돌고, 끝나면 앱 CR 이 사라진다
    job = wait_for(lambda: kubectl("get", "job", "cleanup-external", "--ignore-not-found", "-o", "name", ns=ns),
                   timeout=60, interval=0.5, what="PostDelete Job 생성")
    assert job == "job.batch/cleanup-external"
    assert kubectl("get", "cm", "main", "--ignore-not-found", ns=ns) == ""
    assert kubectl("get", "application", PD, "-o", "jsonpath={.metadata.deletionTimestamp}", ns=ARGOCD_NS)
    wait_for(lambda: kubectl("get", "application", PD, "--ignore-not-found", ns=ARGOCD_NS) == "", what="앱 삭제 완료")
    apps.remove(PD)
    # 삭제 정책이 없으면 끝난 PostDelete Job 은 남는다 (앱은 이미 없으므로 아무도 안 지운다)
    assert get_json("get", "job", "cleanup-external", ns=ns)["status"].get("succeeded") == 1
    kubectl("delete", "job", "cleanup-external", ns=ns)

    create(PD + "-clean", repo, ns, "postdelete-clean", apps)         # HookSucceeded 정책을 단 변형
    argocd("app", "sync", PD + "-clean")
    wait_app(PD + "-clean")
    argocd("app", "delete", PD + "-clean", "--yes", "--cascade=true")
    wait_for(lambda: kubectl("get", "application", PD + "-clean", "--ignore-not-found", ns=ARGOCD_NS) == "",
             what="앱 삭제 완료")
    apps.remove(PD + "-clean")
    wait_for(lambda: kubectl("get", "job", "cleanup-external", "--ignore-not-found", ns=ns) == "", timeout=30,
             what="훅 정리")
