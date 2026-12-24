"""notes/03-health-diff.md 의 증거. 내장 health 평가, 커스텀 Lua health, diff 정규화와 ignoreDifferences."""
import json
import time

import pytest
import yaml

from conftest import (ARGOCD_NS, MANIFESTS, app_get, app_status, argocd, argocd_json, get_json, kubectl, refresh,
                      resources, wait_app, wait_for)

NS = "learn-argocd-03"
SRC = MANIFESTS / "03-health-diff"
SERVER = "https://kubernetes.default.svc"
HEALTH, IGNORED, CUSTOM, DIFF = "learn-03-health", "learn-03-ignored", "learn-03-custom", "learn-03-diff"


@pytest.fixture(scope="module", autouse=True)
def pushed(repo):
    for d in ["health", "ignored", "custom", "diff"]:
        repo.add_dir(SRC / d)
    repo.commit_push("v1")
    return repo


@pytest.fixture(scope="module")
def argocd_cm():
    """argocd-cm 을 고치는 테스트용: 모듈이 끝나면 원래 data 로 되돌린다."""
    original = get_json("get", "cm", "argocd-cm", ns=ARGOCD_NS).get("data", {})
    yield
    kubectl("patch", "cm", "argocd-cm", "--type=merge", "-p", json.dumps({"data": original}), ns=ARGOCD_NS)
    for key in set(get_json("get", "cm", "argocd-cm", ns=ARGOCD_NS).get("data", {})) - set(original):
        kubectl("patch", "cm", "argocd-cm", "--type=json", "-p",
                json.dumps([{"op": "remove", "path": "/data/" + key.replace("/", "~1")}]), ns=ARGOCD_NS)


def create(name, repo, ns, path, apps, *extra):
    apps.append(name)
    argocd("app", "create", name, "--repo", repo.internal_url, "--path", path, "--dest-server", SERVER,
           "--dest-namespace", ns, *extra)


def health_of(name) -> dict[str, str]:
    return {k: v[1] for k, v in resources(name).items()}


def test_builtin_health_statuses(repo, ns, apps):
    create(HEALTH, repo, ns, "health", apps)
    argocd("app", "sync", HEALTH)
    # 생성 직후 몇 초는 캐시가 따라오지 못해 일부가 OutOfSync/Missing 으로 보일 수 있다 (CronJob 이 그랬다)
    h = wait_for(lambda: (x := health_of(HEALTH)) and "Missing" not in x.values()
                 and x.get("Deployment/bad-image") == "Progressing" and x, what="bad-image Progressing")
    assert h["Deployment/paused"] == "Suspended"                 # spec.paused
    assert h["Service/lb"] == "Progressing"                     # LoadBalancer 인데 ingress 주소가 없다
    assert h["PersistentVolumeClaim/data"] == "Progressing"     # Pending (WaitForFirstConsumer)
    assert h["CronJob/nightly"] == "Healthy"                    # CronJob 의 suspend 는 health 에 반영되지 않는다 (Job 은 Suspended)
    assert app_status(HEALTH)[0] == "Synced"
    # Job: 성공은 Healthy, 실패는 Degraded. 끝나는 데 몇 초 걸린다
    h = wait_for(lambda: (x := health_of(HEALTH))["Job/job-fail"] == "Degraded" and x["Job/job-ok"] == "Healthy" and x,
                 what="jobs")
    # progressDeadlineSeconds(15초) 가 지나면 Deployment 는 Degraded
    h = wait_for(lambda: (x := health_of(HEALTH))["Deployment/bad-image"] == "Degraded" and x, timeout=120,
                 what="bad-image Degraded")
    assert app_status(HEALTH) == ("Synced", "Degraded")         # 앱 health 는 가장 나쁜 리소스


def test_health_messages_explain_why():
    res = {f"{r['kind']}/{r['name']}": r.get("health", {}) for r in argocd_json("app", "get", HEALTH)["status"]["resources"]}
    assert "exceeded its progress deadline" in res["Deployment/bad-image"]["message"]
    assert res["Deployment/paused"]["message"] == "Deployment is paused"
    assert "Job has reached the specified backoff limit" in res["Job/job-fail"]["message"]
    assert "message" not in res["Service/lb"]                   # 메시지는 체크마다 다르다 (없을 수도)
    # 앱 health 의 원인 리소스는 status.health.message 가 아니라 CLI/UI 가 리소스 목록으로 보여 준다
    assert app_get(HEALTH)["status"]["health"]["status"] == "Degraded"


def test_ignore_healthcheck_annotation(repo, ns, apps):
    create(IGNORED, repo, ns, "ignored", apps)
    argocd("app", "sync", IGNORED)
    app = wait_app(IGNORED)                                      # 리소스 하나가 Degraded 로 가도 앱은 Healthy
    wait_for(lambda: health_of(IGNORED)["Deployment/bad-image-ignored"] == "Degraded", timeout=120, what="Degraded")
    assert app_status(IGNORED) == ("Synced", "Healthy")
    assert app["status"]["health"]["status"] == "Healthy"


def test_custom_lua_health_hot_reload(repo, ns, apps, argocd_cm):
    create(CUSTOM, repo, ns, "custom", apps)
    argocd("app", "sync", CUSTOM)
    wait_app(CUSTOM)
    assert health_of(CUSTOM)["ConfigMap/status-cm"] is None       # 내장 health 가 없는 종류는 health 자체가 없다

    kubectl("patch", "cm", "argocd-cm", "--type=merge", "-p", (SRC / "custom" / "health-lua.yaml").read_text(),
            ns=ARGOCD_NS)
    # 재시작 없이 반영된다 (설정 informer). 몇 초 걸릴 수 있으니 refresh 를 반복한다
    def degraded():
        refresh(CUSTOM)
        return app_status(CUSTOM) == ("Synced", "Degraded")
    wait_for(degraded, timeout=90, what="Lua health 반영")
    res = [r for r in argocd_json("app", "get", CUSTOM)["status"]["resources"] if r["name"] == "status-cm"][0]
    assert res["health"] == {"status": "Degraded", "message": "status=error"}

    repo.write("custom/configmap-status.yaml", (repo.local / "custom/configmap-status.yaml").read_text()
               .replace("status: error", "status: ok"))
    repo.commit_push("status ok")
    refresh(CUSTOM)
    argocd("app", "sync", CUSTOM)
    wait_app(CUSTOM)
    res = [r for r in argocd_json("app", "get", CUSTOM)["status"]["resources"] if r["name"] == "status-cm"][0]
    assert res["health"] == {"status": "Healthy", "message": "status=ok"}


def test_server_defaults_are_not_diffs(repo, ns, apps):
    create(DIFF, repo, ns, "diff", apps)
    argocd("app", "sync", DIFF)
    wait_app(DIFF)
    live = get_json("get", "deploy", "web", ns=ns)
    desired = yaml.safe_load((SRC / "diff" / "deployment.yaml").read_text())
    assert "strategy" not in desired["spec"] and live["spec"]["strategy"]["type"] == "RollingUpdate"   # 서버가 채웠다
    assert live["spec"]["template"]["spec"]["terminationGracePeriodSeconds"] == 30
    assert get_json("get", "svc", "web", ns=ns)["spec"]["clusterIP"]
    assert argocd("app", "diff", DIFF, check=False) == ""        # 그래도 차이 없음: Git 에 없는 필드는 비교하지 않는다
    assert app_status(DIFF) == ("Synced", "Healthy")

    kubectl("label", "deploy", "web", "team=data", ns=ns)        # 라이브에만 추가한 라벨
    kubectl("set", "env", "deploy/web", "EXTRA=1", ns=ns)        # 라이브에만 추가한 env (Git 엔 env 키 자체가 없다)
    wait_for(lambda: get_json("get", "deploy", "web", ns=ns)["status"].get("updatedReplicas") == 2
             and get_json("get", "deploy", "web", ns=ns)["status"].get("readyReplicas") == 2, what="rollout")
    refresh(DIFF)
    assert app_status(DIFF) == ("Synced", "Healthy")             # 둘 다 diff 가 아니다: Git 이 말하지 않는 필드는 비교 안 함
    argocd("app", "sync", DIFF)
    wait_app(DIFF)
    live = get_json("get", "deploy", "web", ns=ns)
    assert live["spec"]["template"]["spec"]["containers"][0]["env"] == [{"name": "EXTRA", "value": "1"}]   # apply 도 남긴다
    assert live["metadata"]["labels"]["team"] == "data"

    kubectl("set", "image", "deploy/web", "web=nginx:1.28-alpine", ns=ns)   # Git 이 정한 필드를 바꾸면 diff
    refresh(DIFF)
    assert app_status(DIFF)[0] == "OutOfSync"
    diff = argocd("app", "diff", DIFF, check=False)
    assert "1.27-alpine" in diff and "1.28-alpine" in diff and "EXTRA" not in diff
    argocd("app", "sync", DIFF)
    wait_app(DIFF)


def test_ignore_differences_changes_diff_but_not_sync(ns):
    kubectl("scale", "deploy/web", "--replicas=3", ns=ns)
    refresh(DIFF)
    assert app_status(DIFF)[0] == "OutOfSync"
    kubectl("patch", "app", DIFF, "--type=merge", "-p", json.dumps({"spec": {"ignoreDifferences": [
        {"group": "apps", "kind": "Deployment", "jsonPointers": ["/spec/replicas"]}]}}), ns=ARGOCD_NS)
    refresh(DIFF)
    assert app_status(DIFF)[0] == "Synced"                       # 비교에서 replicas 를 뺐다 (health 는 새 Pod 뜰 때까지 Progressing)
    wait_app(DIFF)
    argocd("app", "sync", DIFF)
    wait_app(DIFF)
    assert get_json("get", "deploy", "web", ns=ns)["spec"]["replicas"] == 2   # 하지만 sync 는 Git 값(2) 을 적용했다

    kubectl("patch", "app", DIFF, "--type=merge", "-p",
            json.dumps({"spec": {"syncPolicy": {"syncOptions": ["RespectIgnoreDifferences=true"]}}}), ns=ARGOCD_NS)
    kubectl("scale", "deploy/web", "--replicas=3", ns=ns)
    refresh(DIFF)
    argocd("app", "sync", DIFF)
    wait_app(DIFF)
    assert get_json("get", "deploy", "web", ns=ns)["spec"]["replicas"] == 3   # 무시한 필드는 라이브 값을 유지


def test_jq_path_expression_and_declared_yaml(repo, ns):
    text = (SRC / "application-ignore-differences.yaml").read_text().replace("REPO_URL", repo.internal_url) \
        .replace("DEST_NS", ns)
    kubectl("apply", "-f", "-", input=text)                      # 같은 이름의 앱을 선언적으로 덮어쓴다
    kubectl("set", "image", "deploy/web", "web=nginx:1.28-alpine", ns=ns)
    refresh(DIFF)
    assert app_status(DIFF)[0] == "Synced"
    wait_app(DIFF)
    argocd("app", "sync", DIFF)
    wait_app(DIFF)
    assert get_json("get", "deploy", "web", ns=ns)["spec"]["template"]["spec"]["containers"][0]["image"] \
        == "nginx:1.28-alpine"
    assert app_get(DIFF)["status"]["sync"]["comparedTo"]["ignoreDifferences"][1]["jqPathExpressions"]


def test_system_level_ignore_differences(ns, argocd_cm):
    kubectl("patch", "app", DIFF, "--type=merge", "-p",
            json.dumps({"spec": {"ignoreDifferences": None, "syncPolicy": None}}), ns=ARGOCD_NS)
    kubectl("set", "image", "deploy/web", "web=nginx:1.27-alpine", ns=ns)
    kubectl("scale", "deploy/web", "--replicas=1", ns=ns)
    refresh(DIFF)
    assert app_status(DIFF)[0] == "OutOfSync"
    kubectl("patch", "cm", "argocd-cm", "--type=merge", "-p", json.dumps({"data": {
        "resource.customizations.ignoreDifferences.apps_Deployment": "jsonPointers:\n  - /spec/replicas\n"}}),
            ns=ARGOCD_NS)
    def synced():
        refresh(DIFF)
        return app_status(DIFF)[0] == "Synced"
    wait_for(synced, timeout=90, what="시스템 수준 ignoreDifferences 반영")   # 모든 앱의 Deployment 에 적용된다
