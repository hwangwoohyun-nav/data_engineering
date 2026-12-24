"""notes/14-end-to-end.md 의 증거. Kustomize base/overlay + ApplicationSet(git 파일 생성기) 로 dev/prod 를 만들고,
Git webhook 으로 이미지 태그 변경이 자동 배포되는 전체 흐름. 잘못된 태그 → Degraded 로 sync 실패 → git revert 로 복구."""
import json
import secrets
import time

import pytest

from conftest import ARGOCD_NS, MANIFESTS, app_get, app_status, argocd, get_json, kubectl, strip_hook_finalizers, wait_for
from test_12_notifications_webhook import gitea_hook

NS = "learn-argocd-14"
SRC = MANIFESTS / "14-end-to-end"
HOOK_SECRET = secrets.token_hex(8)


def app(env):
    return f"learn-14-web-{env}"


def deploy(ns):
    d = get_json("get", "deploy", "web", ns=ns)
    return d["spec"]["template"]["spec"]["containers"][0]["image"], d["status"].get("readyReplicas", 0), d["spec"]["replicas"]


def history(env):
    return [h["revision"] for h in app_get(app(env))["status"].get("history", [])]


def operation(env):
    return app_get(app(env))["status"].get("operationState", {})


def smoke_job(ns):
    j = get_json("get", "job", "smoke-test", ns=ns)
    return j["metadata"]["creationTimestamp"], j["status"].get("succeeded", 0)


def set_tag(repo, env, tag):
    path = f"apps/web/overlays/{env}/kustomization.yaml"
    text = (repo.local / path).read_text()
    repo.write(path, text.replace(text[text.index("newTag:"):].split("\n")[0], f"newTag: {tag}"))


def wait_synced(env, rev=None, timeout=240):
    """Synced/Healthy 만으로는 부족하다: PostSync 훅은 리소스가 Healthy 가 된 뒤에 돌므로 operation 이 끝날 때까지 기다린다."""
    def done():
        op = operation(env)
        return op.get("phase") == "Succeeded" and (rev is None or op["syncResult"]["revision"] == rev) and app_status(app(env)) == ("Synced", "Healthy")
    wait_for(done, timeout=timeout, what=f"{env} sync 완료")


def wait_gone(env, ns):
    """앱 삭제를 기다린다. 05장: finalizer 가 붙은 훅 Job 이 남으면 영원히 안 끝나므로 30초 뒤엔 떼 준다."""
    name = app(env)
    t0 = time.monotonic()
    while time.monotonic() - t0 < 30:
        if kubectl("get", "app", name, "--ignore-not-found", ns=ARGOCD_NS) == "":
            return False
        time.sleep(2)
    strip_hook_finalizers(ns)
    wait_for(lambda: kubectl("get", "app", name, "--ignore-not-found", ns=ARGOCD_NS) == "", timeout=60, what=f"{name} 삭제")
    return True


def controller_logs(env, since="10m"):
    return [l for l in kubectl("logs", "sts/argocd-application-controller", "--since", since, ns=ARGOCD_NS).splitlines() if app(env) in l]


def appset_refresh():
    kubectl("annotate", "applicationset", "learn-14-web", "argocd.argoproj.io/application-set-refresh=true", "--overwrite", ns=ARGOCD_NS)


@pytest.fixture(scope="module", autouse=True)
def setup(gitea, repo, ns):
    for f in (SRC / "repo").rglob("*"):
        if f.is_file():
            repo.write(str(f.relative_to(SRC / "repo")), f.read_text().replace("NS_PREFIX", ns))
    repo.commit_push("initial platform repo")
    kubectl("patch", "secret", "argocd-secret", "--type=merge", "-p", json.dumps({"stringData": {"webhook.gogs.secret": HOOK_SECRET}}),
            ns=ARGOCD_NS)
    gitea_hook(gitea, repo, "https://argocd-server.argocd.svc/api/webhook", HOOK_SECRET)
    for name in ("project.yaml", "appset.yaml"):
        kubectl("apply", "-f", "-", input=(SRC / name).read_text().replace("REPO_URL", repo.internal_url).replace("NS_PREFIX", ns))
    yield
    kubectl("delete", "applicationset", "learn-14-web", "--ignore-not-found", "--wait=true", ns=ARGOCD_NS)   # finalizer → 앱과 리소스 삭제
    for env in ("dev", "prod", "stage"):
        wait_gone(env, f"{ns}-{env}")
    kubectl("delete", "appproject", "learn-14", "--ignore-not-found", ns=ARGOCD_NS)
    for env in ("dev", "prod", "stage"):
        kubectl("delete", "ns", f"{ns}-{env}", "--ignore-not-found", "--wait=false")
    kubectl("patch", "secret", "argocd-secret", "--type=json", "-p", '[{"op":"remove","path":"/data/webhook.gogs.secret"}]', ns=ARGOCD_NS)


def test_applicationset_bootstraps_dev_and_prod(ns):
    for env, replicas in (("dev", 1), ("prod", 2)):
        wait_for(lambda: kubectl("get", "app", app(env), "--ignore-not-found", ns=ARGOCD_NS), what=f"{env} 앱 생성")
        wait_synced(env)                                                             # CreateNamespace + 자동 sync + PostSync 훅
        assert deploy(f"{ns}-{env}") == ("nginx:1.27-alpine", replicas, replicas)
        assert smoke_job(f"{ns}-{env}")[1] == 1                                      # 훅 Job 이 성공했고 BeforeHookCreation 이라 남아 있다
        a = app_get(app(env))
        assert a["spec"]["project"] == "learn-14" and a["spec"]["source"]["path"] == f"apps/web/overlays/{env}"
        assert a["spec"]["syncPolicy"] == {"automated": {"prune": True, "selfHeal": True}, "syncOptions": ["CreateNamespace=true"]}
        assert len(history(env)) == 1 and a["status"]["operationState"]["operation"]["initiatedBy"] == {"automated": True}
    assert kubectl("get", "ns", f"{ns}-dev", "-o", "jsonpath={.metadata.labels}") == '{"kubernetes.io/metadata.name":"' + ns + '-dev"}'
    assert "Namespace" not in {r["kind"] for r in app_get(app("dev"))["status"]["resources"]}   # 만들어 주지만 관리하진 않는다


def test_dev_image_bump_is_deployed_by_webhook(repo, ns):
    job_before = smoke_job(f"{ns}-dev")[0]
    set_tag(repo, "dev", "1.28-alpine")
    rev = repo.commit_push("web: dev → nginx 1.28")
    t0 = time.monotonic()
    wait_for(lambda: history("dev")[-1:] == [rev], timeout=90, interval=2, what="webhook → 자동 sync")   # 3분 폴링보다 훨씬 빨리
    assert time.monotonic() - t0 < 90
    wait_synced("dev", rev)
    assert deploy(f"{ns}-dev") == ("nginx:1.28-alpine", 1, 1)
    assert deploy(f"{ns}-prod")[0] == "nginx:1.27-alpine" and history("prod")[-1] != rev    # prod 는 overlay 가 안 바뀌어 그대로
    created, _ = wait_for(lambda: (lambda j: j[1] == 1 and j)(smoke_job(f"{ns}-dev")), timeout=60, what="훅 Job 성공")
    assert created != job_before                                                     # BeforeHookCreation: 새 Job 이 다시 돌았다


def test_promote_to_prod(repo, ns):
    set_tag(repo, "prod", "1.28-alpine")
    rev = repo.commit_push("web: promote nginx 1.28 to prod")
    wait_for(lambda: history("prod")[-1:] == [rev], timeout=90, what="prod 자동 sync")
    wait_synced("prod", rev)
    assert deploy(f"{ns}-prod") == ("nginx:1.28-alpine", 2, 2)
    assert len(history("prod")) == 2 and len(history("dev")) == 2


def test_bad_tag_fails_sync_and_git_revert_recovers(repo, ns):
    good = history("dev")[-1]
    job_before = smoke_job(f"{ns}-dev")
    set_tag(repo, "dev", "does-not-exist")
    bad = repo.commit_push("web: dev → broken tag")
    t0 = time.monotonic()
    # progressDeadline 30초 뒤 Deployment 가 Degraded → 작업 실패. 3.x 의 자동 sync 는 retry 기본값이 있어 곧바로 재시도에 들어간다
    op = wait_for(lambda: (lambda o: o.get("retryCount", 0) >= 1 and o)(operation("dev")), timeout=180, what="실패 후 재시도")
    failed_after = time.monotonic() - t0
    assert op["syncResult"]["revision"] == bad and op["phase"] in ("Failed", "Running")
    assert op["message"].startswith("one or more synchronization tasks completed unsuccessfully. Retrying attempt #"), op["message"]
    assert op["retryCount"] >= 1
    assert app_status(app("dev")) == ("Synced", "Degraded")                         # 적용은 됐으니 Synced, Deployment 가 Degraded
    assert deploy(f"{ns}-dev") == ("nginx:does-not-exist", 1, 1)                     # 롤링 업데이트라 옛 파드가 계속 서비스한다
    assert smoke_job(f"{ns}-dev") == job_before                                      # PostSync 는 Healthy 를 기다리므로 안 돌았다
    assert history("dev")[-1] == good                                                # 실패한 sync 는 history 에 안 남는다
    assert op["operation"]["retry"] == {"limit": 5}                                 # 자동 sync 의 기본 재시도 (지수 백오프)
    repo.git("revert", "--no-edit", "HEAD")
    fixed = repo.push()
    time.sleep(60)
    # 함정: 재시도가 남아 있는 동안은 "다른 작업 진행 중" 이라 고친 리비전도 sync 되지 않는다 (기본 5회면 5분 넘게)
    assert history("dev")[-1] == good and operation("dev")["syncResult"]["revision"] == bad
    assert any("Skipping auto-sync: another operation is in progress" in l for l in controller_logs("dev", since="70s"))
    argocd("app", "terminate-op", app("dev"))                                        # 재시도를 끊으면 바로 고친 리비전으로 간다
    wait_for(lambda: history("dev")[-1:] == [fixed], timeout=90, what="revert 자동 sync")
    wait_synced("dev", fixed)
    assert deploy(f"{ns}-dev") == ("nginx:1.28-alpine", 1, 1)
    assert bad not in history("dev")


def test_new_env_is_one_file_and_removal_cleans_up(repo, ns):
    repo.write("envs/stage/config.yaml", f"env: stage\nnamespace: {ns}-stage\n")
    repo.write("apps/web/overlays/stage/kustomization.yaml", (repo.local / "apps/web/overlays/dev/kustomization.yaml").read_text().replace("env: dev", "env: stage"))
    repo.commit_push("add stage env")
    appset_refresh()                                                                 # 12장: Gitea → appset webhook 은 안 되므로 애노테이션
    wait_for(lambda: kubectl("get", "app", app("stage"), "--ignore-not-found", ns=ARGOCD_NS), what="stage 앱")
    wait_synced("stage")
    assert deploy(f"{ns}-stage")[0] == "nginx:1.28-alpine"
    repo.remove("envs/stage/config.yaml")
    repo.commit_push("remove stage env")
    appset_refresh()
    wait_gone("stage", f"{ns}-stage")                                                 # 파일이 사라지면 앱도 사라진다 (finalizer → 리소스까지)
    assert kubectl("get", "deploy,svc", "--ignore-not-found", ns=f"{ns}-stage") == ""
    assert kubectl("get", "ns", f"{ns}-stage", "-o", "jsonpath={.status.phase}") == "Active"   # 네임스페이스는 남는다
