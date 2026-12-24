"""notes/12-notifications-webhook.md 의 증거. 나가는 알림(notifications-cm 의 서비스/템플릿/트리거/구독) 과
들어오는 Git webhook(/api/webhook, ApplicationSet :7000) 을 클러스터 안의 sink 로 관찰한다."""
import json
import secrets
import subprocess
import time

import pytest
import yaml

from conftest import (ARGOCD_CONFIG, ARGOCD_NS, GITEA_USER, MANIFESTS, app_get, app_status, argocd, get_json, kubectl, refresh,
                      wait_app, wait_for)

NS = "learn-argocd-12"
SRC = MANIFESTS / "12-notifications-webhook"
SERVER = "https://kubernetes.default.svc"
APP = "learn-12-app"
HOOK_SECRET = secrets.token_hex(8)
SUB = "notifications.argoproj.io/subscribe.on-sync-succeeded.sink"


def sink(method="GET"):
    out = kubectl("exec", "deploy/sink", "--", "python", "-c",
                  f"import urllib.request,sys; r=urllib.request.Request('http://localhost:8080/requests', method='{method}'); "
                  "sys.stdout.write(urllib.request.urlopen(r).read().decode())", ns=NS)
    return json.loads(out) if method == "GET" else None


def notifications(app=None, trigger=None, raw=False):
    """sink 가 받은 알림. 전달은 재시도 때문에 중복될 수 있으므로(at-least-once) 기본은 본문 기준으로 중복을 제거한다."""
    out, seen = [], set()
    for r in sink():
        if not r["path"].startswith("/notify/"):
            continue
        body = json.loads(r["body"])
        if (app is None or body["app"] == app) and (trigger is None or body["trigger"] == trigger):
            key = json.dumps(body, sort_keys=True)
            if raw or key not in seen:
                seen.add(key)
                out.append(r | {"json": body})
    return out


def patch_cm(data):
    kubectl("patch", "cm", "argocd-notifications-cm", "--type=merge", "-p", json.dumps({"data": data}), ns=ARGOCD_NS)


def gitea_hook(gitea, repo, url, secret):
    r = gitea.api("POST", f"/repos/{GITEA_USER}/{repo.name}/hooks", json={
        "type": "gogs", "active": True, "events": ["push"],
        "config": {"url": url, "content_type": "json", "secret": secret}})
    return r.json()["id"]


def server_logs(since="2m"):
    return kubectl("logs", "deploy/argocd-server", "--since", since, ns=ARGOCD_NS)


REV: dict[str, str] = {}


@pytest.fixture(scope="module", autouse=True)
def setup(repo, ns, apps):
    repo.add_dir(SRC / "app", "app")
    repo.add_dir(SRC / "envs", "envs")
    REV["v1"] = repo.commit_push("v1")
    kubectl("apply", "-f", str(SRC / "sink/sink.yaml"), ns=ns)
    kubectl("rollout", "status", "deploy/sink", "--timeout=180s", ns=ns)
    wait_for(lambda: kubectl("exec", "deploy/sink", "--", "python", "-c",                       # Service/DNS 까지 열렸는지 확인
                             f"import urllib.request; print(urllib.request.urlopen('http://sink.{ns}.svc:8080/requests').status)",
                             ns=ns, check=False) == "200", timeout=60, what="sink Service")
    cm = yaml.safe_load((SRC / "notifications-cm.yaml").read_text().replace("SINK_URL", f"http://sink.{ns}.svc:8080"))["data"]
    original = get_json("get", "cm", "argocd-notifications-cm", ns=ARGOCD_NS).get("data") or {}
    patch_cm(cm)
    argocd("app", "create", APP, "--repo", repo.internal_url, "--path", "app", "--dest-server", SERVER, "--dest-namespace", ns)
    apps.append(APP)
    yield
    kubectl("delete", "applicationset", "learn-12-envs", "--ignore-not-found", "--wait=true", ns=ARGOCD_NS)
    wait_for(lambda: not [a for a in get_json("get", "app", ns=ARGOCD_NS)["items"] if a["metadata"]["name"].startswith("learn-12-env-")],
             what="appset 앱 삭제")
    ops = [{"op": "remove", "path": "/data/" + k} for k in cm if k not in original]
    kubectl("patch", "cm", "argocd-notifications-cm", "--type=json", "-p", json.dumps(ops), ns=ARGOCD_NS)
    present = get_json("get", "secret", "argocd-secret", ns=ARGOCD_NS)["data"]
    for key in ("webhook.gogs.secret", "webhook.github.secret"):
        if key in present:
            kubectl("patch", "secret", "argocd-secret", "--type=json", "-p", f'[{{"op":"remove","path":"/data/{key}"}}]', ns=ARGOCD_NS)


def revisions(trigger, app=APP):
    return [n["json"]["revision"] for n in notifications(app, trigger)]


def test_subscription_annotation_sends_webhook(ns):
    subs = [f"notifications.argoproj.io/subscribe.{t}.sink=" for t in ("on-sync-succeeded", "on-sync-succeeded-naive", "on-sync-failed")]
    kubectl("annotate", "app", APP, *subs, "--overwrite", ns=ARGOCD_NS)        # webhook 서비스는 수신자 개념이 없어 값이 빈 문자열
    argocd("app", "sync", APP)
    wait_app(APP)
    wait_for(lambda: REV["v1"] in revisions("on-sync-succeeded"), timeout=180, what="sink 수신")   # 연결 실패 시 재시도(retryMax 3) 포함
    got, = [n for n in notifications(APP, "on-sync-succeeded") if n["json"]["revision"] == REV["v1"]]
    assert got["path"] == f"/notify/{APP}" and got["headers"]["X-Learn"] == "argocd"
    assert got["json"]["phase"] == "Succeeded" and got["json"]["app"] == APP
    assert got["json"]["health"] in ("Missing", "Healthy")                     # phase 가 Succeeded 가 된 직후라 health 는 아직 갱신 전일 수 있다
    # 보낸 기록은 앱 애노테이션에 남는다: "<oncePer 값>:<트리거>:[조건 번호].<조건 해시>:<서비스>:<수신자>" → 타임스탬프
    notified = json.loads(app_get(APP)["metadata"]["annotations"]["notified.notifications.argoproj.io"])
    assert any(k.startswith(REV["v1"] + ":on-sync-succeeded:[0].") and k.endswith(":sink:") for k in notified)


def test_once_per_revision(repo, ns):
    argocd("app", "sync", APP)                                                 # 같은 리비전 다시 sync
    wait_app(APP)
    time.sleep(10)
    assert revisions("on-sync-succeeded") == [REV["v1"]]                       # 알림 없음 (재시도 중복은 notifications() 가 걸러 준다)
    repo.write("app/configmap.yaml", (SRC / "app/configmap.yaml").read_text().replace('"1"', '"2"'))
    REV["v2"] = repo.commit_push("v2")
    refresh(APP)
    argocd("app", "sync", APP)
    wait_app(APP)
    wait_for(lambda: REV["v2"] in revisions("on-sync-succeeded"), timeout=90, what="새 리비전 알림")


def test_once_per_sync_revision_fires_on_push_before_deploy(repo, ns):
    repo.write("app/configmap.yaml", (SRC / "broken/configmap.yaml").read_text())
    REV["broken"] = repo.commit_push("broken")
    refresh(APP)                                                               # 비교만 했고 sync 는 아직
    wait_for(lambda: REV["broken"] in revisions("on-sync-succeeded-naive"), timeout=90, what="naive 트리거 발사")
    n, = [x for x in notifications(APP, "on-sync-succeeded-naive") if x["json"]["revision"] == REV["broken"]]
    assert n["json"]["phase"] == "Succeeded"                                   # 지난 sync 의 phase 로 "배포 성공" 알림이 나간다
    assert REV["broken"] not in revisions("on-sync-succeeded")                 # syncResult.revision 기준은 조용하다


def test_sync_failed_trigger(repo, ns):
    r = subprocess.run(["argocd", "--config", str(ARGOCD_CONFIG), "--port-forward", "--port-forward-namespace", ARGOCD_NS,
                        "app", "sync", APP], capture_output=True, text=True)
    try:
        assert r.returncode != 0 and "Operation has completed with phase: Failed" in r.stderr
        got = wait_for(lambda: notifications(APP, "on-sync-failed"), timeout=90, what="실패 알림")
        assert got[0]["json"]["phase"] == "Failed" and "Bad_Name" in got[0]["json"]["message"]
    finally:                                                                   # 실패해도 저장소는 되돌려 둔다 (뒤 테스트가 같은 앱을 쓴다)
        repo.write("app/configmap.yaml", (SRC / "app/configmap.yaml").read_text().replace('"1"', '"3"'))
        REV["v3"] = repo.commit_push("fixed")
        refresh(APP)
        argocd("app", "sync", APP)
        wait_app(APP)
    wait_for(lambda: REV["v3"] in revisions("on-sync-succeeded"), timeout=90, what="복구 알림")
    assert revisions("on-sync-succeeded") == [REV["v1"], REV["v2"], REV["v3"]]


def test_default_subscription_by_label_selector(repo, ns, apps):
    for name, labels in (("learn-12-team", ["-l", "team=learn"]), ("learn-12-other", [])):
        argocd("app", "create", name, "--repo", repo.internal_url, "--path", "envs/a", "--dest-server", SERVER,
               "--dest-namespace", ns, *labels)
        apps.append(name)
        argocd("app", "sync", name)
        wait_app(name)
    got = wait_for(lambda: notifications("learn-12-team", "on-sync-succeeded"), timeout=90, what="라벨 구독 알림")
    assert len(got) == 1 and SUB not in app_get("learn-12-team")["metadata"].get("annotations", {})
    time.sleep(10)
    assert notifications("learn-12-other") == []                              # 셀렉터 밖은 안 간다


def test_cli_template_notify_and_trigger_run(ns):
    before = len(notifications(APP, "on-sync-succeeded", raw=True))
    # CLI 가 직접 렌더링해서 보낸다 → sink 에 닿을 수 있는 곳(argocd-server 파드) 에서 실행한다. 트리거/구독과 무관하게 즉시 발송
    kubectl("exec", "deploy/argocd-server", "--", "argocd", "admin", "notifications", "template", "notify",
            "app-sync-succeeded", APP, "--recipient", "sink:", "-n", ARGOCD_NS, ns=ARGOCD_NS)
    wait_for(lambda: len(notifications(APP, "on-sync-succeeded", raw=True)) == before + 1, timeout=60, what="CLI 발송")
    out = argocd("admin", "notifications", "trigger", "run", "on-sync-succeeded", APP, "-n", ARGOCD_NS)
    assert "true" in out.lower()                                               # 조건 평가 결과


def test_gitea_push_webhook_headers(gitea, repo, ns):
    sink("DELETE")
    gitea_hook(gitea, repo, f"http://sink.{ns}.svc.cluster.local:8080/gitea", HOOK_SECRET)
    repo.commit_push("ping via webhook")                                      # 빈 커밋도 push 이벤트
    got = wait_for(lambda: [r for r in sink() if r["path"] == "/gitea"], timeout=30, interval=1, what="Gitea push 수신")
    h = got[0]["headers"]
    # Gitea 는 Gitea/Gogs/GitHub 헤더를 모두 붙인다: Argo CD 서버는 Gogs 파서로, ApplicationSet 컨트롤러는 GitHub 파서로 받는다
    assert h["X-Gitea-Event"] == h["X-Gogs-Event"] == h["X-GitHub-Event"] == "push"
    assert {"X-Gitea-Signature", "X-Gogs-Signature", "X-Hub-Signature-256"} <= set(h)
    body = json.loads(got[0]["body"])
    assert body["ref"] == "refs/heads/main" and body["after"] == repo.head()
    assert body["repository"]["html_url"] == repo.internal_url.removesuffix(".git")


def test_git_webhook_refreshes_without_polling(gitea, repo, ns):
    kubectl("patch", "secret", "argocd-secret", "--type=merge", "-p",
            json.dumps({"stringData": {"webhook.gogs.secret": HOOK_SECRET}}), ns=ARGOCD_NS)
    hook_id = gitea_hook(gitea, repo, "https://argocd-server.argocd.svc/api/webhook", HOOK_SECRET)
    time.sleep(5)                                                              # 서버가 secret 변경을 읽어 파서를 다시 만든다
    refresh(APP)                                                               # 3분 폴링 타이머를 지금부터로
    assert app_status(APP)[0] == "Synced"
    repo.write("app/configmap.yaml", (SRC / "app/configmap.yaml").read_text().replace('"1"', '"4"'))
    t0 = time.monotonic()
    repo.commit_push("v4 via webhook")
    wait_for(lambda: app_status(APP)[0] == "OutOfSync", timeout=45, interval=1, what="webhook 으로 OutOfSync")
    assert time.monotonic() - t0 < 45
    assert "Received push event" in server_logs()
    # 서명이 틀리면 거부된다 (Gitea 의 hook PATCH 는 secret 을 바꾸지 않으므로 새 hook 을 만든다)
    gitea.api("DELETE", f"/repos/{GITEA_USER}/{repo.name}/hooks/{hook_id}")
    gitea_hook(gitea, repo, "https://argocd-server.argocd.svc/api/webhook", "wrong")
    argocd("app", "sync", APP)
    wait_app(APP)
    refresh(APP)
    repo.write("app/configmap.yaml", (SRC / "app/configmap.yaml").read_text().replace('"1"', '"5"'))
    repo.commit_push("v5 bad signature")
    time.sleep(30)
    assert app_status(APP)[0] == "Synced"                                     # 아직 모른다 (폴링 때까지)
    assert "Gogs webhook HMAC verification failed" in server_logs("1m")
    refresh(APP)
    assert app_status(APP)[0] == "OutOfSync"


def test_applicationset_webhook_cannot_parse_gitea(gitea, repo, ns):
    kubectl("apply", "-f", "-", input=(SRC / "appset.yaml").read_text().replace("REPO_URL", repo.internal_url).replace("DEST_NS", ns))
    wait_for(lambda: kubectl("get", "app", "learn-12-env-a", "--ignore-not-found", ns=ARGOCD_NS), what="env-a 앱")
    # ApplicationSet 컨트롤러(:7000) 는 GitHub/GitLab/Azure DevOps 파서만 있다. Gitea 는 GitHub 헤더도 보내므로 github secret 으로 받게 해 본다
    kubectl("patch", "secret", "argocd-secret", "--type=merge", "-p",
            json.dumps({"stringData": {"webhook.github.secret": HOOK_SECRET}}), ns=ARGOCD_NS)
    gitea_hook(gitea, repo, "http://argocd-applicationset-controller.argocd.svc:7000/api/webhook", HOOK_SECRET)
    time.sleep(5)
    repo.write("envs/b/configmap.yaml", "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: env-b\ndata: {env: b}\n")
    repo.commit_push("add env b")
    # 서명은 통과하지만 payload 가 GitHub 형식과 달라(repository.created_at 이 문자열) 파싱에 실패한다
    wait_for(lambda: "cannot unmarshal string into Go struct field PushPayload.repository.created_at"
             in kubectl("logs", "deploy/argocd-applicationset-controller", "--since=2m", ns=ARGOCD_NS), timeout=45, interval=2,
             what="appset webhook 파싱 실패 로그")
    time.sleep(10)
    assert kubectl("get", "app", "learn-12-env-b", "--ignore-not-found", ns=ARGOCD_NS) == ""   # 그래서 즉시 생성되지 않는다
    # 대안: 7장의 refresh 애노테이션 (또는 requeueAfterSeconds 주기 대기)
    kubectl("annotate", "applicationset", "learn-12-envs", "argocd.argoproj.io/application-set-refresh=true", "--overwrite", ns=ARGOCD_NS)
    wait_for(lambda: kubectl("get", "app", "learn-12-env-b", "--ignore-not-found", ns=ARGOCD_NS), timeout=45, interval=1, what="env-b 앱")
