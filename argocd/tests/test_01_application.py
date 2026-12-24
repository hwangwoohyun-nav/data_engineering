"""notes/01-application.md 의 증거. Application 하나를 만들어 소스(Git)/목적지(클러스터) 와 수동 sync 의 동작을 본다."""
import subprocess

import pytest
import yaml

from conftest import (ARGOCD_CONFIG, ARGOCD_NS, MANIFESTS, app_get, app_status, argocd, argocd_json, get_json,
                      kubectl, refresh, resources, wait_app, wait_for)

NS = "learn-argocd-01"
APP = "learn-01-guestbook"


@pytest.fixture(scope="module", autouse=True)
def pushed(repo):
    repo.add_dir(MANIFESTS / "01-application" / "guestbook")
    repo.commit_push("guestbook v1")
    return repo


def test_create_app_does_not_deploy_anything(repo, ns, apps):
    apps.append(APP)
    argocd("app", "create", APP, "--repo", repo.internal_url, "--path", "guestbook",
           "--dest-server", "https://kubernetes.default.svc", "--dest-namespace", ns)
    app = wait_for(lambda: app_status(APP)[0] and app_get(APP), what="첫 상태 계산")
    assert app_status(APP) == ("OutOfSync", "Missing")               # Git 에는 있고 클러스터엔 없다
    assert "syncPolicy" not in app["spec"]                            # 기본은 수동 sync
    assert app["spec"]["source"] == {"repoURL": repo.internal_url, "path": "guestbook"}   # targetRevision 생략 = HEAD
    assert app["spec"]["project"] == "default"
    assert "finalizers" not in app["metadata"]                        # CLI create 는 finalizer 를 안 붙인다
    assert kubectl("get", "deploy,svc", "-o", "name", ns=ns) == ""    # 아직 아무것도 안 만들었다
    # 비교는 했으므로 비교 대상 리비전과 리소스 목록은 이미 채워져 있다
    assert app["status"]["sync"]["revision"] == repo.head()
    assert {(r["kind"], r["status"]) for r in app["status"]["resources"]} == {
        ("Deployment", "OutOfSync"), ("Service", "OutOfSync")}
    # 리소스별 health 는 CR(status.resources) 에 저장되지 않는다 (resourceHealthSource=appTree). CLI 가 트리에서 채운다
    assert app["status"]["resourceHealthSource"] == "appTree"
    assert all("health" not in r for r in app["status"]["resources"])
    assert resources(APP) == {"Deployment/guestbook": ("OutOfSync", "Missing"), "Service/guestbook": ("OutOfSync", "Missing")}


def test_diff_exit_code_and_manual_sync(repo, ns):
    r = subprocess.run(["argocd", "--config", str(ARGOCD_CONFIG), "--port-forward",
                        "--port-forward-namespace", ARGOCD_NS, "app", "diff", APP], capture_output=True, text=True)
    assert r.returncode == 1 and "guestbook" in r.stdout            # 차이가 있으면 1 (CI 에서 쓰기 좋다)

    out = argocd("app", "sync", APP)
    assert "Operation:          Sync" in out and "Phase:              Succeeded" in out
    app = wait_app(APP)
    assert app["status"]["operationState"]["phase"] == "Succeeded"
    assert app["status"]["operationState"]["syncResult"]["revision"] == repo.head()
    dep = get_json("get", "deploy", "guestbook", ns=ns)
    assert dep["status"]["readyReplicas"] == 2
    assert kubectl("get", "svc", "guestbook", "-o", "name", ns=ns) == "service/guestbook"

    r = subprocess.run(["argocd", "--config", str(ARGOCD_CONFIG), "--port-forward",
                        "--port-forward-namespace", ARGOCD_NS, "app", "diff", APP], capture_output=True, text=True)
    assert r.returncode == 0 and r.stdout == ""                     # 같으면 0, 출력 없음
    assert resources(APP) == {"Deployment/guestbook": ("Synced", "Healthy"), "Service/guestbook": ("Synced", "Healthy")}


def test_resources_are_tracked_by_annotation(ns):
    dep = get_json("get", "deploy", "guestbook", ns=ns)
    ann = dep["metadata"]["annotations"]
    assert ann["argocd.argoproj.io/tracking-id"] == f"{APP}:apps/Deployment:{ns}/guestbook"
    assert "app.kubernetes.io/instance" not in dep["metadata"].get("labels", {})   # 3.x 기본은 label 이 아니라 annotation
    # last-applied 애노테이션: Argo CD 도 kubectl 처럼 3-way merge 를 위해 남긴다
    assert "kubectl.kubernetes.io/last-applied-configuration" in ann
    # ReplicaSet 은 Deployment 컨트롤러가 애노테이션을 복사하므로 tracking-id 를 "물려받는다". 하지만 값이 Deployment 를
    # 가리키므로 Argo CD 는 ReplicaSet 자신을 관리 대상으로 보지 않는다 (annotation 방식이 label 방식보다 나은 점).
    rs = get_json("get", "rs", "-l", "app=guestbook", ns=ns)["items"][0]
    assert rs["metadata"]["annotations"]["argocd.argoproj.io/tracking-id"] == f"{APP}:apps/Deployment:{ns}/guestbook"
    pod = get_json("get", "pods", "-l", "app=guestbook", ns=ns)["items"][0]
    assert "annotations" not in pod["metadata"]                      # Pod 템플릿엔 복사되지 않는다
    assert set(resources(APP)) == {"Deployment/guestbook", "Service/guestbook"}   # 관리 대상은 Git 에 있는 둘뿐
    tree = argocd("app", "resources", APP, "--output", "tree")
    assert "ReplicaSet" in tree and "Pod" in tree                    # 트리(소유권 추적) 에는 하위 리소스가 보인다


def test_live_drift_is_out_of_sync_until_synced(ns):
    kubectl("scale", "deploy/guestbook", "--replicas=3", ns=ns)
    refresh(APP)
    assert app_status(APP)[0] == "OutOfSync"
    diff = argocd("app", "diff", APP, check=False)
    assert "replicas" in diff and "3" in diff                       # live(3) vs desired(2)
    res = {r["kind"]: r["status"] for r in app_get(APP)["status"]["resources"]}
    assert res == {"Deployment": "OutOfSync", "Service": "Synced"}  # 리소스 단위로 판정
    argocd("app", "sync", APP)
    wait_app(APP)
    assert get_json("get", "deploy", "guestbook", ns=ns)["spec"]["replicas"] == 2   # Git 이 이긴다


def test_deleted_resource_is_missing_and_recreated(ns):
    kubectl("delete", "svc", "guestbook", ns=ns)
    refresh(APP)
    assert resources(APP)["Service/guestbook"] == ("OutOfSync", "Missing")
    # 없어진 리소스는 앱 health 에 반영되지 않는다 (OutOfSync 가 이미 알려 주므로). 앱 전체가 Missing 이 되는 것은
    # 라이브 리소스가 하나도 없을 때뿐 (첫 테스트).
    assert app_status(APP) == ("OutOfSync", "Healthy")
    before = len(app_get(APP)["status"]["history"])
    argocd("app", "sync", APP, "--resource", ":Service:guestbook")  # 리소스 하나만 골라 sync 할 수도 있다
    wait_app(APP)
    assert kubectl("get", "svc", "guestbook", "-o", "name", ns=ns) == "service/guestbook"
    assert len(app_get(APP)["status"]["history"]) == before         # 부분 sync 는 history 에 남지 않는다


def test_git_change_then_sync(repo, ns):
    repo.write("guestbook/deployment.yaml",
               (repo.local / "guestbook/deployment.yaml").read_text().replace("nginx:1.27-alpine", "nginx:1.28-alpine"))
    sha = repo.commit_push("bump nginx to 1.28")
    # 컨트롤러는 기본 3분마다 Git 을 다시 본다. 기다리지 않고 refresh 한다.
    refresh(APP)
    app = app_get(APP)
    assert app_status(APP)[0] == "OutOfSync" and app["status"]["sync"]["revision"] == sha
    assert app["status"]["operationState"]["syncResult"]["revision"] != sha   # 마지막 sync 는 아직 옛 커밋
    argocd("app", "sync", APP)
    app = wait_app(APP)
    assert get_json("get", "deploy", "guestbook", ns=ns)["spec"]["template"]["spec"]["containers"][0]["image"] \
        == "nginx:1.28-alpine"
    assert app["status"]["operationState"]["syncResult"]["revision"] == sha


def test_history_grows_per_sync(repo):
    hist = app_get(APP)["status"]["history"]
    assert len(hist) == 3                                            # 전체 sync 3번 (부분 sync 제외). 같은 커밋 재sync 도 기록된다
    assert [h["id"] for h in hist] == [0, 1, 2]
    assert hist[0]["revision"] == hist[1]["revision"] != repo.head() == hist[2]["revision"]
    assert all("deployedAt" in h and h["source"]["path"] == "guestbook" and h["initiatedBy"] == {"username": "admin"}
               for h in hist)
    cli = argocd("app", "history", APP).splitlines()
    assert cli[0].startswith("SOURCE ") and cli[1].startswith("ID ") and len(cli) == 5   # SOURCE 줄 + 헤더 + 3


def test_declarative_application_yaml(repo, ns, apps):
    name = "learn-01-declarative"
    apps.append(name)
    text = (MANIFESTS / "01-application" / "application.yaml").read_text() \
        .replace("REPO_URL", repo.internal_url).replace("DEST_NS", ns)
    kubectl("apply", "-f", "-", input=text)
    app = wait_for(lambda: app_status(name)[0] and app_get(name), what="선언적 앱 상태")
    # 리소스는 이미 (다른 앱이 만들어) 살아 있으므로 Healthy, 하지만 tracking-id 가 다른 앱이라 OutOfSync.
    assert app_status(name) == ("OutOfSync", "Healthy")
    # 같은 리소스를 두 앱이 가리킨다: 다른 앱이 이미 추적 중이라는 경고가 조건으로 붙는다
    assert yaml.safe_load(text)["spec"]["source"]["targetRevision"] == "HEAD"
    conds = {c["type"] for c in app["status"].get("conditions", [])}
    assert "SharedResourceWarning" in conds
    assert argocd_json("app", "get", name)["spec"] == app["spec"]   # CLI 와 kubectl 이 같은 객체를 본다
