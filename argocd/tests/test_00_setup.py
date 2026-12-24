"""notes/00-setup.md 의 증거. install.sh 가 설치한 Argo CD 구성 요소와 학습용 Gitea 가 제대로 떠 있는지."""
import json
import subprocess

from conftest import ARGOCD_NS, GITEA_USER, argocd, argocd_json, get_json, kubectl

NS = "learn-argocd-00"
VERSION = "v3.6.7"


def test_components_deployments_and_statefulset():
    deploys = {d["metadata"]["name"] for d in get_json("get", "deploy", ns=ARGOCD_NS)["items"]}
    stss = {s["metadata"]["name"] for s in get_json("get", "sts", ns=ARGOCD_NS)["items"]}
    assert deploys == {"argocd-server", "argocd-repo-server", "argocd-redis", "argocd-dex-server",
                       "argocd-applicationset-controller", "argocd-notifications-controller"}
    assert stss == {"argocd-application-controller"}        # 컨트롤러만 StatefulSet (샤딩 때 고정 순번이 필요)
    for d in get_json("get", "deploy", ns=ARGOCD_NS)["items"]:
        assert d["status"].get("readyReplicas") == d["spec"]["replicas"] == 1, d["metadata"]["name"]
    sts = get_json("get", "sts", "argocd-application-controller", ns=ARGOCD_NS)
    assert sts["status"]["readyReplicas"] == 1


def test_crds_and_api_group():
    crds = {c["metadata"]["name"] for c in get_json("get", "crd")["items"] if c["spec"]["group"] == "argoproj.io"}
    assert {"applications.argoproj.io", "appprojects.argoproj.io", "applicationsets.argoproj.io"} <= crds
    app_crd = get_json("get", "crd", "applications.argoproj.io")
    assert app_crd["spec"]["names"]["shortNames"] == ["app", "apps"]
    assert [v["name"] for v in app_crd["spec"]["versions"]] == ["v1alpha1"]


def test_cli_and_server_version_match():
    v = argocd_json("version")
    assert v["client"]["Version"].startswith(VERSION)
    assert v["server"]["Version"].startswith(VERSION)
    # 서버(repo-server) 가 내장한 매니페스트 도구들: 로컬 helm/kustomize 가 아니라 이 버전을 쓴다
    assert v["server"]["KustomizeVersion"].startswith("v5.")
    assert v["server"]["HelmVersion"].startswith("v4.")


def test_logged_in_as_admin():
    info = argocd_json("account", "get-user-info")
    assert info == {"loggedIn": True, "username": "admin", "iss": "argocd"}
    # 초기 비밀번호는 Secret 에 평문(base64) 으로 들어 있다: 운영에서는 바꾸고 지운다
    assert kubectl("get", "secret", "argocd-initial-admin-secret", ns=ARGOCD_NS)


def test_default_project_allows_everything():
    proj = get_json("get", "appproject", "default", ns=ARGOCD_NS)["spec"]
    assert proj["sourceRepos"] == ["*"]
    assert proj["destinations"] == [{"server": "*", "namespace": "*"}]
    assert proj["clusterResourceWhitelist"] == [{"group": "*", "kind": "*"}]


def test_config_maps_mostly_empty():
    for cm in ["argocd-rbac-cm", "argocd-cmd-params-cm", "argocd-notifications-cm", "argocd-tls-certs-cm"]:
        obj = get_json("get", "cm", cm, ns=ARGOCD_NS)
        assert "data" not in obj, cm                       # 설정은 나중 장에서 data 에 넣는다
        assert obj["metadata"]["labels"]["app.kubernetes.io/part-of"] == "argocd"
    # argocd-cm 은 비어 있지 않다: 잡음 갱신(status, HPA/ReplicaSet 애노테이션) 을 무시하는 기본값과 제외 목록이 들어 있다
    data = get_json("get", "cm", "argocd-cm", ns=ARGOCD_NS)["data"]
    assert {"resource.customizations.ignoreResourceUpdates.all", "resource.exclusions"} <= set(data)
    assert all(k.startswith("resource.") for k in data)
    assert "/status" in data["resource.customizations.ignoreResourceUpdates.all"]
    secret = get_json("get", "secret", "argocd-secret", ns=ARGOCD_NS)["data"]
    assert {"admin.password", "admin.passwordMtime", "server.secretkey"} <= set(secret)   # 로그인 비밀번호 해시는 여기


def test_in_cluster_destination_registered():
    clusters = argocd_json("cluster", "list")
    assert [c["server"] for c in clusters] == ["https://kubernetes.default.svc"]
    assert clusters[0]["name"] == "in-cluster"
    assert clusters[0]["connectionState"]["status"] in ("Successful", "Unknown")   # 앱이 없으면 아직 Unknown 일 수 있다


def test_gitea_admin_and_repo_roundtrip(gitea, repo):
    me = gitea.api("GET", "/user").json()
    assert me["login"] == GITEA_USER and me["is_admin"] is True
    repo.write("hello.txt", "hi\n")
    sha = repo.commit_push("first")
    got = gitea.api("GET", f"/repos/{repo.path}/contents/hello.txt?ref=main").json()
    assert got["sha"] and got["type"] == "file"
    assert gitea.api("GET", f"/repos/{repo.path}/branches/main").json()["commit"]["id"] == sha
    # Argo CD 가 읽을 내부 주소: 익명 clone 이 가능한 공개 저장소
    assert gitea.api("GET", f"/repos/{repo.path}").json()["private"] is False
    assert repo.internal_url == f"http://gitea.gitea.svc.cluster.local:3000/learn/{repo.name}.git"


def test_repo_server_can_reach_gitea(repo):
    """repo-server 파드 안에서 클러스터 DNS 로 Gitea 에 git ls-remote 가 된다 (01장부터 이 경로로 읽는다)."""
    out = kubectl("exec", "deploy/argocd-repo-server", "--", "git", "ls-remote", repo.internal_url, "main",
                  ns=ARGOCD_NS)
    assert out.split()[0] == repo.head()
