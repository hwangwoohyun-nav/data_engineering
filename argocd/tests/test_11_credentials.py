"""notes/11-credentials.md 의 증거. 저장소 자격 증명(Secret/CLI/템플릿/프로젝트 스코프) 과 클러스터 등록."""
import base64
import json
import os
import uuid

import pytest

import conftest
from conftest import (ARGOCD_NS, GITEA_INTERNAL, MANIFESTS, app_get, app_status, argocd, delete_app, get_json,
                      kubectl, wait_app, wait_for)

NS = "learn-argocd-11"
SRC = MANIFESTS / "11-credentials"
SERVER = "https://kubernetes.default.svc"
GIT_USER = getattr(conftest, "GITEA_USER", "learn")
GIT_PW = getattr(conftest, "GITEA_PASSWORD", os.environ.get("LEARN_GITEA_PASSWORD", "learn-gitea-pw0"))
APP_A, APP_B, APP_EXT = "learn-11-a", "learn-11-b", "learn-11-ext"


def render(file, **kw):
    text = (SRC / file).read_text()
    for k, v in kw.items():
        text = text.replace(k, v)
    return text


def hard_refresh(name):
    """repo-server 캐시까지 무시하고 다시 비교. 자격 증명을 바꾼 뒤엔 보통 refresh 로는 부족하다."""
    kubectl("annotate", "app", name, "argocd.argoproj.io/refresh=hard", "--overwrite", ns=ARGOCD_NS)
    wait_for(lambda: "argocd.argoproj.io/refresh" not in app_get(name)["metadata"].get("annotations", {}), what="refresh 완료")


def conditions(name):
    return {c["type"]: c["message"] for c in app_get(name).get("status", {}).get("conditions", [])}


def wait_auth_error(name):
    def check():
        hard_refresh(name)
        return "authentication required" in conditions(name).get("ComparisonError", "")
    wait_for(check, timeout=90, what=f"{name} 인증 오류")
    assert app_status(name)[0] == "Unknown"


def wait_ok(name):
    def check():
        hard_refresh(name)
        return "ComparisonError" not in conditions(name) and app_status(name)[0] in ("Synced", "OutOfSync")
    wait_for(check, timeout=90, what=f"{name} 비교 성공")


def create_app(name, repo_url, project="default", dest_server=SERVER, dest_name=None, ns=None):
    doc = {"apiVersion": "argoproj.io/v1alpha1", "kind": "Application",
           "metadata": {"name": name, "namespace": ARGOCD_NS},
           "spec": {"project": project, "source": {"repoURL": repo_url, "targetRevision": "HEAD", "path": "app"},
                    "destination": ({"name": dest_name} if dest_name else {"server": dest_server}) | {"namespace": ns}}}
    kubectl("apply", "-f", "-", input=json.dumps(doc))


@pytest.fixture(scope="module")
def private_repos(gitea, tmp_path_factory, ns, apps):
    repos = {}
    for key in ("a", "b"):
        name = f"learn-11-priv-{key}-{uuid.uuid4().hex[:6]}"
        r = gitea.create_repo(name, private=True).clone(tmp_path_factory.mktemp(name))
        r.add_dir(SRC / "app", "app")
        r.commit_push("v1")
        repos[key] = r
    yield repos
    for a in list(apps):
        delete_app(a)
        apps.remove(a)
    for n in ("learn-11-repo", "learn-11-creds", "learn-11-cluster"):
        kubectl("delete", "secret", n, "--ignore-not-found", ns=ARGOCD_NS)
    for s in get_json("get", "secret", "-l", "argocd.argoproj.io/secret-type=repository", ns=ARGOCD_NS)["items"]:
        if "learn-11" in base64.b64decode(s["data"].get("url", "")).decode():
            kubectl("delete", "secret", s["metadata"]["name"], ns=ARGOCD_NS)
    kubectl("delete", "appproject", "learn-11", "learn-11-strict", "--ignore-not-found", ns=ARGOCD_NS)
    for r in repos.values():
        gitea.delete_repo(r.name)


def test_private_repo_without_credentials(private_repos, ns, apps):
    url = private_repos["a"].internal_url
    r = argocd("app", "create", APP_A, "--repo", url, "--path", "app", "--dest-server", SERVER, "--dest-namespace", ns,
               check=False)
    assert r == ""                                                       # CLI 는 저장소 접근을 먼저 검증해 거부한다
    create_app(APP_A, url, ns=ns)                                        # kubectl 로는 만들어지지만
    apps.append(APP_A)
    wait_auth_error(APP_A)                                               # ComparisonError: authentication required


def test_repo_add_cli(private_repos, ns):
    url = private_repos["a"].internal_url
    with pytest.raises(RuntimeError, match="authentication required"):   # 추가 시점에 연결을 검증한다
        argocd("repo", "add", url, "--username", GIT_USER, "--password", "wrong")
    out = argocd("repo", "add", url, "--username", GIT_USER, "--password", GIT_PW)
    assert out == f"Repository '{url}' added"
    secrets = get_json("get", "secret", "-l", "argocd.argoproj.io/secret-type=repository", ns=ARGOCD_NS)["items"]
    mine = [s for s in secrets if base64.b64decode(s["data"]["url"]).decode() == url]
    assert len(mine) == 1 and mine[0]["metadata"]["name"].startswith("repo-")         # Secret 이름은 URL 해시
    assert set(mine[0]["data"]) >= {"url", "username", "password", "type"}
    row = [l for l in argocd("repo", "list").splitlines() if url in l][0].split()
    assert row[0] == "git" and row[-3:] == ["Successful", "", ""] or "Successful" in row
    wait_ok(APP_A)
    argocd("app", "sync", APP_A)
    wait_app(APP_A)
    with pytest.raises(RuntimeError, match="existing repository spec is different"):   # 같은 URL 다른 스펙은 --upsert 필요
        argocd("repo", "add", url, "--username", GIT_USER, "--password", GIT_PW, "--insecure-skip-server-verification")
    argocd("repo", "add", url, "--username", GIT_USER, "--password", GIT_PW, "--insecure-skip-server-verification", "--upsert")
    argocd("repo", "rm", url)
    assert url not in argocd("repo", "list")
    wait_auth_error(APP_A)                                               # 자격 증명을 빼면 다시 못 읽는다


def test_declarative_repo_secret(private_repos, ns):
    url = private_repos["a"].internal_url
    kubectl("apply", "-f", "-", input=render("repo-secret.yaml", REPO_URL=url, GIT_USER=GIT_USER, GIT_PASSWORD=GIT_PW))
    wait_for(lambda: url in argocd("repo", "list"), what="repo list")
    assert argocd("repo", "get", url, "-o", "json") and json.loads(argocd("repo", "get", url, "-o", "json"))["connectionState"]["status"] == "Successful"
    wait_ok(APP_A)
    kubectl("delete", "secret", "learn-11-repo", ns=ARGOCD_NS)


def test_repo_creds_template_covers_prefix(private_repos, ns, apps):
    prefix = f"{GITEA_INTERNAL}/{GIT_USER}/learn-11-priv"
    kubectl("apply", "-f", "-", input=render("repo-creds.yaml", URL_PREFIX=prefix, GIT_USER=GIT_USER, GIT_PASSWORD=GIT_PW))
    assert prefix in argocd("repocreds", "list")
    create_app(APP_B, private_repos["b"].internal_url, ns=ns)
    apps.append(APP_B)
    wait_ok(APP_A)
    wait_ok(APP_B)                                                       # 둘 다 템플릿 하나로 읽힌다
    assert private_repos["b"].internal_url not in argocd("repo", "list")   # 템플릿은 저장소 목록에 안 나온다
    kubectl("delete", "secret", "learn-11-creds", ns=ARGOCD_NS)
    wait_auth_error(APP_B)


def test_project_scoped_repo(private_repos, ns, apps):
    url = private_repos["b"].internal_url
    kubectl("apply", "-f", "-", input=render("project.yaml", DEST_NS=ns))
    argocd("repo", "add", url, "--username", GIT_USER, "--password", GIT_PW, "--project", "learn-11")
    row = [l for l in argocd("repo", "list").splitlines() if url in l][0]
    assert row.split()[-1] == "learn-11"                                 # PROJECT 열
    wait_auth_error(APP_B)                                               # default 프로젝트의 앱은 이 자격 증명을 못 쓴다
    kubectl("patch", "app", APP_B, "--type=merge", "-p", json.dumps({"spec": {"project": "learn-11"}}), ns=ARGOCD_NS)
    wait_ok(APP_B)
    argocd("repo", "rm", url, "--project", "learn-11")


def test_declarative_cluster_with_service_account(private_repos, ns, apps):
    kubectl("apply", "-f", "-", input=render("cluster-rbac.yaml", DEST_NS=ns))
    token = kubectl("create", "token", "argocd-ext", "--duration=2h", ns=ns)
    ca = kubectl("get", "cm", "kube-root-ca.crt", "-o", "jsonpath={.data.ca\\.crt}", ns=ARGOCD_NS)
    config = json.dumps({"bearerToken": token,
                         "tlsClientConfig": {"insecure": False, "caData": base64.b64encode(ca.encode()).decode()}})
    kubectl("apply", "-f", "-", input=render("cluster-secret.yaml", DEST_NS=ns, CONFIG_JSON=config))
    rows = {l.split()[0]: l for l in argocd("cluster", "list").splitlines()[1:]}
    assert "in-cluster" in rows[SERVER]
    ext = rows["https://kubernetes.default.svc.cluster.local:443"]
    assert "(1 namespaces)" in ext and "learn-ext" in ext and ext.rstrip().endswith("learn-11")
    # 연결 상태는 컨트롤러가 클러스터 캐시를 만들 때 채워진다: 앱이 붙기 전엔 비어 있고, 같은 서버를 전에 쓴 적이 있으면 캐시가 남아 Successful
    assert json.loads(argocd("cluster", "get", "learn-ext", "-o", "json"))["connectionState"]["status"] in ("", "Successful")
    # learn-11 프로젝트의 destinations 에 learn-ext 가 없어도 프로젝트 스코프 클러스터(의 namespaces) 가 암묵적으로 허용된다
    argocd("repo", "add", private_repos["a"].internal_url, "--username", GIT_USER, "--password", GIT_PW)
    create_app(APP_EXT, private_repos["a"].internal_url, project="learn-11", dest_name="learn-ext", ns=ns)
    apps.append(APP_EXT)
    wait_ok(APP_EXT)
    argocd("app", "sync", APP_EXT)
    app = wait_app(APP_EXT)
    assert app["spec"]["destination"] == {"name": "learn-ext", "namespace": ns}
    assert kubectl("get", "cm", "creds-demo", "-o", "jsonpath={.metadata.annotations.argocd\\.argoproj\\.io/tracking-id}", ns=ns) \
        == f"{APP_EXT}:/ConfigMap:{ns}/creds-demo"
    # 연결 상태/캐시 정보는 컨트롤러가 주기적으로 Secret 에 써 넣으므로 sync 직후엔 아직 비어 있을 수 있다
    info = wait_for(lambda: (lambda i: i["connectionState"]["status"] == "Successful" and i)(
        json.loads(argocd("cluster", "get", "learn-ext", "-o", "json"))), timeout=90, what="클러스터 연결 상태")
    assert info["namespaces"] == [ns]
    assert info["info"]["applicationsCount"] >= 1 and "serverVersion" in info["info"]
    # 암묵적 허용은 Secret 의 namespaces 까지다: 다른 네임스페이스는 프로젝트 목적지에 없다
    create_app("learn-11-ext-other", private_repos["a"].internal_url, project="learn-11", dest_name="learn-ext", ns="default")
    apps.append("learn-11-ext-other")
    wait_for(lambda: "InvalidSpecError" in conditions("learn-11-ext-other"), what="다른 네임스페이스 거부")
    assert "do not match any of the allowed destinations" in conditions("learn-11-ext-other")["InvalidSpecError"]


def test_project_scope_does_not_block_other_projects(private_repos, ns, apps):
    # default 프로젝트는 destinations 가 */* 라서 프로젝트 스코프 클러스터도 그냥 쓸 수 있다 (스코프는 "추가 허용" 이지 "독점" 이 아니다)
    create_app("learn-11-ext-default", private_repos["a"].internal_url, dest_name="learn-ext", ns=ns)
    apps.append("learn-11-ext-default")
    wait_for(lambda: app_status("learn-11-ext-default")[0] == "OutOfSync", what="default 프로젝트도 비교 성공")
    assert "InvalidSpecError" not in conditions("learn-11-ext-default")
    # 독점하려면 permitOnlyProjectScopedClusters: 패턴이 맞아도 자기 스코프 클러스터가 아니면 거부
    create_app("learn-11-strict-ext", private_repos["a"].internal_url, project="learn-11-strict", dest_name="learn-ext", ns=ns)
    create_app("learn-11-strict-in", private_repos["a"].internal_url, project="learn-11-strict", ns=ns)
    apps += ["learn-11-strict-ext", "learn-11-strict-in"]
    for name in ("learn-11-strict-ext", "learn-11-strict-in"):
        wait_for(lambda: "InvalidSpecError" in conditions(name), what=f"{name} 거부")
        assert "do not match any of the allowed destinations" in conditions(name)["InvalidSpecError"]
    # RBAC 와 CLI 목록은 스코프를 따른다: 06장 역할 토큰으로 보면 learn-11 의 클러스터만 보인다 (여기선 admin 이라 둘 다)
    assert {l.split()[0] for l in argocd("cluster", "list").splitlines()[1:]} >= {SERVER, "https://kubernetes.default.svc.cluster.local:443"}
