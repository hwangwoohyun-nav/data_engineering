"""notes/04-tools.md 의 증거. repo-server 가 Kustomize / Helm / 디렉터리 / 다중 소스를 어떻게 렌더링하는지."""
import json

import pytest

from conftest import (ARGOCD_NS, MANIFESTS, app_get, app_status, argocd, argocd_json, get_json, kubectl, refresh,
                      resources, wait_app, wait_for)

NS = "learn-argocd-04"
SRC = MANIFESTS / "04-tools"
SERVER = "https://kubernetes.default.svc"
KUST, HELM, PLAIN, MULTI = "learn-04-kustomize", "learn-04-helm", "learn-04-plain", "learn-04-multi"


@pytest.fixture(scope="module", autouse=True)
def pushed(repo):
    for d in ["kustomize", "helm", "plain"]:
        repo.add_dir(SRC / d)
    repo.commit_push("v1")
    return repo


@pytest.fixture(scope="module")
def values_repo(gitea, tmp_path_factory):
    import uuid
    r = gitea.create_repo(f"learn-04-values-{uuid.uuid4().hex[:8]}").clone(tmp_path_factory.mktemp("values"))
    r.add_dir(SRC / "values-repo" / "env")
    r.commit_push("values")
    yield r
    gitea.delete_repo(r.name)


def create(name, repo, ns, path, apps, *extra):
    apps.append(name)
    argocd("app", "create", name, "--repo", repo.internal_url, "--path", path, "--dest-server", SERVER,
           "--dest-namespace", ns, *extra)


def manifests(name) -> list[dict]:
    import yaml
    return [d for d in yaml.safe_load_all(argocd("app", "manifests", name)) if d]


def test_kustomize_overlay_is_detected_and_rendered(repo, ns, apps):
    create(KUST, repo, ns, "kustomize/overlays/dev", apps)
    app = wait_for(lambda: app_get(KUST)["status"].get("sourceType") and app_get(KUST), what="sourceType")
    assert app["status"]["sourceType"] == "Kustomize"             # kustomization.yaml 이 있으면 자동 판별
    rendered = {(m["kind"], m["metadata"]["name"]): m for m in manifests(KUST)}   # sync 전에 미리 볼 수 있다
    assert set(rendered) == {("Deployment", "dev-web"), ("Service", "dev-web")}  # namePrefix
    assert rendered[("Deployment", "dev-web")]["spec"]["replicas"] == 2          # overlay patch
    assert rendered[("Deployment", "dev-web")]["spec"]["selector"]["matchLabels"] == {"app": "web", "env": "dev"}
    argocd("app", "sync", KUST)
    wait_app(KUST)
    assert get_json("get", "deploy", "dev-web", ns=ns)["metadata"]["labels"]["env"] == "dev"


def test_kustomize_parameters_from_app_spec(ns):
    argocd("app", "set", KUST, "--kustomize-image", "nginx=nginx:1.28-alpine", "--kustomize-namespace", ns)
    assert app_get(KUST)["spec"]["source"]["kustomize"] == {"images": ["nginx=nginx:1.28-alpine"], "namespace": ns}
    refresh(KUST)
    assert app_status(KUST)[0] == "OutOfSync"                     # 파라미터도 desired 의 일부
    argocd("app", "sync", KUST)
    wait_app(KUST)
    assert get_json("get", "deploy", "dev-web", ns=ns)["spec"]["template"]["spec"]["containers"][0]["image"] \
        == "nginx:1.28-alpine"
    assert app_get(KUST)["status"]["history"][-1]["source"]["kustomize"]["images"] == ["nginx=nginx:1.28-alpine"]


def test_helm_chart_is_templated_not_installed(repo, ns, apps):
    create(HELM, repo, ns, "helm/mychart", apps)
    app = wait_for(lambda: app_get(HELM)["status"].get("sourceType") and app_get(HELM), what="sourceType")
    assert app["status"]["sourceType"] == "Helm"
    rendered = {(m["kind"], m["metadata"]["name"]): m for m in manifests(HELM)}
    assert set(rendered) == {("Deployment", f"{HELM}-web"), ("ConfigMap", f"{HELM}-config")}   # Release.Name = 앱 이름
    assert rendered[("ConfigMap", f"{HELM}-config")]["data"] == {"greeting": "hello", "namespace": ns}  # Release.Namespace = destination
    argocd("app", "sync", HELM)
    wait_app(HELM)
    # helm install 이 아니라 helm template → apply: Helm 릴리스 Secret 이 없다
    assert kubectl("get", "secret", "-l", "owner=helm", "-o", "name", ns=ns) == ""
    assert "app.kubernetes.io/managed-by" not in get_json("get", "deploy", f"{HELM}-web", ns=ns)["metadata"].get("labels", {})


def test_helm_parameters_values_files_and_release_name(ns):
    argocd("app", "set", HELM, "--helm-set", "replicaCount=3", "--values", "values-dev.yaml",
           "--release-name", "custom")
    src = app_get(HELM)["spec"]["source"]["helm"]
    assert src == {"parameters": [{"name": "replicaCount", "value": "3"}], "valueFiles": ["values-dev.yaml"],
                   "releaseName": "custom"}
    rendered = {(m["kind"], m["metadata"]["name"]): m for m in manifests(HELM)}
    assert rendered[("Deployment", "custom-web")]["spec"]["replicas"] == 3          # --set 이 values 보다 우선
    assert rendered[("ConfigMap", "custom-config")]["data"]["greeting"] == "hello-dev"   # valueFiles 가 values.yaml 을 덮는다
    argocd("app", "sync", HELM, "--prune")                       # 이름이 바뀌었으니 옛 리소스는 prune
    wait_app(HELM)
    assert kubectl("get", "deploy", "-o", "name", ns=ns).split() == ["deployment.apps/custom-web", "deployment.apps/dev-web"]

    # valuesObject: 파일 없이 values 를 Application 에 인라인으로
    kubectl("patch", "app", HELM, "--type=merge", "-p",
            json.dumps({"spec": {"source": {"helm": {"valuesObject": {"greeting": "inline"}}}}}), ns=ARGOCD_NS)
    rendered = {(m["kind"], m["metadata"]["name"]): m for m in manifests(HELM)}
    assert rendered[("ConfigMap", "custom-config")]["data"]["greeting"] == "inline"   # valuesObject > valueFiles


def test_directory_source_is_not_recursive_by_default(repo, ns, apps):
    create(PLAIN, repo, ns, "plain", apps)
    app = wait_for(lambda: app_get(PLAIN)["status"].get("sourceType") and app_get(PLAIN), what="sourceType")
    assert app["status"]["sourceType"] == "Directory"
    names = sorted(m["metadata"]["name"] for m in manifests(PLAIN))
    assert names == ["from-json", "top", "top-second-doc"]       # 다중 문서 YAML, JSON 포함. sub/ 와 README 는 제외
    argocd("app", "set", PLAIN, "--directory-recurse")
    assert app_get(PLAIN)["spec"]["source"]["directory"] == {"recurse": True}
    names = sorted(m["metadata"]["name"] for m in manifests(PLAIN))
    assert names == ["from-json", "nested", "top", "top-second-doc"]
    argocd("app", "set", PLAIN, "--directory-exclude", "*.json")
    names = sorted(m["metadata"]["name"] for m in manifests(PLAIN))
    assert names == ["nested", "top", "top-second-doc"]
    argocd("app", "sync", PLAIN)
    wait_app(PLAIN)
    assert set(resources(PLAIN)) == {"ConfigMap/nested", "ConfigMap/top", "ConfigMap/top-second-doc"}


def test_multi_source_values_from_another_repo(repo, values_repo, ns, apps):
    apps.append(MULTI)
    text = (SRC / "application-multi-source.yaml").read_text().replace("CHART_REPO", repo.internal_url) \
        .replace("VALUES_REPO", values_repo.internal_url).replace("DEST_NS", ns)
    kubectl("apply", "-f", "-", input=text)
    app = wait_for(lambda: app_get(MULTI).get("status", {}).get("sourceTypes") and app_get(MULTI), what="sourceTypes")
    assert app["status"]["sourceTypes"] == ["Helm", ""]           # ref 소스는 매니페스트를 안 만들어 타입이 비어 있다
    rendered = {(m["kind"], m["metadata"]["name"]): m for m in manifests(MULTI)}
    assert rendered[("ConfigMap", "multi-config")]["data"]["greeting"] == "from-values-repo"
    assert rendered[("Deployment", "multi-web")]["spec"]["replicas"] == 2
    argocd("app", "sync", MULTI)
    app = wait_app(MULTI)
    assert len(app["status"]["sync"]["revisions"]) == 2          # 소스마다 리비전
    assert app["status"]["sync"]["revisions"] == [repo.head(), values_repo.head()]
    # values 저장소만 바꿔도 OutOfSync 가 된다
    values_repo.write("env/dev-values.yaml", "replicaCount: 1\ngreeting: v2\n")
    values_repo.commit_push("v2")
    refresh(MULTI)
    assert app_status(MULTI)[0] == "OutOfSync"
    argocd("app", "sync", MULTI)
    wait_app(MULTI)
    assert get_json("get", "cm", "multi-config", ns=ns)["data"]["greeting"] == "v2"
