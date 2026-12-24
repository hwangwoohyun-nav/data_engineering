"""notes/07-applicationset.md 의 증거. 생성기(list/git 디렉터리/git 파일/matrix) 와 템플릿, 생성된 앱의 소유권과 삭제 정책."""
import json
import time

import pytest
import yaml

from conftest import (ARGOCD_NS, MANIFESTS, app_get, app_status, argocd, get_json, kubectl, wait_app, wait_for)

NS = "learn-argocd-07"
SRC = MANIFESTS / "07-applicationset"


@pytest.fixture(scope="module", autouse=True)
def pushed(repo):
    for d in ["list-envs", "dir-envs", "configs", "file-envs", "matrix-comps"]:
        repo.add_dir(SRC / d)
    repo.commit_push("v1")
    return repo


@pytest.fixture(scope="module")
def appsets(ns):
    names: list[str] = []
    yield names
    for n in names:
        kubectl("delete", "applicationset", n, "--ignore-not-found", "--wait=true", ns=ARGOCD_NS, check=False)
    wait_for(lambda: not [a for a in get_json("get", "app", ns=ARGOCD_NS)["items"]
                          if a["metadata"]["name"].startswith("learn-07-")], timeout=180, what="생성된 앱 삭제")
    for tier in ["blue", "green"]:
        kubectl("delete", "ns", f"{ns}-{tier}", "--ignore-not-found", "--wait=false", check=False)


def apply_appset(file, repo, ns, appsets, **replacements):
    text = (SRC / file).read_text().replace("REPO_URL", repo.internal_url).replace("DEST_NS", ns)
    for k, v in replacements.items():
        text = text.replace(k, v)
    doc = yaml.safe_load(text)
    kubectl("apply", "-f", "-", input=yaml.safe_dump(doc))
    if doc["metadata"]["name"] not in appsets:
        appsets.append(doc["metadata"]["name"])
    return doc


def generated(prefix):
    return sorted(a["metadata"]["name"] for a in get_json("get", "app", ns=ARGOCD_NS)["items"]
                  if a["metadata"]["name"].startswith(prefix))


def appset_refresh(name):
    """Git 생성기는 기본 3분(requeueAfterSeconds) 마다 다시 읽는다. 이 애노테이션으로 즉시 재조정한다."""
    kubectl("annotate", "applicationset", name, "argocd.argoproj.io/application-set-refresh=true", "--overwrite",
            ns=ARGOCD_NS)


def test_list_generator_creates_owned_apps(repo, ns, appsets):
    apply_appset("appset-list.yaml", repo, ns, appsets)
    wait_for(lambda: generated("learn-07-list-") == ["learn-07-list-dev", "learn-07-list-staging"], what="앱 2개")
    app = wait_app("learn-07-list-dev")
    owner = app["metadata"]["ownerReferences"][0]
    assert owner["kind"] == "ApplicationSet" and owner["name"] == "learn-07-list"
    assert app["metadata"]["labels"]["env"] == "dev" and app["spec"]["source"]["path"] == "list-envs/dev"
    assert app["spec"]["syncPolicy"] == {"automated": {"prune": True}}
    assert kubectl("get", "cm", "list-dev", "-o", "name", ns=ns) == "configmap/list-dev"
    st = get_json("get", "applicationset", "learn-07-list", ns=ARGOCD_NS)["status"]
    assert {r["name"] for r in st["resources"]} == {"learn-07-list-dev", "learn-07-list-staging"}
    assert {c["type"]: c["status"] for c in st["conditions"]}["ResourcesUpToDate"] == "True"


def test_generated_app_is_recreated_and_reverted(ns):
    uid = app_get("learn-07-list-dev")["metadata"]["uid"]
    kubectl("delete", "app", "learn-07-list-dev", "--wait=false", ns=ARGOCD_NS)     # finalizer 없음 → 리소스는 남는다
    wait_for(lambda: kubectl("get", "app", "learn-07-list-dev", "--ignore-not-found", ns=ARGOCD_NS)
             and app_get("learn-07-list-dev")["metadata"]["uid"] != uid, what="재생성")
    wait_app("learn-07-list-dev")
    # 손으로 바꾼 spec 은 템플릿대로 돌아간다
    kubectl("patch", "app", "learn-07-list-dev", "--type=merge", "-p",
            json.dumps({"spec": {"source": {"path": "list-envs/prod"}}}), ns=ARGOCD_NS)
    appset_refresh("learn-07-list")
    wait_for(lambda: app_get("learn-07-list-dev")["spec"]["source"]["path"] == "list-envs/dev", what="되돌림")


def test_removed_element_deletes_app_and_resources(repo, ns, appsets):
    doc = apply_appset("appset-list.yaml", repo, ns, appsets)
    doc["spec"]["generators"][0]["list"]["elements"] = [{"env": "dev"}]
    kubectl("apply", "-f", "-", input=yaml.safe_dump(doc))
    wait_for(lambda: generated("learn-07-list-") == ["learn-07-list-dev"], what="staging 앱 삭제")
    wait_for(lambda: kubectl("get", "cm", "list-staging", "--ignore-not-found", ns=ns) == "", what="리소스도 삭제")
    # preserveResourcesOnDeletion: 앱은 지우되 리소스는 남긴다 (finalizer 를 안 붙인다)
    doc["spec"]["syncPolicy"] = {"preserveResourcesOnDeletion": True}
    doc["spec"]["generators"][0]["list"]["elements"] = [{"env": "dev"}, {"env": "prod"}]
    kubectl("apply", "-f", "-", input=yaml.safe_dump(doc))
    wait_for(lambda: generated("learn-07-list-") == ["learn-07-list-dev", "learn-07-list-prod"], what="prod 앱")
    wait_app("learn-07-list-prod")
    assert "finalizers" not in app_get("learn-07-list-prod")["metadata"]
    doc["spec"]["generators"][0]["list"]["elements"] = [{"env": "dev"}]
    kubectl("apply", "-f", "-", input=yaml.safe_dump(doc))
    wait_for(lambda: generated("learn-07-list-") == ["learn-07-list-dev"], what="prod 앱 삭제")
    time.sleep(3)
    assert kubectl("get", "cm", "list-prod", "-o", "name", ns=ns) == "configmap/list-prod"   # 남아 있다
    kubectl("delete", "cm", "list-prod", ns=ns)


def test_create_only_policy_keeps_manual_changes(repo, ns, appsets):
    doc = apply_appset("appset-list.yaml", repo, ns, appsets)
    doc["spec"]["generators"][0]["list"]["elements"] = [{"env": "dev"}]
    doc["spec"]["syncPolicy"] = {"applicationsSync": "create-only"}
    kubectl("apply", "-f", "-", input=yaml.safe_dump(doc))
    kubectl("patch", "app", "learn-07-list-dev", "--type=merge", "-p",
            json.dumps({"metadata": {"labels": {"env": "changed"}}}), ns=ARGOCD_NS)
    appset_refresh("learn-07-list")
    time.sleep(5)
    assert app_get("learn-07-list-dev")["metadata"]["labels"]["env"] == "changed"   # 되돌리지 않는다
    doc["spec"].pop("syncPolicy")
    kubectl("apply", "-f", "-", input=yaml.safe_dump(doc))
    appset_refresh("learn-07-list")
    wait_for(lambda: app_get("learn-07-list-dev")["metadata"]["labels"]["env"] == "dev", what="sync 정책으로 복귀")


def test_git_directory_generator_with_exclude_and_refresh(repo, ns, appsets):
    apply_appset("appset-git-dir.yaml", repo, ns, appsets)
    wait_for(lambda: generated("learn-07-dir-") == ["learn-07-dir-alpha", "learn-07-dir-beta"], what="디렉터리 앱")
    assert app_get("learn-07-dir-alpha")["spec"]["source"]["path"] == "dir-envs/alpha"
    # 새 디렉터리를 push: 주기(180초) 전엔 반영되지 않는다 → refresh 애노테이션
    repo.write("dir-envs/gamma/configmap.yaml", "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: dir-gamma\ndata: {env: gamma}\n")
    repo.commit_push("add gamma")
    time.sleep(5)
    assert generated("learn-07-dir-") == ["learn-07-dir-alpha", "learn-07-dir-beta"]
    appset_refresh("learn-07-dir")
    wait_for(lambda: "learn-07-dir-gamma" in generated("learn-07-dir-"), what="gamma 앱")
    wait_app("learn-07-dir-gamma")
    assert kubectl("get", "cm", "dir-gamma", "-o", "name", ns=ns) == "configmap/dir-gamma"


def test_git_files_generator_and_missing_key(repo, ns, appsets):
    apply_appset("appset-git-files.yaml", repo, ns, appsets)
    wait_for(lambda: generated("learn-07-files-") == ["learn-07-files-dev", "learn-07-files-prod"], what="파일 앱")
    app = app_get("learn-07-files-prod")
    assert app["metadata"]["annotations"]["owner"] == "team-b"
    assert app["metadata"]["annotations"]["config-file"] == "configs/prod.yaml"
    wait_app("learn-07-files-prod")
    # 파일에 없는 키를 템플릿이 참조하면(missingkey=error) 앱을 만들지 않고 에러 조건을 남긴다
    repo.write("configs/qa.yaml", "env: qa\n")                                 # owner 없음
    repo.commit_push("qa without owner")
    appset_refresh("learn-07-files")
    conds = wait_for(lambda: (c := {x["type"]: x for x in get_json("get", "applicationset", "learn-07-files", ns=ARGOCD_NS)
                                     ["status"].get("conditions", [])}).get("ErrorOccurred", {}).get("status") == "True" and c,
                     what="ErrorOccurred")
    assert "owner" in conds["ErrorOccurred"]["message"] and "no entry for key" in conds["ErrorOccurred"]["message"]
    assert "learn-07-files-qa" not in generated("learn-07-files-")
    assert generated("learn-07-files-") == ["learn-07-files-dev", "learn-07-files-prod"]   # 기존 앱은 그대로


def test_matrix_generator(repo, ns, appsets):
    apply_appset("appset-matrix.yaml", repo, ns, appsets)
    expected = sorted(f"learn-07-mx-{t}-{c}" for t in ["blue", "green"] for c in ["api", "web"])
    wait_for(lambda: generated("learn-07-mx-") == expected, what="2×2 앱")
    for name in expected:
        wait_app(name)
    app = app_get("learn-07-mx-green-web")
    assert app["spec"]["source"]["path"] == "matrix-comps/web"
    assert app["spec"]["destination"]["namespace"] == f"{ns}-green"
    assert kubectl("get", "cm", "web", "-o", "name", ns=f"{ns}-green") == "configmap/web"
    assert kubectl("get", "cm", "api", "-o", "name", ns=f"{ns}-blue") == "configmap/api"
