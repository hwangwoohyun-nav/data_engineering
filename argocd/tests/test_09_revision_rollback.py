"""notes/09-revision-rollback.md 의 증거. targetRevision 의 해석(브랜치/태그/SHA/semver), history 와 revisionHistoryLimit, rollback."""
import json

import pytest

from conftest import (ARGOCD_NS, MANIFESTS, app_get, app_status, argocd, get_json, kubectl, refresh, wait_app,
                      wait_for)

NS = "learn-argocd-09"
SRC = MANIFESTS / "09-revision-rollback"
APP = "learn-09-app"
SERVER = "https://kubernetes.default.svc"


def cm_value(ns):
    return kubectl("get", "cm", "version", "-o", "jsonpath={.data.v}", ns=ns)


def bump(repo, v, tag=None):
    repo.write("app/configmap.yaml", (SRC / "app/configmap.yaml").read_text().replace('"1"', f'"{v}"'))
    sha = repo.commit_push(f"v{v}")
    if tag:
        repo.git("tag", tag)
        repo.push(tag)
    return sha


def history(name=APP):
    return app_get(name)["status"].get("history", [])


@pytest.fixture(scope="module", autouse=True)
def app(repo, ns, apps):
    repo.add_dir(SRC / "app", "app")
    repo.commit_push("v1")
    kubectl("apply", "-f", "-", input=(SRC / "application.yaml").read_text().replace("REPO_URL", repo.internal_url)
            .replace("DEST_NS", ns))
    apps.append(APP)
    argocd("app", "sync", APP)
    wait_app(APP)
    return APP


def test_history_grows_per_successful_sync_and_is_capped(repo, ns):
    shas = {1: repo.head()}
    for v in (2, 3):
        shas[v] = bump(repo, v)
        refresh(APP)
        argocd("app", "sync", APP)
        wait_app(APP)
    h = history()
    assert [e["id"] for e in h] == [1, 2]                                   # limit 2: id 0 이 잘려 나갔고 id 는 계속 증가
    assert [e["revision"] for e in h] == [shas[2], shas[3]]
    assert h[-1]["source"]["targetRevision"] == "main" and "deployedAt" in h[-1] and "deployStartedAt" in h[-1]
    assert app_get(APP)["status"]["sync"]["revision"] == shas[3]
    out = argocd("app", "history", APP)
    assert out.splitlines()[0].split()[:3] == ["SOURCE", repo.internal_url] or "ID" in out
    assert shas[3][:7] in out and shas[1][:7] not in out


def test_rollback_to_history_id(repo, ns):
    h = history()
    target = h[0]                                                            # id 1 = v2
    argocd("app", "rollback", APP, str(target["id"]))
    wait_for(lambda: cm_value(ns) == "2", what="롤백 반영")
    app = app_get(APP)
    assert app["status"]["operationState"]["syncResult"]["revision"] == target["revision"]
    assert app["status"]["operationState"]["operation"]["sync"]["revision"] == target["revision"]
    assert [e["id"] for e in history()] == [2, 3] and history()[-1]["revision"] == target["revision"]   # 롤백도 history 에 쌓인다
    assert app["spec"]["source"]["targetRevision"] == "main"                 # spec 은 그대로
    refresh(APP)
    assert app_status(APP) == ("OutOfSync", "Healthy")                       # main(v3) 과 다르므로 OutOfSync
    assert app_get(APP)["status"]["sync"]["revision"] == repo.head()         # 비교 대상은 여전히 main 의 끝


def test_rollback_without_id_and_auto_sync_refusal(repo, ns):
    argocd("app", "rollback", APP)                                           # ID 생략 = 직전 항목(id 2 = v3)
    wait_for(lambda: cm_value(ns) == "3", what="직전으로 복귀")
    refresh(APP)
    assert app_status(APP) == ("Synced", "Healthy")
    assert [e["id"] for e in history()] == [3, 4]                           # 롤백 2 번 = history 2 개 추가
    argocd("app", "set", APP, "--sync-policy", "automated")
    with pytest.raises(RuntimeError, match="rollback cannot be initiated when auto-sync is enabled"):
        argocd("app", "rollback", APP, str(history()[0]["id"]))
    with pytest.raises(RuntimeError, match="auto-sync currently set to main"):   # 다른 리비전으로의 sync 도 거부
        argocd("app", "sync", APP, "--revision", history()[0]["revision"])
    argocd("app", "set", APP, "--sync-policy", "none")


def test_sync_to_explicit_revision(repo, ns):
    old = history()[0]["revision"]                                           # v2 의 SHA
    argocd("app", "sync", APP, "--revision", old)
    wait_for(lambda: cm_value(ns) == "2", what="옛 리비전 적용")
    assert history()[-1]["revision"] == old
    refresh(APP)
    assert app_status(APP)[0] == "OutOfSync"
    argocd("app", "sync", APP)                                               # 인자 없는 sync = targetRevision(main) 으로
    wait_app(APP)
    assert cm_value(ns) == "3"


def test_commit_sha_pin_ignores_new_pushes(repo, ns):
    pinned = repo.head()
    argocd("app", "set", APP, "--revision", pinned)
    bump(repo, 4)
    refresh(APP)
    assert app_status(APP)[0] == "Synced" and app_get(APP)["status"]["sync"]["revision"] == pinned
    argocd("app", "set", APP, "--revision", "main")                          # spec.source 변경은 즉시 비교에 반영
    wait_for(lambda: app_status(APP)[0] == "OutOfSync", what="main 과 비교")
    argocd("app", "sync", APP)
    wait_app(APP)
    assert cm_value(ns) == "4"


def test_tag_tracking_and_moving_a_tag(repo, ns):
    v5 = bump(repo, 5, tag="release")
    argocd("app", "set", APP, "--revision", "release")
    wait_for(lambda: app_get(APP)["status"]["sync"]["revision"] == v5, what="태그 해석")
    argocd("app", "sync", APP)
    wait_app(APP)
    assert cm_value(ns) == "5"
    v6 = bump(repo, 6)                                                       # 태그는 그대로: 영향 없음
    refresh(APP)
    assert app_status(APP)[0] == "Synced"
    repo.git("tag", "-f", "release", v6)                                     # 태그를 옮기면 의미가 바뀐다
    repo.push("release", extra=("-f",))
    refresh(APP)
    assert app_status(APP)[0] == "OutOfSync" and app_get(APP)["status"]["sync"]["revision"] == v6


def test_semver_constraint_picks_highest_tag(repo, ns):
    v7 = bump(repo, 7, tag="1.0.0")
    v8 = bump(repo, 8, tag="1.1.0")
    v9 = bump(repo, 9, tag="2.0.0")
    argocd("app", "set", APP, "--revision", "1.*")
    wait_for(lambda: app_get(APP)["status"]["sync"]["revision"] == v8, what="1.* → 1.1.0")
    argocd("app", "sync", APP)
    wait_app(APP)
    assert cm_value(ns) == "8"
    assert argocd("app", "get", APP, "-o", "json") and json.loads(argocd("app", "get", APP, "-o", "json"))["spec"]["source"]["targetRevision"] == "1.*"
    argocd("app", "set", APP, "--revision", ">=1.0.0")
    wait_for(lambda: app_get(APP)["status"]["sync"]["revision"] == v9, what=">=1.0.0 → 2.0.0")
    argocd("app", "set", APP, "--revision", "main")                          # semver 는 태그에만 맞춘다: 브랜치 이름은 그대로 브랜치
    wait_for(lambda: app_get(APP)["status"]["sync"]["revision"] == v9, what="main 끝 = v9")


def test_manifests_and_diff_at_revision(repo, ns):
    old = history()[0]["revision"]
    assert 'v: "' in argocd("app", "manifests", APP, "--revision", old)
    refresh(APP)                                                             # 기본 출력은 컨트롤러가 마지막으로 비교한 목표 상태(캐시)
    assert 'v: "9"' in argocd("app", "manifests", APP)
    live = argocd("app", "manifests", APP, "--source", "live")
    assert 'v: "8"' in live and "last-applied-configuration" in live
    diff = argocd("app", "diff", APP, "--revision", old, check=False)       # 차이가 있으면 종료 코드 1
    assert diff.startswith(f"===== /ConfigMap {ns}/version ======") and '<   v: "8"' in diff and '>   v: "5"' in diff
    assert '>   v: "9"' in argocd("app", "diff", APP, check=False)
