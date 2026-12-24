"""notes/10-rbac.md 의 증거. 로컬 계정(argocd-cm), policy.csv(argocd-rbac-cm), 토큰, 오프라인 정책 검사."""
import json
import subprocess
import tempfile
from pathlib import Path

import pytest

from conftest import (ARGOCD_CONFIG, ARGOCD_NS, MANIFESTS, TOPIC, admin_password, argocd, argocd_login, get_json,
                      kubectl, wait_app, wait_for)

NS = "learn-argocd-10"
SRC = MANIFESTS / "10-rbac"
SERVER = "https://kubernetes.default.svc"
APP, FROZEN = "learn-10-app", "learn-10-frozen"
DEV_PW = "dev-password-123"
DEV_CFG = TOPIC / ".argocd" / "config-dev"


def patch_cm(name, data: dict):
    kubectl("patch", "cm", name, "--type=merge", "-p", json.dumps({"data": data}), ns=ARGOCD_NS)


def remove_keys(name, keys):
    present = get_json("get", "cm", name, ns=ARGOCD_NS).get("data", {})
    ops = [{"op": "remove", "path": "/data/" + k.replace("/", "~1")} for k in keys if k in present]
    if ops:
        kubectl("patch", "cm", name, "--type=json", "-p", json.dumps(ops), ns=ARGOCD_NS)


def as_dev(*args, **kw):
    return argocd(*args, config=DEV_CFG, **kw)


def denied(fn):
    with pytest.raises(RuntimeError, match="PermissionDenied") as e:
        fn()
    return str(e.value)


def can_i(what, action, resource, obj, config=DEV_CFG):
    return argocd("account", "can-i", action, resource, obj, config=config)


@pytest.fixture(scope="module", autouse=True)
def setup(repo, ns, apps):
    repo.add_dir(SRC / "app", "app")
    repo.commit_push("v1")
    for name in (APP, FROZEN):
        argocd("app", "create", name, "--repo", repo.internal_url, "--path", "app", "--dest-server", SERVER,
               "--dest-namespace", ns)
        apps.append(name)
    patch_cm("argocd-cm", {k: str(v) for k, v in __import__("yaml").safe_load((SRC / "accounts.yaml").read_text())["data"].items()})
    yield
    remove_keys("argocd-rbac-cm", ["policy.csv", "policy.default"])
    remove_keys("argocd-cm", ["accounts.dev", "accounts.viewer", "accounts.bot", "accounts.dev.enabled",
                              "application.sync.requireOverridePrivilegeForRevisionSync"])
    present = get_json("get", "secret", "argocd-secret", ns=ARGOCD_NS)["data"]
    for key in [f"accounts.{a}.{k}" for a in ("dev", "viewer", "bot") for k in ("password", "passwordMtime", "tokens")]:
        if key in present:
            kubectl("patch", "secret", "argocd-secret", "--type=json", "-p", json.dumps([{"op": "remove", "path": "/data/" + key}]),
                    ns=ARGOCD_NS)
    DEV_CFG.unlink(missing_ok=True)


def test_local_accounts_and_password(ns):
    out = argocd("account", "list")
    rows = {l.split()[0]: l.split()[1:] for l in out.splitlines()[1:]}
    assert rows["admin"] == ["true", "login"] and rows["dev"] == ["true", "apiKey,", "login"]
    assert rows["viewer"] == ["true", "login"] and rows["bot"] == ["true", "apiKey"]
    # 비밀번호는 admin 이 (자기 비밀번호를 current 로 주고) 설정한다 → argocd-secret 의 accounts.<name>.password (bcrypt)
    argocd("account", "update-password", "--account", "dev", "--current-password", admin_password(), "--new-password", DEV_PW)
    assert "accounts.dev.password" in get_json("get", "secret", "argocd-secret", ns=ARGOCD_NS)["data"]
    argocd_login("dev", DEV_PW, config=DEV_CFG)
    info = as_dev("account", "get-user-info")
    assert "Username: dev" in info and "Logged In: true" in info
    assert "Name:               dev" in as_dev("account", "get")        # 자기 계정은 볼 수 있다


def test_authenticated_user_without_policy_has_nothing(ns):
    assert get_json("get", "cm", "argocd-rbac-cm", ns=ARGOCD_NS).get("data") is None   # policy.default 도 없음
    assert as_dev("app", "list", "-o", "name") == ""                   # 목록은 에러가 아니라 빈 결과
    assert "PermissionDenied" in denied(lambda: as_dev("app", "get", APP))
    assert can_i(None, "get", "applications", f"default/{APP}") == "no"
    assert can_i(None, "get", "applications", f"default/{APP}", config=ARGOCD_CONFIG) == "yes"   # admin


def test_policy_csv_hot_reload_and_deny_wins(ns):
    patch_cm("argocd-rbac-cm", {"policy.csv": (SRC / "policy.csv").read_text()})
    wait_for(lambda: can_i(None, "get", "applications", f"default/{APP}") == "yes", timeout=60, what="정책 반영")
    assert sorted(as_dev("app", "list", "-o", "name").split()) == [f"argocd/{APP}", f"argocd/{FROZEN}"]
    as_dev("app", "sync", APP)
    wait_app(APP)
    msg = denied(lambda: as_dev("app", "sync", FROZEN))                # glob allow 보다 명시적 deny 가 이긴다
    assert "applications, sync, default/learn-10-frozen" in msg
    assert can_i(None, "sync", "applications", f"default/{FROZEN}") == "no"
    denied(lambda: as_dev("app", "delete", APP, "--yes"))               # delete 는 정책에 없음
    assert [l.split()[0] for l in as_dev("proj", "list").splitlines()[1:]] == ["default"]   # list 는 허용된 것만
    assert "default" in as_dev("proj", "get", "default")


def test_override_permission_for_sync_to_revision(repo, ns):
    sha = repo.head()
    as_dev("app", "sync", APP, "--revision", sha)                       # 기본 설정에선 sync 권한만으로 된다
    wait_app(APP)
    patch_cm("argocd-cm", {"application.sync.requireOverridePrivilegeForRevisionSync": "true"})
    msg = wait_for(lambda: (r := subprocess.run(["argocd", "--config", str(DEV_CFG), "--port-forward", "--port-forward-namespace",
                                                 ARGOCD_NS, "app", "sync", APP, "--revision", sha], capture_output=True,
                                                text=True)).returncode != 0 and r.stderr, timeout=60, what="override 요구")
    assert "PermissionDenied" in msg and "applications, override" in msg   # 이제 --revision 은 override 권한
    patch_cm("argocd-rbac-cm", {"policy.csv": (SRC / "policy.csv").read_text()
                                + f"p, role:dev, applications, override, default/{APP}, allow\n"})
    wait_for(lambda: can_i(None, "override", "applications", f"default/{APP}") == "yes", timeout=60, what="override")
    as_dev("app", "sync", APP, "--revision", sha)


def test_policy_default_role(ns):
    argocd("account", "update-password", "--account", "viewer", "--current-password", admin_password(), "--new-password", DEV_PW)
    viewer_cfg = TOPIC / ".argocd" / "config-viewer"
    argocd_login("viewer", DEV_PW, config=viewer_cfg)
    try:
        assert argocd("app", "list", "-o", "name", config=viewer_cfg) == ""
        patch_cm("argocd-rbac-cm", {"policy.default": "role:readonly"})   # 정책에 없는 인증 사용자가 받는 역할
        wait_for(lambda: can_i(None, "get", "applications", f"default/{APP}", config=viewer_cfg) == "yes", timeout=60,
                 what="기본 역할")
        assert f"argocd/{APP}" in argocd("app", "list", "-o", "name", config=viewer_cfg)
        denied(lambda: argocd("app", "sync", APP, config=viewer_cfg))
        remove_keys("argocd-rbac-cm", ["policy.default"])
        wait_for(lambda: can_i(None, "get", "applications", f"default/{APP}", config=viewer_cfg) == "no", timeout=60,
                 what="기본 역할 제거")
    finally:
        viewer_cfg.unlink(missing_ok=True)


def test_api_tokens(ns):
    with pytest.raises(RuntimeError, match="does not have apiKey capability"):
        argocd("account", "generate-token", "--account", "viewer")
    token = argocd("account", "generate-token", "--account", "bot", "--id", "ci", "--expires-in", "1h")
    assert token.count(".") == 2                                        # JWT
    assert "ci" in argocd("account", "get", "--account", "bot")
    assert f"argocd/{APP}" in argocd("app", "list", "-o", "name", "--auth-token", token)   # bot 은 g 로 role:dev
    assert argocd("account", "get-user-info", "--auth-token", token).splitlines()[1].endswith("bot")
    argocd("account", "delete-token", "--account", "bot", "ci")
    with pytest.raises(RuntimeError, match="(?i)unauthenticated|token|revoked"):
        argocd("app", "list", "--auth-token", token)


def test_disabled_account(ns):
    argocd("account", "delete-token", "--account", "dev", "tmp", check=False)
    token = argocd("account", "generate-token", "--account", "dev", "--id", "tmp")
    patch_cm("argocd-cm", {"accounts.dev.enabled": "false"})
    wait_for(lambda: subprocess.run(["argocd", "--config", str(DEV_CFG), "--port-forward", "--port-forward-namespace", ARGOCD_NS,
                                     "app", "list"], capture_output=True, text=True).returncode != 0, timeout=60, what="비활성화")
    with pytest.raises(RuntimeError, match="(?i)disabled"):
        argocd_login("dev", DEV_PW, config=DEV_CFG)
    with pytest.raises(RuntimeError, match="(?i)disabled"):
        argocd("app", "list", "--auth-token", token)
    assert "dev" in argocd("account", "list") and "false" in [l.split()[1] for l in argocd("account", "list").splitlines() if l.startswith("dev ")]
    patch_cm("argocd-cm", {"accounts.dev.enabled": "true"})


def test_offline_policy_check(tmp_path):
    policy = SRC / "policy.csv"
    assert "Policy is valid" in argocd("admin", "settings", "rbac", "validate", "--policy-file", str(policy))
    def can(subject, action, resource, obj, *extra):
        return subprocess.run(["argocd", "admin", "settings", "rbac", "can", subject, action, resource, obj,
                               "--policy-file", str(policy), *extra], capture_output=True, text=True).stdout.strip()
    assert can("role:dev", "get", "applications", f"default/{APP}") == "Yes"
    assert can("dev", "sync", "applications", f"default/{APP}") == "Yes"           # g 줄로 역할 상속
    assert can("dev", "sync", "applications", f"default/{FROZEN}") == "No"
    assert can("someone", "get", "applications", f"default/{APP}") == "No"
    assert can("someone", "get", "applications", f"default/{APP}", "--default-role", "role:readonly") == "Yes"
    bad = tmp_path / "bad.csv"
    bad.write_text("p, role:x, applications, get, default/*\n")                   # effect 누락
    r = subprocess.run(["argocd", "admin", "settings", "rbac", "validate", "--policy-file", str(bad)],
                       capture_output=True, text=True)
    assert r.returncode != 0
