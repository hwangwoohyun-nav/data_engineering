"""01 토큰: service/batch, accessor, TTL/renew/explicit_max_ttl, 부모-자식 트리와 연쇄 폐기, orphan, num_uses, periodic, role, bound CIDR."""
import time

import hvac
import pytest

from conftest import ROOT_TOKEN, client, raw, unique, wait_for

# default 정책엔 auth/token/create 가 없다. 자식 토큰을 만들려면 정책으로 줘야 한다
KV_POLICY = '''
path "{mount}/data/*" {{ capabilities = ["create", "read", "update"] }}
path "{mount}/metadata/*" {{ capabilities = ["list", "read"] }}
path "auth/token/create" {{ capabilities = ["update"] }}
'''


@pytest.fixture(scope="module")
def kv(reg):
    return reg.mount("kv", prefix="01", options={"version": "2"})


@pytest.fixture(scope="module")
def pol(reg, kv):
    return reg.policy(KV_POLICY.format(mount=kv), prefix="01kv")


def lookup(vault, token):
    return vault.auth.token.lookup(token)["data"]


def is_alive(vault, token):
    try:
        vault.auth.token.lookup(token)
        return True
    except hvac.exceptions.Forbidden:
        return False


# ---------------------------------------------------------------- service vs batch

def test_service_token_shape_and_lookup(vault, reg, pol):
    auth = reg.token(policies=[pol], ttl="1h", display_name="learn-01", meta={"team": "data"})
    assert auth["client_token"].startswith("hvs.") and auth["accessor"].startswith("hmac.") is False
    assert auth["token_type"] == "service" and auth["renewable"] is True and auth["lease_duration"] == 3600
    assert auth["policies"] == ["default", pol] and auth["token_policies"] == ["default", pol]   # default 는 자동으로 붙는다
    d = lookup(vault, auth["client_token"])
    assert d["display_name"] == "token-learn-01" and d["meta"] == {"team": "data"}
    assert d["num_uses"] == 0 and d["orphan"] is False and d["period"] is None if "period" in d else True
    assert d["creation_ttl"] == 3600 and 0 < d["ttl"] <= 3600 and d["explicit_max_ttl"] == 0
    assert d["type"] == "service" and d["path"] == "auth/token/create"
    # lookup-self 는 자기 토큰으로
    me = client(token=auth["client_token"]).auth.token.lookup_self()["data"]
    assert me["id"] == auth["client_token"] and me["accessor"] == auth["accessor"]


def test_batch_token_no_accessor_no_renew_no_children(vault, pol):
    auth = vault.auth.token.create(policies=[pol], ttl="5m", type="batch")["auth"]
    assert auth["client_token"].startswith("hvb.") and auth["token_type"] == "batch"
    assert auth["accessor"] == "" and auth["renewable"] is False
    c = client(token=auth["client_token"])
    assert c.auth.token.lookup_self()["data"]["type"] == "batch"
    # 갱신 불가
    with pytest.raises(hvac.exceptions.InvalidRequest, match="not renewable|batch tokens cannot be renewed"):
        c.auth.token.renew_self()
    # 자식 토큰도 못 만든다 (정책이 auth/token/create 를 허용해도)
    with pytest.raises(hvac.exceptions.VaultError) as ei:
        c.auth.token.create(policies=[pol], ttl="1m")
    assert "batch tokens cannot create more tokens" in str(ei.value) or "permission denied" in str(ei.value)
    # revoke 는 된다? → batch 는 저장되지 않으므로 폐기 자체가 없다. 만료로만 사라진다
    r = raw("POST", "auth/token/revoke", json={"token": auth["client_token"]})
    assert r.status_code in (204, 400), r.text
    assert c.auth.token.lookup_self()["data"]["type"] == "batch"      # 여전히 살아 있다
    # batch 는 서버에 저장되지 않는다: accessor 목록에 없다
    assert auth["accessor"] not in vault.auth.token.list_accessors()["data"]["keys"]


# ---------------------------------------------------------------- accessor

def test_accessor_lookup_and_revoke_without_token_value(vault, pol):
    auth = vault.auth.token.create(policies=[pol], ttl="10m")["auth"]
    acc = auth["accessor"]
    assert acc in vault.auth.token.list_accessors()["data"]["keys"]
    d = vault.auth.token.lookup_accessor(acc)["data"]
    assert d["id"] == "" and d["accessor"] == acc and pol in d["policies"]        # 토큰 값은 안 보인다
    vault.auth.token.renew_accessor(acc, increment="20m")
    assert lookup(vault, auth["client_token"])["ttl"] > 600
    vault.auth.token.revoke_accessor(acc)
    assert not is_alive(vault, auth["client_token"])
    with pytest.raises(hvac.exceptions.InvalidRequest, match="invalid accessor"):
        vault.auth.token.lookup_accessor(acc)


# ---------------------------------------------------------------- 정책 상속

def test_child_policies_must_be_subset_of_parent(vault, reg, pol, kv):
    # 루트의 자식을 정책 없이 만들면 부모 정책(root) 을 물려받는다
    auth = reg.token(ttl="5m")
    assert auth["policies"] == ["root"]
    # 제한된 토큰의 자식은 부모 정책의 부분집합이어야 한다
    limited = client(token=reg.token(policies=[pol], ttl="10m")["client_token"])
    with pytest.raises(hvac.exceptions.InvalidRequest, match="child policies must be subset of parent"):   # 403 이 아니라 400
        limited.auth.token.create(policies=["root"], ttl="1m")
    child = limited.auth.token.create(policies=[pol], ttl="1m")["auth"]
    assert sorted(child["policies"]) == sorted(["default", pol])
    # 자식이 아예 정책을 안 주면 부모 정책을 그대로 받는다
    child2 = limited.auth.token.create(ttl="1m")["auth"]
    assert sorted(child2["policies"]) == sorted(["default", pol])
    # 만든 토큰이 실제로 KV 에 쓸 수 있고, 다른 경로는 403
    cc = client(token=child["client_token"])
    cc.secrets.kv.v2.create_or_update_secret(path="a", secret={"k": "v"}, mount_point=kv)
    with pytest.raises(hvac.exceptions.Forbidden):
        cc.sys.list_mounted_secrets_engines()


# ---------------------------------------------------------------- 부모-자식 트리, 연쇄 폐기, orphan

def test_revoking_parent_revokes_children_but_kv_data_stays(vault, reg, pol, kv):
    parent = reg.token(policies=[pol], ttl="10m")
    pc = client(token=parent["client_token"])
    child = pc.auth.token.create(ttl="10m")["auth"]
    grandchild = client(token=child["client_token"]).auth.token.create(ttl="10m")["auth"]
    cc = client(token=child["client_token"])
    # 자식이 KV 에 쓰고 cubbyhole 에도 쓴다
    cc.secrets.kv.v2.create_or_update_secret(path="from-child", secret={"v": "1"}, mount_point=kv)
    cc.write("cubbyhole/note", v="only-me")
    assert cc.read("cubbyhole/note")["data"] == {"v": "only-me"}
    # 부모는 자식의 cubbyhole 을 못 본다 (토큰마다 다른 공간)
    assert pc.read("cubbyhole/note") is None

    vault.auth.token.revoke(parent["client_token"])
    for t in (parent, child, grandchild):
        assert not is_alive(vault, t["client_token"])
    # KV 데이터는 토큰과 무관하게 남는다 (lease 가 아니다)
    assert vault.secrets.kv.v2.read_secret_version(path="from-child", mount_point=kv, raise_on_deleted_version=True)["data"]["data"] == {"v": "1"}
    # cubbyhole 은 토큰과 함께 사라졌다 (이미 토큰이 죽어서 읽을 수조차 없다)
    with pytest.raises(hvac.exceptions.Forbidden):
        cc.read("cubbyhole/note")


def test_revoke_orphan_keeps_children_as_orphans(vault, reg, pol):
    parent = reg.token(policies=[pol], ttl="10m")
    child = client(token=parent["client_token"]).auth.token.create(ttl="10m")["auth"]
    assert lookup(vault, child["client_token"])["orphan"] is False
    vault.auth.token.revoke_and_orphan_children(parent["client_token"])     # = revoke-orphan (sudo)
    assert not is_alive(vault, parent["client_token"])
    d = lookup(vault, child["client_token"])
    assert d["orphan"] is True
    vault.auth.token.revoke(child["client_token"])


def test_orphan_token_needs_sudo_or_role(vault, reg, pol):
    limited = client(token=reg.token(policies=[pol], ttl="10m")["client_token"])
    # no_parent(orphan) 은 sudo 가 필요하다. create 경로에 no_parent 를 주면 400, 전용 sudo 경로 create-orphan 은 403
    with pytest.raises(hvac.exceptions.InvalidRequest, match="root or sudo privileges required to create orphan token"):
        limited.auth.token.create(policies=[pol], ttl="1m", no_parent=True)
    with pytest.raises(hvac.exceptions.Forbidden):
        limited.auth.token.create_orphan(policies=[pol], ttl="1m")
    # 루트는 된다. 고아 토큰은 부모가 죽어도 산다
    orphan = reg.token(policies=[pol], ttl="10m", no_parent=True)
    assert lookup(vault, orphan["client_token"])["orphan"] is True
    assert lookup(vault, orphan["client_token"])["path"] == "auth/token/create"


# ---------------------------------------------------------------- num_uses

def test_num_uses_counts_lookup_self_too(vault, pol, kv):
    auth = vault.auth.token.create(policies=[pol], ttl="10m", num_uses=3)["auth"]
    c = client(token=auth["client_token"])
    assert lookup(vault, auth["client_token"])["num_uses"] == 3        # 루트가 lookup 하는 건 사용이 아니다
    assert c.auth.token.lookup_self()["data"]["num_uses"] == 2            # 자기 조회도 1회 사용
    c.secrets.kv.v2.create_or_update_secret(path="u", secret={"n": "1"}, mount_point=kv)   # 2회
    assert lookup(vault, auth["client_token"])["num_uses"] == 1
    c.secrets.kv.v2.read_secret_version(path="u", mount_point=kv, raise_on_deleted_version=True)   # 3회 → 마지막 사용과 함께 폐기
    # 폐기는 요청 직후 비동기로 끝난다. 그 사이 루트 lookup 은 num_uses -1 을 보여 준다
    wait_for(lambda: not is_alive(vault, auth["client_token"]), timeout=5, what="num_uses 소진 토큰 폐기")
    with pytest.raises(hvac.exceptions.Forbidden):
        c.secrets.kv.v2.read_secret_version(path="u", mount_point=kv, raise_on_deleted_version=True)


# ---------------------------------------------------------------- TTL, renew, explicit_max_ttl, period

def test_renew_increment_is_capped_by_explicit_max_ttl(vault, reg, pol):
    auth = reg.token(policies=[pol], ttl="30s", explicit_max_ttl="90s")
    c = client(token=auth["client_token"])
    assert auth["lease_duration"] == 30
    r = c.auth.token.renew_self(increment="60s")
    assert 55 <= r["auth"]["lease_duration"] <= 60 and r.get("warnings") is None
    # 생성 시점부터 90초를 넘길 수 없다 → 증분이 잘리고 경고가 온다
    r = c.auth.token.renew_self(increment="1h")
    assert r["auth"]["lease_duration"] <= 90
    assert any('exceeded the effective max_ttl of "1m30s"' in w for w in (r.get("warnings") or [])), r.get("warnings")
    d = lookup(vault, auth["client_token"])
    assert d["explicit_max_ttl"] == 90 and d["ttl"] <= 90


def test_ttl_is_capped_by_mount_max_lease_ttl(vault, reg, pol):
    # auth/token 마운트의 max_lease_ttl 기본은 시스템 기본 768h(32일). 그보다 큰 TTL 을 달라고 하면 잘리고 경고
    tune = vault.sys.read_auth_method_tuning("token")["data"]
    assert tune["default_lease_ttl"] == 768 * 3600 and tune["max_lease_ttl"] == 768 * 3600
    r = vault.auth.token.create(policies=[pol], ttl="1000h")
    reg.add(lambda: vault.auth.token.revoke_accessor(r["auth"]["accessor"]))
    assert r["auth"]["lease_duration"] == 768 * 3600
    assert any("exceeds" in w or "capped" in w.lower() or "max" in w.lower() for w in r["warnings"]), r["warnings"]
    # ttl 을 아예 안 주면 default_lease_ttl(768h)
    r2 = reg.token(policies=[pol])
    assert r2["lease_duration"] == 768 * 3600


def test_non_renewable_token(vault, reg, pol):
    auth = reg.token(policies=[pol], ttl="5m", renewable=False)
    assert auth["renewable"] is False
    with pytest.raises(hvac.exceptions.InvalidRequest, match="not renewable"):
        client(token=auth["client_token"]).auth.token.renew_self()


def test_root_token_has_no_ttl_and_cannot_be_renewed(vault):
    d = vault.auth.token.lookup_self()["data"]
    assert d["ttl"] == 0 and d["expire_time"] is None and d["policies"] == ["root"]
    # 루트 토큰은 만료가 없어 lease 자체가 등록돼 있지 않다 → "invalid lease ID"
    with pytest.raises(hvac.exceptions.InvalidRequest, match="invalid lease ID"):
        vault.auth.token.renew_self()


def test_periodic_token_resets_ttl_on_renew_without_max(vault, reg, pol):
    # period 는 sudo(루트) 또는 role 로만 만들 수 있다
    limited = client(token=reg.token(policies=[pol], ttl="10m")["client_token"])
    with pytest.raises(hvac.exceptions.InvalidRequest, match="root or sudo privileges required to create periodic token"):
        limited.auth.token.create(policies=[pol], period="30s")
    auth = reg.token(policies=[pol], period="30s")
    assert auth["lease_duration"] == 30
    d = lookup(vault, auth["client_token"])
    assert d["period"] == 30 and d["explicit_max_ttl"] == 0 and d["renewable"] is True
    time.sleep(2)
    assert lookup(vault, auth["client_token"])["ttl"] < 30
    # renew 하면 증분을 뭐라 주든 period 로 돌아간다. 갱신만 하면 영원히 산다
    r = client(token=auth["client_token"]).auth.token.renew_self(increment="1h")
    assert r["auth"]["lease_duration"] == 30
    assert lookup(vault, auth["client_token"])["ttl"] >= 29


def test_token_expires_after_ttl(vault, pol):
    auth = vault.auth.token.create(policies=[pol], ttl="2s")["auth"]
    assert is_alive(vault, auth["client_token"])
    time.sleep(3)
    # 만료된 토큰은 403 (폐기는 expiration manager 가 비동기로 하지만 사용은 즉시 막힌다)
    assert not is_alive(vault, auth["client_token"])


# ---------------------------------------------------------------- token role

def test_token_role_allowed_policies_orphan_and_path_suffix(vault, reg, pol):
    role = unique("role")
    vault.auth.token.create_or_update_role(role, allowed_policies=[pol], orphan=True, renewable=False,
                                            path_suffix="etl", token_explicit_max_ttl="1h", token_period=None)
    reg.add(lambda: vault.auth.token.delete_role(role))
    assert role in vault.auth.token.list_roles()["data"]["keys"]
    # 허용 안 된 정책 → 거부 (루트가 만들어도)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="must be subset of the role's allowed policies"):
        vault.auth.token.create(role_name=role, policies=["root"], ttl="1m")
    # role 토큰은 일반 토큰도 만들 수 있다 (auth/token/create/<role> 경로에 권한만 있으면). orphan=true 라 sudo 없이 고아
    creator_pol = reg.policy(f'path "auth/token/create/{role}" {{ capabilities = ["update"] }}', prefix="01creator")
    creator = client(token=reg.token(policies=[pol, creator_pol], ttl="10m")["client_token"])
    auth = creator.auth.token.create(role_name=role, policies=[pol], ttl="5m")["auth"]
    reg.add(lambda: vault.auth.token.revoke_accessor(auth["accessor"]) if is_alive(vault, auth["client_token"]) else None)
    d = lookup(vault, auth["client_token"])
    assert d["orphan"] is True and d["renewable"] is False and d["role"] == role
    assert d["path"] == f"auth/token/create/{role}/etl"
    # role 의 token_explicit_max_ttl 은 토큰의 explicit_max_ttl 필드로 복사되지 않는다(0). 대신 TTL 을 잘라서 적용한다
    assert d["explicit_max_ttl"] == 0
    capped = vault.auth.token.create(role_name=role, ttl="2h")
    reg.add(lambda: vault.auth.token.revoke_accessor(capped["auth"]["accessor"]))
    assert capped["auth"]["lease_duration"] == 3600 and any("max_ttl" in w for w in capped["warnings"])
    # 정책을 안 주면 allowed_policies 전부
    auth2 = vault.auth.token.create(role_name=role, ttl="1m")["auth"]
    assert sorted(auth2["policies"]) == sorted(["default", pol])


# ---------------------------------------------------------------- bound CIDR

def test_token_bound_cidrs_rejects_other_source(vault, reg, pol):
    # 호스트 → 컨테이너 요청의 출발지는 compose 네트워크의 게이트웨이(브리지) IP 다
    import ipaddress, subprocess
    subnet = subprocess.run(["docker", "network", "inspect", "vault_default", "--format", "{{(index .IPAM.Config 0).Subnet}}"],
                            capture_output=True, text=True, check=True).stdout.strip()
    # auth/token/create 엔 bound CIDR 파라미터가 없다. 모르는 파라미터는 오류가 아니라 경고로 무시된다 (!)
    r = raw("POST", "auth/token/create", json={"policies": [pol], "ttl": "5m", "token_bound_cidrs": ["192.0.2.0/24"]})
    assert r.status_code == 200 and "unrecognized parameters: [token_bound_cidrs]" in r.json()["warnings"][0]
    assert lookup(vault, r.json()["auth"]["client_token"]).get("bound_cidrs") is None
    vault.auth.token.revoke_accessor(r.json()["auth"]["accessor"])
    # bound CIDR 는 토큰 role(token_bound_cidrs) 로 건다
    role = unique("cidr")
    raw("POST", f"auth/token/roles/{role}", json={"allowed_policies": [pol], "token_bound_cidrs": ["192.0.2.0/24"]}).raise_for_status()
    reg.add(lambda: vault.auth.token.delete_role(role))
    auth = vault.auth.token.create(role_name=role, ttl="5m")["auth"]
    reg.add(lambda: vault.auth.token.revoke_accessor(auth["accessor"]))
    # TEST-NET 대역에 묶인 토큰은 우리 출발지에서 403 (토큰 값이 맞아도)
    rr = raw("GET", "auth/token/lookup-self", token=auth["client_token"])
    assert rr.status_code == 403 and "permission denied" in rr.text
    # 루트가 lookup 하면 bound_cidrs 가 보인다. 토큰 자체는 멀쩡하다
    assert lookup(vault, auth["client_token"])["bound_cidrs"] == ["192.0.2.0/24"]
    # 우리 출발지(브리지 서브넷) 에 묶으면 된다
    raw("POST", f"auth/token/roles/{role}", json={"allowed_policies": [pol], "token_bound_cidrs": [subnet]}).raise_for_status()
    ok = vault.auth.token.create(role_name=role, ttl="5m")["auth"]
    reg.add(lambda: vault.auth.token.revoke_accessor(ok["accessor"]))
    assert raw("GET", "auth/token/lookup-self", token=ok["client_token"]).status_code == 200
    assert ipaddress.ip_network(subnet)
