"""04 인증 메서드와 Identity: userpass, AppRole(pull, num_uses/ttl, wrapped, bound CIDR), entity/alias/group, identity_policies, 템플릿 정책, disable."""
import time

import hvac
import pytest

from conftest import client, mount_accessor, raw, unique, wait_for


@pytest.fixture(scope="module")
def kv(reg):
    return reg.mount("kv", prefix="04", options={"version": "2"})


@pytest.fixture(scope="module")
def userpass(reg):
    return reg.auth("userpass", prefix="04up")


@pytest.fixture(scope="module")
def approle(reg):
    return reg.auth("approle", prefix="04ar")


@pytest.fixture(scope="module")
def pol(reg, kv):
    return reg.policy(f'path "{kv}/data/app/*" {{ capabilities = ["read", "create", "update"] }}', prefix="04app")


def login_userpass(mount, user, pw, addr=None):
    c = client()
    return c.auth.userpass.login(username=user, password=pw, mount_point=mount)["auth"]


# ---------------------------------------------------------------- userpass

def test_userpass_login_is_unauthenticated_and_yields_token_policies(vault, reg, userpass, pol):
    vault.auth.userpass.create_or_update_user(username="alice", password="pw-alice", policies=[pol], mount_point=userpass)
    reg.add(lambda: vault.auth.userpass.delete_user("alice", mount_point=userpass))
    # 로그인은 토큰 없이. 응답은 auth 블록(토큰 + 정책 + entity_id)
    r = raw("POST", f"auth/{userpass}/login/alice", token=None, json={"password": "pw-alice"})
    assert r.status_code == 200
    auth = r.json()["auth"]
    assert auth["client_token"].startswith("hvs.") and sorted(auth["policies"]) == sorted(["default", pol])
    assert auth["token_policies"] == sorted(["default", pol]) and auth.get("identity_policies") is None
    assert auth["metadata"] == {"username": "alice"} and auth["entity_id"]
    assert auth["lease_duration"] == 768 * 3600 and auth["renewable"] is True
    d = vault.auth.token.lookup(auth["client_token"])["data"]
    assert d["path"] == f"auth/{userpass}/login/alice" and d["display_name"] == f"{userpass}-alice" and d["entity_id"] == auth["entity_id"]
    # 틀린 비밀번호
    r = raw("POST", f"auth/{userpass}/login/alice", token=None, json={"password": "nope"})
    assert r.status_code == 400 and "invalid username or password" in r.text
    # 없는 사용자도 같은 메시지 (사용자 존재 여부를 숨긴다)
    r = raw("POST", f"auth/{userpass}/login/nobody", token=None, json={"password": "x"})
    assert r.status_code == 400 and "invalid username or password" in r.text
    # 사용자 정보엔 비밀번호가 없다
    u = vault.auth.userpass.read_user("alice", mount_point=userpass)["data"]
    assert "password" not in u and u["token_policies"] == [pol]


def test_auth_mount_tune_caps_login_token_ttl(vault, reg, userpass, pol):
    vault.sys.tune_auth_method(path=userpass, default_lease_ttl="1h", max_lease_ttl="2h")
    reg.add(lambda: vault.sys.tune_auth_method(path=userpass, default_lease_ttl="0", max_lease_ttl="0"))
    auth = login_userpass(userpass, "alice", "pw-alice")
    assert auth["lease_duration"] == 3600
    # 사용자에 더 긴 token_ttl 을 줘도 max 에서 잘린다
    vault.auth.userpass.create_or_update_user(username="alice", password="pw-alice", policies=[pol], mount_point=userpass, token_ttl="10h")
    r = raw("POST", f"auth/{userpass}/login/alice", token=None, json={"password": "pw-alice"}).json()
    assert r["auth"]["lease_duration"] == 7200 and any("max_ttl" in w for w in r["warnings"])
    vault.auth.userpass.create_or_update_user(username="alice", password="pw-alice", policies=[pol], mount_point=userpass, token_ttl="0")


# ---------------------------------------------------------------- AppRole

def test_approle_pull_mode_role_id_fixed_secret_id_per_request(vault, reg, approle, pol):
    vault.auth.approle.create_or_update_approle("etl", token_policies=[pol], token_ttl="10m", secret_id_num_uses=2, secret_id_ttl="10m", mount_point=approle)
    reg.add(lambda: vault.auth.approle.delete_role("etl", mount_point=approle))
    role = vault.auth.approle.read_role("etl", mount_point=approle)["data"]
    assert role["bind_secret_id"] is True and role["secret_id_num_uses"] == 2 and role["token_type"] == "default"
    role_id = vault.auth.approle.read_role_id("etl", mount_point=approle)["data"]["role_id"]
    assert role_id == vault.auth.approle.read_role_id("etl", mount_point=approle)["data"]["role_id"]       # 고정
    s1 = vault.auth.approle.generate_secret_id("etl", metadata={"host": "worker-1"}, mount_point=approle)["data"]
    s2 = vault.auth.approle.generate_secret_id("etl", mount_point=approle)["data"]
    assert s1["secret_id"] != s2["secret_id"] and s1["secret_id_accessor"] and s1["secret_id_num_uses"] == 2 and s1["secret_id_ttl"] == 600
    # 로그인은 role_id + secret_id, 토큰 없이
    a = client().auth.approle.login(role_id=role_id, secret_id=s1["secret_id"], mount_point=approle)["auth"]
    assert sorted(a["policies"]) == sorted(["default", pol]) and a["lease_duration"] == 600
    assert a["metadata"]["role_name"] == "etl" and a["metadata"]["host"] == "worker-1"           # secret_id metadata 가 토큰에 실린다
    assert vault.auth.token.lookup(a["client_token"])["data"]["path"] == f"auth/{approle}/login"
    # secret_id 는 num_uses=2 라 두 번까지. 세 번째는 400
    client().auth.approle.login(role_id=role_id, secret_id=s1["secret_id"], mount_point=approle)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="invalid secret id|invalid role or secret ID"):
        client().auth.approle.login(role_id=role_id, secret_id=s1["secret_id"], mount_point=approle)
    # 다 쓴 secret_id 는 accessor 목록에서도 사라진다. s2 는 남아 있다
    accs = vault.auth.approle.list_secret_id_accessors("etl", mount_point=approle)["data"]["keys"]
    assert s1["secret_id_accessor"] not in accs and s2["secret_id_accessor"] in accs
    # accessor 로 조회(secret_id 값은 안 보임)/파기
    info = vault.auth.approle.read_secret_id_accessor("etl", s2["secret_id_accessor"], mount_point=approle)["data"]
    assert "secret_id" not in info and info["secret_id_num_uses"] == 2
    vault.auth.approle.destroy_secret_id_accessor("etl", s2["secret_id_accessor"], mount_point=approle)
    with pytest.raises(hvac.exceptions.InvalidRequest):
        client().auth.approle.login(role_id=role_id, secret_id=s2["secret_id"], mount_point=approle)
    # 틀린 role_id 도 같은 400
    with pytest.raises(hvac.exceptions.InvalidRequest, match="invalid role or secret ID"):
        client().auth.approle.login(role_id="bogus", secret_id=s2["secret_id"], mount_point=approle)


def test_approle_secret_id_ttl_and_wrapped_delivery(vault, reg, approle, pol):
    vault.auth.approle.create_or_update_approle("short", token_policies=[pol], secret_id_ttl="2s", mount_point=approle)
    reg.add(lambda: vault.auth.approle.delete_role("short", mount_point=approle))
    role_id = vault.auth.approle.read_role_id("short", mount_point=approle)["data"]["role_id"]
    sid = vault.auth.approle.generate_secret_id("short", mount_point=approle)["data"]["secret_id"]
    time.sleep(3)
    with pytest.raises(hvac.exceptions.InvalidRequest):
        client().auth.approle.login(role_id=role_id, secret_id=sid, mount_point=approle)
    # response wrapping: secret_id 를 1회용 wrapping 토큰에 담아 전달. 배포 도구는 secret_id 를 못 보고 앱만 unwrap 한다
    w = vault.auth.approle.generate_secret_id("short", mount_point=approle, wrap_ttl="60s")["wrap_info"]
    assert w["token"].startswith("hvs.") and w["ttl"] == 60 and w["creation_path"] == f"auth/{approle}/role/short/secret-id"
    # unwrap 은 wrapping 토큰 자체를 X-Vault-Token 으로 쓴다 (토큰 없이 body 에만 넣으면 403)
    with pytest.raises(hvac.exceptions.Forbidden):
        client().sys.unwrap(token=w["token"])
    unwrapped = client(token=w["token"]).sys.unwrap()["data"]
    assert "secret_id" in unwrapped
    with pytest.raises(hvac.exceptions.InvalidRequest, match="wrapping token is not valid or does not exist"):   # 1회용 → 누가 먼저 열었는지 들킨다 (06장)
        client(token=w["token"]).sys.unwrap()


def test_approle_secret_id_bound_cidrs(vault, reg, approle, pol):
    vault.auth.approle.create_or_update_approle("cidr", token_policies=[pol], secret_id_bound_cidrs=["192.0.2.0/24"], mount_point=approle)
    reg.add(lambda: vault.auth.approle.delete_role("cidr", mount_point=approle))
    role_id = vault.auth.approle.read_role_id("cidr", mount_point=approle)["data"]["role_id"]
    sid = vault.auth.approle.generate_secret_id("cidr", mount_point=approle)["data"]["secret_id"]
    with pytest.raises(hvac.exceptions.InvalidRequest, match='source address "172\\.[0-9.]+" unauthorized by CIDR restrictions on the role'):
        client().auth.approle.login(role_id=role_id, secret_id=sid, mount_point=approle)
    # secret_id 생성 시 cidr_list 는 role 의 bound 안쪽이어야 한다 (이것도 500 으로 온다)
    with pytest.raises(hvac.exceptions.InternalServerError, match="failed to verify subset relationship between CIDR blocks"):
        vault.auth.approle.generate_secret_id("cidr", cidr_list=["10.0.0.0/8"], mount_point=approle)


def test_approle_custom_role_id_and_bind_secret_id_false(vault, reg, approle, pol):
    vault.auth.approle.create_or_update_approle("open", token_policies=[pol], bind_secret_id=False, secret_id_bound_cidrs=["0.0.0.0/0"], mount_point=approle)
    reg.add(lambda: vault.auth.approle.delete_role("open", mount_point=approle))
    vault.auth.approle.update_role_id("open", role_id="learn-open-role-id", mount_point=approle)
    # bind_secret_id=false 면 role_id 만으로 로그인 (CIDR 같은 다른 제약이 하나는 있어야 한다)
    a = client().auth.approle.login(role_id="learn-open-role-id", mount_point=approle)["auth"]
    assert pol in a["policies"]
    # 제약이 하나도 없으면 거부되는데 400 이 아니라 500 으로 온다
    with pytest.raises(hvac.exceptions.InternalServerError, match="at least one constraint should be enabled on the role"):
        vault.auth.approle.create_or_update_approle("none", token_policies=[pol], bind_secret_id=False, mount_point=approle)


# ---------------------------------------------------------------- Identity: entity / alias / group

def test_login_creates_entity_and_same_user_reuses_it(vault, userpass):
    a1 = login_userpass(userpass, "alice", "pw-alice")
    a2 = login_userpass(userpass, "alice", "pw-alice")
    assert a1["entity_id"] == a2["entity_id"]
    e = vault.secrets.identity.read_entity(entity_id=a1["entity_id"])["data"]
    assert e["name"].startswith("entity_")                                 # 자동 생성 이름
    assert len(e["aliases"]) == 1
    al = e["aliases"][0]
    assert al["name"] == "alice" and al["mount_accessor"] == mount_accessor(vault, userpass) and al["mount_type"] == "userpass"


def test_two_auth_methods_one_entity_identity_policies(vault, reg, userpass, approle, kv):
    # 사람(userpass bob) 과 그 사람의 앱(AppRole bob-app) 을 한 entity 로 묶는다
    vault.auth.userpass.create_or_update_user(username="bob", password="pw-bob", mount_point=userpass)
    reg.add(lambda: vault.auth.userpass.delete_user("bob", mount_point=userpass))
    vault.auth.approle.create_or_update_approle("bob-app", token_policies=[], mount_point=approle)
    reg.add(lambda: vault.auth.approle.delete_role("bob-app", mount_point=approle))
    role_id = vault.auth.approle.read_role_id("bob-app", mount_point=approle)["data"]["role_id"]

    ent_pol = reg.policy(f'path "{kv}/data/bob/*" {{ capabilities = ["read"] }}', prefix="04ent")
    ent = vault.secrets.identity.create_or_update_entity(name=unique("bob"), policies=[ent_pol], metadata={"team": "data"})["data"]
    reg.add(lambda: vault.secrets.identity.delete_entity(entity_id=ent["id"]))
    for name, mount in (("bob", userpass), (role_id, approle)):          # approle alias 이름은 role_id
        vault.secrets.identity.create_or_update_entity_alias(name=name, canonical_id=ent["id"], mount_accessor=mount_accessor(vault, mount))

    a_user = login_userpass(userpass, "bob", "pw-bob")
    sid = vault.auth.approle.generate_secret_id("bob-app", mount_point=approle)["data"]["secret_id"]
    a_app = client().auth.approle.login(role_id=role_id, secret_id=sid, mount_point=approle)["auth"]
    assert a_user["entity_id"] == ent["id"] == a_app["entity_id"]
    # entity 정책은 identity_policies 로, 인증 메서드의 정책은 token_policies 로 따로 실리고 policies 는 합집합
    for a in (a_user, a_app):
        assert a["token_policies"] == ["default"] and a["identity_policies"] == [ent_pol]
        assert sorted(a["policies"]) == sorted(["default", ent_pol])
    vault.secrets.kv.v2.create_or_update_secret(path="bob/x", secret={"v": "1"}, mount_point=kv)
    assert client(token=a_app["client_token"]).secrets.kv.v2.read_secret_version(path="bob/x", mount_point=kv, raise_on_deleted_version=True)["data"]["data"] == {"v": "1"}
    # entity 정책을 바꾸면 이미 발급된 토큰에도 즉시 반영된다 (토큰에 복사된 게 아니라 평가 때 조회)
    vault.secrets.identity.update_entity(entity_id=ent["id"], name=ent["name"], policies=[], metadata={"team": "data"})
    with pytest.raises(hvac.exceptions.Forbidden):
        client(token=a_app["client_token"]).secrets.kv.v2.read_secret_version(path="bob/x", mount_point=kv, raise_on_deleted_version=True)
    vault.secrets.identity.update_entity(entity_id=ent["id"], name=ent["name"], policies=[ent_pol], metadata={"team": "data"})


def test_group_policies_and_templated_policy(vault, reg, userpass, kv):
    ent_id = login_userpass(userpass, "bob", "pw-bob")["entity_id"]
    ent = vault.secrets.identity.read_entity(entity_id=ent_id)["data"]
    # 템플릿 정책: entity 이름/metadata 로 경로가 정해진다. 그룹에 걸어 멤버 모두에게
    tpl = reg.policy(f'''
path "{kv}/data/users/{{{{identity.entity.name}}}}/*" {{ capabilities = ["create", "read", "update"] }}
path "{kv}/data/teams/{{{{identity.entity.metadata.team}}}}/*" {{ capabilities = ["read"] }}
''', prefix="04tpl")
    g = vault.secrets.identity.create_or_update_group(name=unique("grp"), policies=[tpl], member_entity_ids=[ent_id], metadata={"kind": "internal"})["data"]
    reg.add(lambda: vault.secrets.identity.delete_group(group_id=g["id"]))
    a = login_userpass(userpass, "bob", "pw-bob")
    assert sorted(a["identity_policies"]) == sorted(set(ent["policies"]) | {tpl})
    c = client(token=a["client_token"])
    c.secrets.kv.v2.create_or_update_secret(path=f"users/{ent['name']}/note", secret={"v": "mine"}, mount_point=kv)
    with pytest.raises(hvac.exceptions.Forbidden):
        c.secrets.kv.v2.create_or_update_secret(path="users/someone-else/note", secret={"v": "x"}, mount_point=kv)
    vault.secrets.kv.v2.create_or_update_secret(path="teams/data/shared", secret={"v": "team"}, mount_point=kv)
    assert c.secrets.kv.v2.read_secret_version(path="teams/data/shared", mount_point=kv, raise_on_deleted_version=True)["data"]["data"] == {"v": "team"}
    # 그룹 멤버십도 토큰에 복사되지 않는다: 그룹에서 빼면 기존 토큰이 즉시 권한을 잃는다
    vault.secrets.identity.update_group(group_id=g["id"], name=g["name"], policies=[tpl], member_entity_ids=[])
    with pytest.raises(hvac.exceptions.Forbidden):
        c.secrets.kv.v2.read_secret_version(path="teams/data/shared", mount_point=kv, raise_on_deleted_version=True)
    # 토큰의 lookup 엔 identity_policies 가 그때그때 계산돼 들어온다
    d = vault.auth.token.lookup(a["client_token"])["data"]
    assert tpl not in d.get("identity_policies", []) and d["policies"] == ["default"]


def test_disabled_entity_blocks_login_and_existing_tokens(vault, reg, userpass):
    a = login_userpass(userpass, "bob", "pw-bob")
    c = client(token=a["client_token"])
    assert c.auth.token.lookup_self()["data"]["entity_id"] == a["entity_id"]
    ent = vault.secrets.identity.read_entity(entity_id=a["entity_id"])["data"]
    vault.secrets.identity.update_entity(entity_id=ent["id"], name=ent["name"], disabled=True, policies=ent["policies"], metadata=ent["metadata"])
    try:
        # 로그인도, 기존 토큰도 403 permission denied (이유는 알려주지 않는다)
        with pytest.raises(hvac.exceptions.Forbidden, match="permission denied"):
            client().auth.userpass.login(username="bob", password="pw-bob", mount_point=userpass)
        with pytest.raises(hvac.exceptions.Forbidden, match="permission denied"):
            c.auth.token.lookup_self()
    finally:
        vault.secrets.identity.update_entity(entity_id=ent["id"], name=ent["name"], disabled=False, policies=ent["policies"], metadata=ent["metadata"])
    assert c.auth.token.lookup_self()["data"]["entity_id"] == a["entity_id"]      # 다시 켜면 그 토큰도 살아난다
    # entity 삭제 → 그 entity 의 토큰 전부 폐기
    tmp = vault.secrets.identity.create_or_update_entity(name=unique("tmp"))["data"]
    vault.secrets.identity.create_or_update_entity_alias(name="alice", canonical_id=tmp["id"], mount_accessor=mount_accessor(vault, userpass))
    # alice 의 자동 entity alias 는 새 entity 로 옮겨졌다
    a2 = login_userpass(userpass, "alice", "pw-alice")
    assert a2["entity_id"] == tmp["id"]
    vault.secrets.identity.delete_entity(entity_id=tmp["id"])
    wait_for(lambda: raw("GET", "auth/token/lookup-self", token=a2["client_token"]).status_code == 403, timeout=5, what="entity 삭제 → 토큰 폐기")


def test_disabling_auth_method_revokes_its_tokens(vault, reg, pol):
    m = reg.auth("userpass", prefix="04tmp")
    vault.auth.userpass.create_or_update_user(username="carol", password="pw", policies=[pol], mount_point=m)
    a = login_userpass(m, "carol", "pw")
    assert raw("GET", "auth/token/lookup-self", token=a["client_token"]).status_code == 200
    vault.sys.disable_auth_method(path=m)
    reg._cleanups.pop()          # 이미 지웠으니 레지스트리의 disable 은 뺀다
    assert raw("GET", "auth/token/lookup-self", token=a["client_token"]).status_code == 403
