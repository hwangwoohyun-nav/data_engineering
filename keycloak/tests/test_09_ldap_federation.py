"""09. User Federation: LDAP.

`docker compose --profile ldap up -d --wait` 의 OpenLDAP(127.0.0.1:13990, 컨테이너 안 ldap://openldap:389, dc=learn,dc=local,
사용자 alice/bob/carol/dave(learn-user-pw0), 그룹 ou=groups 의 groupOfNames data-eng/analysts/admins) 가 없으면 skip.

- LDAP provider 는 realm 의 component(providerType UserStorageProvider, providerId ldap). 만들면 기본 매퍼(username→uid, email→mail, first name→cn(vendor other!), last name→sn, 생성/수정일) 가 같이 생긴다.
- importEnabled=true(기본): 사용자를 처음 조회/로그인할 때 DB 로 import(user_entity.federation_link). full/changed sync 로 일괄. 비밀번호는 LDAP 에서 검증하고 DB 엔 없다.
- importEnabled=false: DB 에 행이 없고 id 가 `f:<component>:<uid>` 형태. 로그인은 된다.
- editMode: READ_ONLY(KC 에서 수정 400 read-only), WRITABLE(수정/비밀번호/신규 사용자가 LDAP 로 간다. 비밀번호는 평문으로 전달되고 slapd 가 해시 안 하면 평문 저장),
  UNSYNCED(KC 로컬 사본만 바뀌고 LDAP 는 그대로; 로컬 비밀번호가 LDAP 비밀번호를 가린다).
- 매퍼: group-ldap-mapper(ou=groups → KC 그룹 + 멤버십), role-ldap-mapper(→ realm 역할), user-attribute-ldap-mapper(title).
- LDAP 다운: import 된 사용자 조회는 DB 로 되고, LDAP 비밀번호 로그인은 연결 타임아웃 뒤 실패, 로컬 비밀번호(UNSYNCED) 는 된다.
"""
import contextlib
import json
import socket
import subprocess
import time

import jwt
import ldap3
import pytest
import requests

from conftest import create_client, create_user, psql, token_url, wait_for

LDAP_HOST_PORT = ("127.0.0.1", 13990)
LDAP_URL = "ldap://openldap:389"
BASE_DN = "dc=learn,dc=local"
ADMIN_DN = f"cn=admin,{BASE_DN}"
ADMIN_PW = "learn-ldap-pw0"
USER_PW = "learn-user-pw0"
MAPPER_TYPE = "org.keycloak.storage.ldap.mappers.LDAPStorageMapper"


def dec(token):
    return jwt.decode(token, options={"verify_signature": False})


def ldap_conn():
    return ldap3.Connection(ldap3.Server(f"ldap://{LDAP_HOST_PORT[0]}:{LDAP_HOST_PORT[1]}"), ADMIN_DN, ADMIN_PW, auto_bind=True)


def ldap_up():
    try:
        with socket.create_connection(LDAP_HOST_PORT, timeout=2):
            return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(not ldap_up(), reason="OpenLDAP(--profile ldap, 127.0.0.1:13990) 없음")


@pytest.fixture(scope="module", autouse=True)
def restore_ldap():
    yield
    if ldap_up():
        c = ldap_conn()
        c.modify(f"uid=alice,ou=people,{BASE_DN}", {"title": [(ldap3.MODIFY_REPLACE, ["Data Engineer"])], "mail": [(ldap3.MODIFY_REPLACE, ["alice@learn.local"])]})
        c.modify(f"uid=carol,ou=people,{BASE_DN}", {"cn": [(ldap3.MODIFY_REPLACE, ["Carol Park"])], "userPassword": [(ldap3.MODIFY_REPLACE, [USER_PW])]})
        c.search(f"ou=people,{BASE_DN}", "(uid=eve)")
        for e in c.entries:
            c.delete(e.entry_dn)


@pytest.fixture(scope="module")
def app(kc, admin, realm):
    admin.update_realm(realm, {"eventsEnabled": True, "enabledEventTypes": []})
    return create_client(kc, "app", public=True)[0]


def provider_rep(admin, realm, edit="READ_ONLY", imp="true", **extra):
    cfg = {"enabled": "true", "vendor": "other", "connectionUrl": LDAP_URL, "bindDn": ADMIN_DN, "bindCredential": ADMIN_PW, "authType": "simple", "usersDn": f"ou=people,{BASE_DN}",
           "usernameLDAPAttribute": "uid", "rdnLDAPAttribute": "uid", "uuidLDAPAttribute": "entryUUID", "userObjectClasses": "inetOrgPerson, posixAccount", "editMode": edit, "importEnabled": imp,
           "syncRegistrations": "false", "searchScope": "1", "pagination": "false", "batchSizeForSync": "1000", "fullSyncPeriod": "-1", "changedSyncPeriod": "-1", "cachePolicy": "DEFAULT",
           "useTruststoreSpi": "never", "connectionPooling": "false", "trustEmail": "true"} | extra
    return {"name": "ldap", "providerId": "ldap", "providerType": "org.keycloak.storage.UserStorageProvider", "parentId": admin.get_realm(realm)["id"], "config": {k: [v] for k, v in cfg.items()}}


@contextlib.contextmanager
def provider(admin, kc, realm, **kw):
    """테스트가 실패해도 provider 를 지운다 (남으면 다음 provider 와 같은 사용자가 겹쳐 409/f: id 가 섞인다)."""
    cmp_id = kc.create_component(provider_rep(admin, realm, **kw))
    try:
        yield cmp_id
    finally:
        kc.delete_component(cmp_id)


def mapper(parent, name, provider_id, **cfg):
    return {"name": name, "providerId": provider_id, "providerType": MAPPER_TYPE, "parentId": parent, "config": {k: [v] for k, v in cfg.items()}}


def login(realm, app, username, password):
    return requests.post(token_url(realm), data={"grant_type": "password", "client_id": app, "username": username, "password": password}, timeout=60)


def db_users(realm):
    return sorted(r[0] for r in psql(f"select username from user_entity where realm_id = (select id from realm where name = '{realm}')"))


def test_connection_test_and_provider_with_import(admin, kc, realm, app):
    post = lambda body: kc.connection.raw_post(f"admin/realms/{realm}/testLDAPConnection", data=json.dumps({"connectionUrl": LDAP_URL, "bindDn": ADMIN_DN, "bindCredential": ADMIN_PW, "useTruststoreSpi": "never", "authType": "simple"} | body))  # noqa: E731
    assert post({"action": "testConnection"}).status_code == 204 and post({"action": "testAuthentication"}).status_code == 204
    r = post({"action": "testAuthentication", "bindCredential": "bad"})
    assert (r.status_code, r.json()["errorMessage"]) == (400, "AuthenticationFailure")
    cmp_id = kc.create_component(provider_rep(admin, realm))
    assert sorted((m["name"], m["config"].get("ldap.attribute", [None])[0]) for m in kc.get_components({"parent": cmp_id, "type": MAPPER_TYPE})) == \
        [("Kerberos principal attribute mapper", None), ("creation date", "createTimestamp"), ("email", "mail"), ("first name", "cn"), ("last name", "sn"), ("modify date", "modifyTimestamp"), ("username", "uid")]  # vendor other: first name ↔ cn
    assert db_users(realm) == []
    assert sorted(u["username"] for u in kc.get_users({})) == ["alice", "bob", "carol", "dave"]  # 조회가 LDAP 로 가고
    assert db_users(realm) == ["alice", "bob", "carol", "dave"]  # 조회한 사용자는 바로 import 된다
    assert psql(f"select count(*) from user_entity where realm_id = (select id from realm where name = '{realm}') and federation_link = '{cmp_id}'") == [["4"]]
    alice = kc.get_users({"username": "alice"})[0]
    assert alice["federationLink"] == cmp_id and alice["email"] == "alice@learn.local" and alice["firstName"] == "Alice Kim" and alice["lastName"] == "Kim"  # firstName 에 cn 전체
    assert set(alice["attributes"]) == {"LDAP_ENTRY_DN", "LDAP_ID", "createTimestamp", "modifyTimestamp"} and alice["attributes"]["LDAP_ENTRY_DN"] == [f"uid=alice,ou=people,{BASE_DN}"]
    r = kc.connection.raw_post(f"admin/realms/{realm}/user-storage/{cmp_id}/sync?action=triggerFullSync", data={})
    assert r.json() == {"ignored": False, "added": 0, "updated": 4, "removed": 0, "failed": 0, "status": "0 imported users, 4 updated users"}
    assert login(realm, app, "alice", USER_PW).status_code == 200 and login(realm, app, "alice", "wrong").json()["error_description"] == "Invalid user credentials"
    assert [c["type"] for c in kc.get_credentials(alice["id"])] == ["password"]  # 목록엔 보이지만 LDAP 가 검증한다
    assert psql(f"select count(*) from credential where user_id = '{alice['id']}'") == [["0"]]  # DB 엔 없다
    pytest.cmp_id = cmp_id


def test_read_only_edit_mode_and_changed_sync(kc, realm):
    alice = kc.get_users({"username": "alice"})[0]
    r = kc.connection.raw_put(f"admin/realms/{realm}/users/{alice['id']}", data=json.dumps(alice | {"firstName": "Alicia"}))
    assert (r.status_code, r.json()["errorMessage"]) == (400, "error-user-attribute-read-only")
    r = kc.connection.raw_put(f"admin/realms/{realm}/users/{alice['id']}/reset-password", data=json.dumps({"type": "password", "value": "x", "temporary": False}))
    assert (r.status_code, r.json()["error"]) == (400, "Can't reset password as account is read only")
    c = ldap_conn()
    assert c.modify(f"uid=alice,ou=people,{BASE_DN}", {"mail": [(ldap3.MODIFY_REPLACE, ["alice.kim@learn.local"])], "title": [(ldap3.MODIFY_REPLACE, ["Principal Engineer"])]})
    assert kc.get_user(alice["id"])["email"] == "alice@learn.local"  # import 사본은 LDAP 변경을 모른다
    r = kc.connection.raw_post(f"admin/realms/{realm}/user-storage/{pytest.cmp_id}/sync?action=triggerChangedUsersSync", data={})
    assert r.json()["updated"] == 1 and kc.get_user(alice["id"])["email"] == "alice.kim@learn.local"  # modifyTimestamp 기준 변경분만


def test_group_role_attribute_mappers(kc, realm, app):
    cmp_id = pytest.cmp_id
    alice = kc.get_users({"username": "alice"})[0]["id"]
    gm = kc.create_component(mapper(cmp_id, "groups", "group-ldap-mapper", **{"groups.dn": f"ou=groups,{BASE_DN}", "group.name.ldap.attribute": "cn", "group.object.classes": "groupOfNames", "membership.ldap.attribute": "member", "membership.attribute.type": "DN",
                                                                             "membership.user.ldap.attribute": "uid", "mode": "READ_ONLY", "user.roles.retrieve.strategy": "LOAD_GROUPS_BY_MEMBER_ATTRIBUTE", "groups.path": "/", "preserve.group.inheritance": "false", "ignore.missing.groups": "false", "drop.non.existing.groups.during.sync": "false", "memberof.ldap.attribute": "memberOf"}))
    r = kc.connection.raw_post(f"admin/realms/{realm}/user-storage/{cmp_id}/mappers/{gm}/sync?direction=fedToKeycloak", data={})
    assert r.json()["added"] == 3 and sorted(g["name"] for g in kc.get_groups()) == ["admins", "analysts", "data-eng"]
    assert sorted(g["name"] for g in kc.get_user_groups(alice)) == ["admins", "data-eng"]
    rm = kc.create_component(mapper(cmp_id, "roles", "role-ldap-mapper", **{"roles.dn": f"ou=groups,{BASE_DN}", "role.name.ldap.attribute": "cn", "role.object.classes": "groupOfNames", "membership.ldap.attribute": "member", "membership.attribute.type": "DN",
                                                                            "membership.user.ldap.attribute": "uid", "mode": "READ_ONLY", "user.roles.retrieve.strategy": "LOAD_ROLES_BY_MEMBER_ATTRIBUTE", "use.realm.roles.mapping": "true"}))
    r = kc.connection.raw_post(f"admin/realms/{realm}/user-storage/{cmp_id}/mappers/{rm}/sync?direction=fedToKeycloak", data={})
    assert r.json()["status"] == "3 imported roles, 0 roles already exists in Keycloak"
    kc.create_component(mapper(cmp_id, "title", "user-attribute-ldap-mapper", **{"user.model.attribute": "title", "ldap.attribute": "title", "read.only": "true", "always.read.value.from.ldap": "true", "is.mandatory.in.ldap": "false"}))
    tok = dec(login(realm, app, "alice", USER_PW).json()["access_token"])
    assert {"admins", "data-eng"} <= set(tok["realm_access"]["roles"]) and "analysts" not in tok["realm_access"]["roles"]
    assert kc.get_user(alice)["attributes"]["title"] == ["Principal Engineer"]  # always.read.value.from.ldap: 조회 때 LDAP 에서
    r = kc.connection.raw_put(f"admin/realms/{realm}/users/{alice}/groups/{kc.get_groups({'search': 'analysts'})[0]['id']}", data="{}")
    assert r.status_code == 204 and "analysts" in {g["name"] for g in kc.get_user_groups(alice)}  # READ_ONLY 매퍼라도 KC 쪽 추가는 된다 (LDAP member 는 안 바뀐다)
    c = ldap_conn()
    c.search(f"cn=analysts,ou=groups,{BASE_DN}", "(objectClass=*)", attributes=["member"])
    assert f"uid=alice,ou=people,{BASE_DN}" not in c.entries[0].member.values
    r = kc.connection.raw_delete(f"admin/realms/{realm}/users/{alice}/groups/{kc.get_groups({'search': 'admins'})[0]['id']}")
    assert (r.status_code, r.json()["error"]) == (400, "Not possible to delete LDAP group mappings as mapper mode is READ_ONLY")  # LDAP 에서 온 멤버십은 못 뺀다


def test_import_disabled(admin, kc, realm, app):
    kc.delete_component(pytest.cmp_id)
    assert kc.get_users({}) == [] and db_users(realm) == []  # provider 를 지우면 import 된 사용자도 사라진다
    with provider(admin, kc, realm, imp="false") as cmp_id:
        bob = kc.get_users({"username": "bob"})[0]
        assert bob["id"].startswith(f"f:{cmp_id}:") and db_users(realm) == []  # DB 행 없이 federated id
        assert login(realm, app, "bob", USER_PW).status_code == 200 and db_users(realm) == []
        assert kc.get_user(bob["id"])["username"] == "bob" and len(kc.get_sessions(bob["id"])) == 1  # 세션은 DB 에 남는다
        r = kc.connection.raw_post(f"admin/realms/{realm}/user-storage/{cmp_id}/sync?action=triggerFullSync", data={})
        assert r.json()["status"] == "4 imported users, 0 updated users" and db_users(realm) == []  # 상태는 "imported" 라지만 DB 엔 안 남는다
    assert kc.get_users({"username": "bob"}) == []


def test_writable_edit_mode(admin, kc, realm, app):
  with provider(admin, kc, realm, edit="WRITABLE", syncRegistrations="true", userObjectClasses="inetOrgPerson") as cmp_id:  # posixAccount 는 uidNumber 등이 MUST 라 신규 생성이 65 schema violation
    carol = kc.get_users({"username": "carol"})[0]
    assert kc.connection.raw_put(f"admin/realms/{realm}/users/{carol['id']}", data=json.dumps(carol | {"firstName": "Caroline"})).status_code == 204
    c = ldap_conn()
    c.search(f"uid=carol,ou=people,{BASE_DN}", "(objectClass=*)", attributes=["cn", "givenName"])
    assert (c.entries[0].cn.value, c.entries[0].givenName.value) == ("Caroline", "Carol")  # first name 매퍼가 cn 에 쓴다 (givenName 아님)
    kc.set_user_password(carol["id"], "carol-new-pw", temporary=False)
    c.search(f"uid=carol,ou=people,{BASE_DN}", "(objectClass=*)", attributes=["userPassword"])
    assert c.entries[0].userPassword.value == b"carol-new-pw"  # 평문으로 전달·저장된다 (slapd ppolicy hash 없음)
    assert ldap3.Connection(ldap3.Server(f"ldap://{LDAP_HOST_PORT[0]}:{LDAP_HOST_PORT[1]}"), f"uid=carol,ou=people,{BASE_DN}", "carol-new-pw", auto_bind=True).bound
    assert psql(f"select count(*) from credential where user_id = '{carol['id']}'") == [["0"]]
    eve = create_user(kc, "eve", password="eve-pw", email="eve@learn.local", firstName="Eve", lastName="New")
    c.search(f"ou=people,{BASE_DN}", "(uid=eve)", attributes=["objectClass", "mail", "cn", "sn"])
    assert [(e.entry_dn, e.objectClass.values, e.mail.value, e.cn.value, e.sn.value) for e in c.entries] == [(f"uid=eve,ou=people,{BASE_DN}", ["inetOrgPerson"], "eve@learn.local", "Eve", "New")]  # syncRegistrations: KC 에서 만든 사용자가 LDAP 에
    assert kc.get_user(eve)["federationLink"] == cmp_id and login(realm, app, "eve", "eve-pw").status_code == 200
    kc.delete_user(eve)
    c.search(f"ou=people,{BASE_DN}", "(uid=eve)")
    assert c.entries == []  # 삭제도 LDAP 로


def test_unsynced_edit_mode_and_ldap_down(admin, kc, realm, app, server):
  with provider(admin, kc, realm, edit="UNSYNCED"):
    dave = kc.get_users({"username": "dave"})[0]
    assert kc.connection.raw_put(f"admin/realms/{realm}/users/{dave['id']}", data=json.dumps(dave | {"firstName": "David"})).status_code == 204
    kc.set_user_password(dave["id"], "dave-local", temporary=False)
    c = ldap_conn()
    c.search(f"uid=dave,ou=people,{BASE_DN}", "(objectClass=*)", attributes=["cn"])
    assert kc.get_user(dave["id"])["firstName"] == "David" and c.entries[0].cn.value == "Dave Choi"  # 로컬 사본만
    assert [x["type"] for x in kc.get_credentials(dave["id"])] == ["password", "password"]  # LDAP 표시용 + 로컬
    assert psql(f"select count(*) from credential where user_id = '{dave['id']}'") == [["1"]]
    assert login(realm, app, "dave", "dave-local").status_code == 200 and login(realm, app, "dave", USER_PW).status_code == 400  # 로컬 비밀번호가 LDAP 비밀번호를 가린다
    assert login(realm, app, "alice", USER_PW).status_code == 200
    subprocess.run(["docker", "stop", "learn-keycloak-ldap"], check=True, capture_output=True, timeout=60)
    try:
        t0 = time.time()
        assert login(realm, app, "dave", "dave-local").status_code == 200 and time.time() - t0 < 2  # 로컬 비밀번호는 LDAP 없이
        t0 = time.time()
        r = login(realm, app, "alice", USER_PW)
        assert (r.status_code, r.json()["error"]) == (500, "unknown_error") and time.time() - t0 > 3  # 연결 타임아웃(5초) 뒤 StorageUnavailableException
        log = subprocess.run(["docker", "logs", "--since", "30s", "learn-keycloak"], capture_output=True, text=True, timeout=60)
        assert "StorageUnavailableException: LDAP server is unavailable for provider [ldap]" in log.stdout + log.stderr
        assert kc.get_user(dave["id"])["username"] == "dave"  # import 된 사용자 조회는 DB 로
        assert kc.get_users({"username": "zzz"}) == []  # 오류 대신 빈 결과
    finally:
        subprocess.run(["docker", "start", "learn-keycloak-ldap"], check=True, capture_output=True, timeout=60)
        wait_for(ldap_up, timeout=60, what="ldap up")
    wait_for(lambda: login(realm, app, "alice", USER_PW).status_code == 200, timeout=60, what="ldap login back")


def test_cache_policy_and_always_read_from_ldap(admin, kc, realm):
    c = ldap_conn()
    try:
        for policy, after_modify in (("DEFAULT", "bob@learn.local"), ("NO_CACHE", "bob.lee@learn.local")):
            with provider(admin, kc, realm, imp="false", cachePolicy=policy):
                bob = kc.get_users({"username": "bob"})[0]
                assert kc.get_user(bob["id"])["email"] == "bob@learn.local"
                c.modify(f"uid=bob,ou=people,{BASE_DN}", {"mail": [(ldap3.MODIFY_REPLACE, ["bob.lee@learn.local"])]})
                assert kc.get_user(bob["id"])["email"] == after_modify  # import 를 꺼도 DEFAULT 캐시는 사용자 캐시에 남는다
                assert kc.connection.raw_post(f"admin/realms/{realm}/clear-user-cache", data={}).status_code == 204
                assert kc.get_user(bob["id"])["email"] == "bob.lee@learn.local"
                c.modify(f"uid=bob,ou=people,{BASE_DN}", {"mail": [(ldap3.MODIFY_REPLACE, ["bob@learn.local"])]})
        with provider(admin, kc, realm) as cmp_id:
            bob = kc.get_users({"username": "bob"})[0]
            c.modify(f"uid=bob,ou=people,{BASE_DN}", {"mail": [(ldap3.MODIFY_REPLACE, ["bob.lee@learn.local"])]})
            kc.connection.raw_post(f"admin/realms/{realm}/clear-user-cache", data={})
            assert kc.get_user(bob["id"])["email"] == "bob@learn.local"  # import 된 사본은 캐시를 지워도 DB 값 (sync 가 필요)
            m = next(m for m in kc.get_components({"parent": cmp_id, "type": MAPPER_TYPE}) if m["name"] == "email")
            assert m["config"]["always.read.value.from.ldap"] == ["false"]
            m["config"]["always.read.value.from.ldap"] = ["true"]
            kc.update_component(m["id"], m)
            kc.connection.raw_post(f"admin/realms/{realm}/clear-user-cache", data={})
            assert kc.get_user(bob["id"])["email"] == "bob.lee@learn.local"  # 매퍼가 조회 때마다 LDAP 를 읽는다
    finally:
        c.modify(f"uid=bob,ou=people,{BASE_DN}", {"mail": [(ldap3.MODIFY_REPLACE, ["bob@learn.local"])]})
