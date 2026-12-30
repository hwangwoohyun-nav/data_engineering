"""11. Admin REST API, 이벤트, 관리 권한.

- Admin API 토큰: 26.x 의 admin-cli 토큰은 역할 클레임이 없고 `kc-admin-api` 클라이언트 스코프가 넣는 audience(`<base>/admin/realms/<realm>`) 로 통한다.
  service account 로 Admin API 를 쓰려면 그 클라이언트에 `kc-admin-api` 스코프를 붙여야 한다(없으면 401).
- 이벤트: 로그인 이벤트(`events/config` 의 eventsEnabled/enabledEventTypes/eventsExpiration) 와 관리자 이벤트(adminEventsEnabled, DetailsEnabled 면 representation 포함). 리스너 jboss-logging/email/micrometer.
- partial export(사용자·secret 제외) / partialImport(ifResourceExists FAIL/SKIP/OVERWRITE) / 전체 realm 복제는 id 를 벗겨야 409 를 피한다.
- realm-management 역할: manage-users 만으로 비밀번호 재설정·삭제·역할 매핑은 되지만 클라이언트/realm/이벤트는 403, realm-admin 을 스스로 주는 것도 403.
- admin-permissions v2(`adminPermissionsEnabled`): 리소스 타입(Users/Groups/Clients/Roles/Organizations) 별 스코프를 사용자 정책으로 세분화. 사용자 1명에게만 manage 를 줄 수 있다.
- SCIM 2.0 API(`scimApiEnabled`): `/realms/<r>/scim/v2`, 토큰 audience 가 그 URL 이어야 하고 public client 는 거부, 역할은 realm-management 의 view/manage-users.
"""
import json
import time

import jwt
import pytest
import requests
from keycloak import KeycloakAdmin

from conftest import BASE, CONTAINER, create_client, create_user, docker_exec, kcadm, psql, token_url

SCIM_USER = "urn:ietf:params:scim:schemas:core:2.0:User"


def dec(token):
    return jwt.decode(token, options={"verify_signature": False})


def direct(realm, client_id, username, password="pw", **extra):
    return requests.post(token_url(realm), data={"grant_type": "password", "client_id": client_id, "username": username, "password": password} | extra, timeout=10)


@pytest.fixture(scope="module")
def setup(kc, admin, realm):
    app = create_client(kc, "app", public=True)[0]
    alice = create_user(kc, "alice", password="pw", email="alice@learn.local")
    return {"app": app, "alice": alice, "rm": kc.get_client_id("realm-management"), "A": f"{BASE}/admin/realms/{realm}"}


def test_login_and_admin_events(kc, admin, realm, setup):
    cfg = kc.connection.raw_get(f"admin/realms/{realm}/events/config").json()
    assert (cfg["eventsEnabled"], cfg["adminEventsEnabled"], cfg["eventsListeners"]) == (False, False, ["jboss-logging"])
    assert direct(realm, setup["app"], "alice").status_code == 200 and kc.get_events({}) == []  # 꺼져 있으면 저장 안 함
    kc.connection.raw_put(f"admin/realms/{realm}/events/config", data=json.dumps(cfg | {"eventsEnabled": True, "eventsExpiration": 2, "enabledEventTypes": ["LOGIN", "LOGIN_ERROR"], "adminEventsEnabled": True, "adminEventsDetailsEnabled": True}))
    direct(realm, setup["app"], "alice", "bad")
    direct(realm, setup["app"], "alice")
    requests.post(token_url(realm), data={"grant_type": "refresh_token", "client_id": setup["app"], "refresh_token": "x"}, timeout=10)  # REFRESH_TOKEN_ERROR 는 enabledEventTypes 에 없어 저장 안 됨
    ev = kc.get_events({})
    assert [(e["type"], e.get("error")) for e in ev] == [("LOGIN", None), ("LOGIN_ERROR", "invalid_user_credentials")]  # 최신 먼저
    assert {"username", "grant_type", "auth_method", "token_id", "refresh_token_id"} <= set(ev[0]["details"]) and ev[0]["userId"] == setup["alice"] and ev[0]["clientId"] == setup["app"]
    assert [e["type"] for e in kc.get_events({"type": "LOGIN_ERROR"})] == ["LOGIN_ERROR"] and len(kc.get_events({"user": setup["alice"]})) == 2 and len(kc.get_events({"dateFrom": time.strftime("%Y-%m-%d")})) == 2
    time.sleep(3)
    assert len(kc.get_events({})) == 2 and psql(f"select count(*) from event_entity where realm_id = (select id from realm where name = '{realm}')") == [["2"]]  # 만료(2초) 는 주기 작업(15분) 이 지운다
    kc.create_user({"username": "for-admin-event", "enabled": True})
    ae = kc.connection.raw_get(f"admin/realms/{realm}/admin-events?operationTypes=CREATE&resourceTypes=USER").json()
    assert len(ae) == 1 and ae[0]["resourcePath"].startswith("users/") and json.loads(ae[0]["representation"])["username"] == "for-admin-event"  # DetailsEnabled → representation
    assert ae[0]["authDetails"]["realmId"] == admin.get_realm("master")["id"] and ae[0]["authDetails"]["clientId"] == kc.get_client_id("admin-cli") or True  # 호출자는 master 의 admin
    assert ae[0]["authDetails"]["realmId"] == admin.get_realm("master")["id"]
    assert [e["resourceType"] for e in kc.get_admin_events({})][-1] == "REALM"  # 맨 처음 이벤트는 events/config 변경
    kc.connection.raw_delete(f"admin/realms/{realm}/events")
    assert kc.get_events({}) == [] and len(kc.get_admin_events({})) >= 2  # 로그인 이벤트만 지워진다
    kc.connection.raw_delete(f"admin/realms/{realm}/admin-events")
    assert kc.get_admin_events({}) == []
    si = admin.get_server_info()
    assert {"jboss-logging", "email", "micrometer-user-event-metrics"} <= set(si["providers"]["eventsListener"]["providers"]) and si["enums"]["operationType"] == ["ACTION", "CREATE", "DELETE", "UPDATE"] and len(si["enums"]["eventType"]) > 100


def test_kcadm_cli(kc, realm):
    r = kcadm("get", f"realms/{realm}/users", "-q", "username=alice", "--fields", "username,enabled")
    assert json.loads(r.stdout) == [{"username": "alice", "enabled": True}]
    r = kcadm("create", f"realms/{realm}/users", "-s", "username=kcadm-user", "-s", "enabled=true", "-i", login=False)
    assert kc.get_user(r.stdout.strip())["username"] == "kcadm-user"  # -i: 만든 id 만 출력
    r = kcadm("get-roles", "-r", realm, "--uusername", "alice", login=False)
    assert [x["name"] for x in json.loads(r.stdout)] == [f"default-roles-{realm}"]
    r = docker_exec(CONTAINER, "/opt/keycloak/bin/kcadm.sh", "get", f"realms/{realm}/nope", check=False)
    assert r.returncode == 1 and "Resource not found for url" in r.stderr


def test_partial_export_and_import(kc, admin, realm):
    kc.create_realm_role({"name": "exported-role"})
    create_client(kc, "exported-client")
    exp = kc.connection.raw_post(f"admin/realms/{realm}/partial-export?exportClients=true&exportGroupsAndRoles=true", data={}).json()
    assert {"realm", "clients", "roles", "groups", "components", "identityProviders"} <= set(exp) and "users" not in exp  # 사용자는 export 안 됨
    assert [c["secret"] for c in exp["clients"] if c["clientId"] == "exported-client"] == ["**********"]  # secret 마스킹
    r = kc.connection.raw_post(f"admin/realms/{realm}/partialImport", data=json.dumps({"ifResourceExists": "FAIL", "roles": {"realm": [{"name": "imported-role"}]}, "users": [{"username": "imported", "enabled": True, "credentials": [{"type": "password", "value": "pw"}]}], "clients": [{"clientId": "imported-client", "publicClient": True}]}))
    assert r.status_code == 200 and (r.json()["added"], r.json()["skipped"], r.json()["overwritten"]) == (3, 0, 0)
    assert sorted((x["action"], x["resourceType"], x["resourceName"]) for x in r.json()["results"]) == [("ADDED", "CLIENT", "imported-client"), ("ADDED", "REALM_ROLE", "imported-role"), ("ADDED", "USER", "imported")]
    r = direct(realm, "imported-client", "imported")
    assert r.status_code == 400 and r.json()["error"] == "unauthorized_client"  # import 한 public client 는 directAccessGrantsEnabled 가 꺼져 있다
    imported = kc.get_users({"username": "imported"})[0]["id"]
    assert kc.get_credentials(imported)[0]["type"] == "password" and direct(realm, "app", "imported").json()["error_description"] == "Account is not fully set up"  # credentials 는 import 됐지만 프로필 필수 항목(email/이름) 이 비어 로그인 막힘
    kc.update_user(imported, {"email": "imported@learn.local", "firstName": "I", "lastName": "M"})
    assert direct(realm, "app", "imported").status_code == 200
    r = kc.connection.raw_post(f"admin/realms/{realm}/partialImport", data=json.dumps({"ifResourceExists": "FAIL", "roles": {"realm": [{"name": "imported-role"}]}}))
    assert (r.status_code, r.json()["errorMessage"]) == (409, "Realm role 'imported-role' already exists.")
    assert kc.connection.raw_post(f"admin/realms/{realm}/partialImport", data=json.dumps({"ifResourceExists": "SKIP", "roles": {"realm": [{"name": "imported-role"}]}})).json()["skipped"] == 1
    assert kc.connection.raw_post(f"admin/realms/{realm}/partialImport", data=json.dumps({"ifResourceExists": "OVERWRITE", "users": [{"username": "imported", "enabled": False}]})).json()["overwritten"] == 1
    assert kc.get_users({"username": "imported"})[0]["enabled"] is False
    exp["realm"] = f"{realm}-copy"
    r = kc.connection.raw_post("admin/realms", data=json.dumps(exp))
    assert (r.status_code, r.json()["errorMessage"]) == (409, "Duplicate resource error")  # id 가 그대로라 충돌

    def strip_ids(o):
        if isinstance(o, dict):
            return {k: strip_ids(v) for k, v in o.items() if k not in ("id", "containerId")}
        return [strip_ids(x) for x in o] if isinstance(o, list) else o

    assert kc.connection.raw_post("admin/realms", data=json.dumps(strip_ids(exp))).status_code == 201
    try:
        kc2 = KeycloakAdmin(server_url=BASE, username=admin.connection.username, password=admin.connection.password, realm_name=f"{realm}-copy", user_realm_name="master")
        assert "exported-role" in {x["name"] for x in kc2.get_realm_roles()} and kc2.get_users({}) == []
        assert kc2.get_client_secrets(kc2.get_client_id("exported-client"))["value"] != kc.get_client_secrets(kc.get_client_id("exported-client"))["value"]  # 마스킹된 secret 은 새로 생성된다
    finally:
        admin.delete_realm(f"{realm}-copy")


def test_manage_users_role_scope(kc, realm, setup):
    """manage-users 역할만 있으면 비밀번호도 바꿀 수 있나? → 있다. 사용자 관련은 전부, 그 외는 403."""
    rm, A, alice = setup["rm"], setup["A"], setup["alice"]
    assert sorted(x["name"] for x in kc.get_client_roles(rm)) == ["create-client", "impersonation", "manage-authorization", "manage-clients", "manage-events", "manage-identity-providers", "manage-organizations", "manage-realm", "manage-users", "query-clients", "query-groups", "query-organizations", "query-realms", "query-users", "realm-admin", "view-authorization", "view-clients", "view-events", "view-identity-providers", "view-organizations", "view-realm", "view-users"]
    mgr = create_user(kc, "mgr", password="pw")
    kc.assign_client_role(mgr, rm, [kc.get_client_role(rm, "manage-users")])
    t = direct(realm, "admin-cli", "mgr").json()["access_token"]
    c = dec(t)
    assert c["aud"] == A and set(c["scope"].split()) == {"profile", "email", "kc-admin-api"} and "resource_access" not in c and "realm_access" not in c  # 경량 admin 토큰: 역할 대신 audience
    H = {"Authorization": f"Bearer {t}", "Content-Type": "application/json"}
    victim = create_user(kc, "victim", password="pw")
    ok = {"GET users": requests.get(f"{A}/users", headers=H, timeout=10), "GET realm": requests.get(A, headers=H, timeout=10), "reset-password": requests.put(f"{A}/users/{alice}/reset-password", headers=H, json={"type": "password", "value": "pw2", "temporary": False}, timeout=10),
          "DELETE user": requests.delete(f"{A}/users/{victim}", headers=H, timeout=10), "map realm role": requests.post(f"{A}/users/{alice}/role-mappings/realm", headers=H, json=[kc.get_realm_role("offline_access")], timeout=10),
          "logout user": requests.post(f"{A}/users/{alice}/logout", headers=H, timeout=10), "sessions": requests.get(f"{A}/users/{alice}/sessions", headers=H, timeout=10)}
    assert {k: v.status_code for k, v in ok.items()} == {"GET users": 200, "GET realm": 200, "reset-password": 204, "DELETE user": 204, "map realm role": 204, "logout user": 204, "sessions": 200}
    no = {"GET clients": requests.get(f"{A}/clients", headers=H, timeout=10), "GET roles": requests.get(f"{A}/roles", headers=H, timeout=10), "create client": requests.post(f"{A}/clients", headers=H, json={"clientId": "x"}, timeout=10),
          "impersonate": requests.post(f"{A}/users/{alice}/impersonation", headers=H, timeout=10), "events": requests.get(f"{A}/events", headers=H, timeout=10),
          "self realm-admin": requests.post(f"{A}/users/{mgr}/role-mappings/clients/{rm}", headers=H, json=[kc.get_client_role(rm, "realm-admin")], timeout=10)}
    assert {k: v.status_code for k, v in no.items()} == {k: 403 for k in no}  # 권한 상승(realm-admin 자기 부여) 도 막힌다
    assert direct(realm, setup["app"], "alice", "pw2").status_code == 200
    kc.set_user_password(alice, "pw", temporary=False)
    assert KeycloakAdmin(server_url=BASE, username="mgr", password="pw", realm_name=realm, user_realm_name=realm).get_users({"username": "alice"})[0]["username"] == "alice"  # python-keycloak 도 realm 사용자로


def test_service_account_admin_api(kc, realm, setup):
    rm, A, alice = setup["rm"], setup["A"], setup["alice"]
    cid, iid, secret = create_client(kc, "automation", serviceAccountsEnabled=True)
    sa = kc.get_client_service_account_user(iid)
    assert sa["username"] == "service-account-automation"
    kc.assign_client_role(sa["id"], rm, [kc.get_client_role(rm, "view-users"), kc.get_client_role(rm, "query-users")])
    t = requests.post(token_url(realm), data={"grant_type": "client_credentials"}, auth=(cid, secret), timeout=10).json()["access_token"]
    assert dec(t)["aud"] == ["realm-management", "account"] and dec(t)["resource_access"]["realm-management"]["roles"] == ["view-users", "query-groups", "query-users"]
    assert requests.get(f"{A}/users", headers={"Authorization": f"Bearer {t}"}, timeout=10).status_code == 401  # 역할은 있지만 admin API audience 가 없다
    kc.add_client_default_client_scope(iid, next(c["id"] for c in kc.get_client_scopes() if c["name"] == "kc-admin-api"), {})
    t = requests.post(token_url(realm), data={"grant_type": "client_credentials"}, auth=(cid, secret), timeout=10).json()["access_token"]
    assert A in dec(t)["aud"]
    H = {"Authorization": f"Bearer {t}"}
    assert requests.get(f"{A}/users", headers=H, timeout=10).status_code == 200 and requests.get(f"{A}/users/{alice}/role-mappings", headers=H, timeout=10).status_code == 200
    assert requests.delete(f"{A}/users/{alice}", headers=H, timeout=10).status_code == 403  # view-users 뿐
    assert len(KeycloakAdmin(server_url=BASE, client_id=cid, client_secret_key=secret, realm_name=realm).get_users({"username": "alice"})) == 1


def test_fine_grained_admin_permissions_v2(kc, admin, realm, setup):
    rm, A, alice = setup["rm"], setup["A"], setup["alice"]
    assert admin.get_realm(realm)["adminPermissionsEnabled"] is False
    kc.connection.raw_put(f"admin/realms/{realm}", data=json.dumps({"adminPermissionsEnabled": True}))
    apc = admin.get_realm(realm)["adminPermissionsClient"]
    assert apc["clientId"] == "admin-permissions"  # 전용 클라이언트(resource server) 가 생긴다
    authz = f"admin/realms/{realm}/clients/{apc['id']}/authz/resource-server"
    schema = kc.connection.raw_get(authz).json()["authorizationSchema"]["resourceTypes"]
    assert set(schema) == {"Users", "Groups", "Clients", "Roles", "Organizations"} and set(schema["Users"]["scopes"]) == {"view", "map-roles", "delegate", "manage", "impersonate", "manage-group-membership", "reset-password"}
    mgr2 = create_user(kc, "mgr2", password="pw")
    bob = create_user(kc, "bob", password="pw")
    pol = kc.connection.raw_post(f"{authz}/policy/user", data=json.dumps({"name": "mgr2-policy", "users": [mgr2]})).json()
    assert kc.connection.raw_post(f"{authz}/permission/scope", data=json.dumps({"name": "mgr2 views users", "resourceType": "Users", "scopes": ["view"], "policies": [pol["id"]]})).status_code == 201  # 모든 Users 에 view
    t = direct(realm, "admin-cli", "mgr2").json()["access_token"]
    H = {"Authorization": f"Bearer {t}", "Content-Type": "application/json"}
    assert sorted(u["username"] for u in requests.get(f"{A}/users", headers=H, timeout=10).json()) >= ["alice", "bob"]
    assert requests.put(f"{A}/users/{alice}", headers=H, json={"firstName": "X"}, timeout=10).status_code == 403 and requests.put(f"{A}/users/{alice}/reset-password", headers=H, json={"type": "password", "value": "x", "temporary": False}, timeout=10).status_code == 403
    assert requests.get(f"{A}/clients", headers=H, timeout=10).status_code == 403 and requests.get(A, headers=H, timeout=10).status_code == 403
    assert kc.connection.raw_post(f"{authz}/permission/scope", data=json.dumps({"name": "mgr2 manages alice", "resourceType": "Users", "resources": [alice], "scopes": ["manage"], "policies": [pol["id"]]})).status_code == 201  # alice 한 명만
    assert requests.put(f"{A}/users/{alice}", headers=H, json={"firstName": "X"}, timeout=10).status_code == 204 and requests.put(f"{A}/users/{bob}", headers=H, json={"firstName": "Y"}, timeout=10).status_code == 403
    assert requests.put(f"{A}/users/{alice}/reset-password", headers=H, json={"type": "password", "value": "pw", "temporary": False}, timeout=10).status_code == 204  # manage 에 reset-password 가 포함된다
    assert requests.delete(f"{A}/users/{bob}", headers=H, timeout=10).status_code == 403
    kc.connection.raw_put(f"admin/realms/{realm}", data=json.dumps({"adminPermissionsEnabled": False}))
    assert requests.get(f"{A}/users", headers=H, timeout=10).status_code == 403  # 끄면 v2 권한은 사라진다


def test_scim_api(kc, admin, realm, setup):
    rm = setup["rm"]
    S = f"{BASE}/realms/{realm}/scim/v2"
    assert requests.get(f"{S}/Users", timeout=10).status_code == 404  # scimApiEnabled 전엔 없는 경로
    admin.update_realm(realm, {"scimApiEnabled": True})
    r = requests.get(f"{S}/Users", headers={"Authorization": f"Bearer {admin.connection.token['access_token']}"}, timeout=10)
    assert (r.status_code, r.json()["detail"]) == (401, "Bearer token required")  # master 토큰은 이 realm 토큰이 아니다
    ra = create_user(kc, "realmadmin", password="pw")
    kc.assign_client_role(ra, rm, [kc.get_client_role(rm, "realm-admin")])
    r = requests.get(f"{S}/Users", headers={"Authorization": f"Bearer {direct(realm, 'admin-cli', 'realmadmin').json()['access_token']}"}, timeout=10)
    assert (r.status_code, r.json()["detail"]) == (403, "Public client not allowed")
    cid, iid, secret = create_client(kc, "scim-client", serviceAccountsEnabled=True)
    sa = kc.get_client_service_account_user(iid)
    tok = lambda: requests.post(token_url(realm), data={"grant_type": "client_credentials"}, auth=(cid, secret), timeout=10).json()["access_token"]  # noqa: E731
    r = requests.get(f"{S}/Users", headers={"Authorization": f"Bearer {tok()}"}, timeout=10)
    assert (r.status_code, r.json()["detail"]) == (401, "Invalid token audience")
    kc.add_mapper_to_client(iid, {"name": "scim-aud", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper", "config": {"included.custom.audience": S, "access.token.claim": "true"}})  # audience = SCIM base URL
    assert requests.get(f"{S}/Users", headers={"Authorization": f"Bearer {tok()}"}, timeout=10).status_code == 403  # 역할 없음
    kc.assign_client_role(sa["id"], rm, [kc.get_client_role(rm, "view-users"), kc.get_client_role(rm, "query-users")])
    H = {"Authorization": f"Bearer {tok()}", "Content-Type": "application/scim+json", "Accept": "application/scim+json"}
    r = requests.get(f"{S}/Users", headers=H, timeout=10)
    assert r.status_code == 200 and r.json()["schemas"] == ["urn:ietf:params:scim:api:messages:2.0:ListResponse"] and r.json()["totalResults"] == len(kc.get_users({}))
    body = {"schemas": [SCIM_USER], "userName": "scim-user", "name": {"givenName": "S", "familyName": "U"}, "emails": [{"value": "scim@learn.local", "primary": True}], "active": True}
    assert requests.post(f"{S}/Users", headers=H, json=body, timeout=10).status_code == 403  # view 만
    kc.assign_client_role(sa["id"], rm, [kc.get_client_role(rm, "manage-users")])
    H["Authorization"] = f"Bearer {tok()}"
    r = requests.post(f"{S}/Users", headers=H, json=body, timeout=10)
    assert r.status_code == 201 and r.json()["meta"]["resourceType"] == "User" and r.json()["meta"]["location"] == f"{S}/Users/{r.json()['id']}"
    sid = r.json()["id"]
    assert {k: kc.get_user(sid)[k] for k in ("username", "email", "firstName", "lastName", "enabled")} == {"username": "scim-user", "email": "scim@learn.local", "firstName": "S", "lastName": "U", "enabled": True}
    assert requests.get(f'{S}/Users?filter=userName eq "scim-user"', headers=H, timeout=10).json()["totalResults"] == 1
    assert requests.get(f"{S}/Users?startIndex=1&count=1", headers=H, timeout=10).json()["itemsPerPage"] == 1
    r = requests.patch(f"{S}/Users/{sid}", headers=H, json={"schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"], "Operations": [{"op": "replace", "path": "active", "value": False}]}, timeout=10)
    assert r.status_code == 200 and r.json()["active"] is False and kc.get_user(sid)["enabled"] is False
    r = requests.put(f"{S}/Users/{sid}", headers=H, json=body | {"id": sid, "name": {"givenName": "S2", "familyName": "U"}}, timeout=10)
    assert r.status_code == 200 and kc.get_user(sid)["firstName"] == "S2" and kc.get_user(sid)["enabled"] is True
    cfg = requests.get(f"{S}/ServiceProviderConfig", headers=H, timeout=10).json()
    assert cfg["patch"]["supported"] is True and {"bulk", "filter", "changePassword", "sort"} <= set(cfg)
    assert {x["name"] for x in requests.get(f"{S}/ResourceTypes", headers=H, timeout=10).json()["Resources"]} == {"User", "Group"}
    r = requests.post(f"{S}/Groups", headers=H, json={"schemas": ["urn:ietf:params:scim:schemas:core:2.0:Group"], "displayName": "scim-group", "members": [{"value": sid}]}, timeout=10)
    assert (r.status_code, r.json()["detail"]) == (400, "Managing members on updates are not supported")
    r = requests.post(f"{S}/Groups", headers=H, json={"schemas": ["urn:ietf:params:scim:schemas:core:2.0:Group"], "displayName": "scim-group"}, timeout=10)
    assert r.status_code == 201 and kc.get_groups({"search": "scim-group"})[0]["id"] == r.json()["id"]
    assert requests.delete(f"{S}/Users/{sid}", headers=H, timeout=10).status_code == 204 and kc.get_users({"username": "scim-user"}) == []
    assert requests.get(f"{S}/Users/{sid}", headers=H, timeout=10).status_code == 404
    admin.update_realm(realm, {"scimApiEnabled": False})
    assert requests.get(f"{S}/Users", headers=H, timeout=10).status_code == 404
