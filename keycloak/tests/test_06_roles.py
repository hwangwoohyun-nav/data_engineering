"""06. 역할과 권한 매핑.

- realm role / client role / composite role. 새 realm 의 역할: default-roles-<realm>(composite: offline_access, uma_authorization, account.manage-account, account.view-profile), offline_access, uma_authorization.
- 사용자에게 직접 준 역할(direct) 과 composite/그룹을 거쳐 받는 역할(effective) 이 다르다. 토큰 `realm_access.roles`/`resource_access.<client>.roles` 는 effective.
- composite 역할을 지우면 그걸 통해 받던 하위 역할도 토큰에서 사라진다(하위 역할 자체는 남는다).
- default-roles 에 역할을 넣으면 새 사용자뿐 아니라 기존 사용자도 받는다(composite 이므로).
- fullScopeAllowed=false 면 토큰에 역할이 안 실리고 scope mapping 으로 허용한 것만 실린다.
- 역할 attributes 는 토큰에 실리지 않는다. roles 매퍼 설정으로 claim 이름/prefix 를 바꿀 수 있다.
- impersonation: Admin `POST /users/{id}/impersonation` → 세션 쿠키 + IMPERSONATE 이벤트. realm-management.impersonation 역할만 있으면 다른 admin API 는 403.
- 리소스 서버(FastAPI): 서명 검증 후 realm_access/resource_access 로 가드.
"""
import json

import jwt
import pytest
import requests
from fastapi import Depends, FastAPI, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from fastapi.testclient import TestClient
from jwt import PyJWKClient

from conftest import BASE, browser_session, create_client, create_user, exchange_code, token_url, well_known

R = "http://127.0.0.1:9/cb"


def dec(token):
    return jwt.decode(token, options={"verify_signature": False})


@pytest.fixture(scope="module")
def alice(kc, admin, realm):
    admin.update_realm(realm, {"eventsEnabled": True, "enabledEventTypes": []})
    return create_user(kc, "alice", password="pw")


@pytest.fixture(scope="module")
def web(kc, alice):
    return create_client(kc, "web")


def token(realm, client, username="alice"):
    cid, _, secret = client
    r = requests.post(token_url(realm), data={"grant_type": "password", "client_id": cid, "client_secret": secret, "username": username, "password": "pw"}, timeout=10)
    assert r.status_code == 200, r.text
    return r.json()["access_token"]


def roles_of(at):
    c = dec(at)
    return sorted(c.get("realm_access", {}).get("roles", [])), {k: sorted(v["roles"]) for k, v in c.get("resource_access", {}).items()}


def test_default_roles(admin, kc, realm, alice, web):
    assert {r["name"] for r in kc.get_realm_roles()} == {f"default-roles-{realm}", "offline_access", "uma_authorization"}
    assert admin.get_realm(realm)["defaultRole"]["name"] == f"default-roles-{realm}"
    assert kc.get_realm_role(f"default-roles-{realm}")["composite"] is True
    assert sorted(r["name"] for r in kc.get_composite_realm_roles_of_role(f"default-roles-{realm}")) == ["manage-account", "offline_access", "uma_authorization", "view-profile"]
    realm_roles, client_roles = roles_of(token(realm, web))
    assert realm_roles == [f"default-roles-{realm}", "offline_access", "uma_authorization"]
    assert client_roles == {"account": ["manage-account", "manage-account-links", "view-profile"]}  # manage-account 는 다시 manage-account-links 를 품은 composite
    assert [r["name"] for r in kc.get_realm_roles_of_user(alice)] == [f"default-roles-{realm}"]  # direct 는 default-roles 뿐
    assert sorted(r["name"] for r in kc.get_composite_realm_roles_of_user(alice)) == [f"default-roles-{realm}", "offline_access", "uma_authorization"]  # effective


def test_composite_roles_and_deletion(kc, realm, alice, web):
    cid, iid, _ = web
    kc.create_realm_role({"name": "analyst", "description": "reads dashboards", "attributes": {"tier": ["silver"]}})
    kc.create_realm_role({"name": "lead"})
    kc.create_client_role(iid, {"name": "editor"})
    kc.create_client_role(iid, {"name": "viewer"})
    assert {k: v for k, v in kc.get_realm_role("analyst").items() if k not in ("id", "containerId")} == {"name": "analyst", "description": "reads dashboards", "composite": False, "clientRole": False, "attributes": {"tier": ["silver"]}}
    kc.add_composite_realm_roles_to_role("lead", [kc.get_realm_role("analyst"), kc.get_client_role(iid, "editor")])  # realm role 안에 client role 도 품을 수 있다
    assert kc.get_realm_role("lead")["composite"] is True
    assert sorted(r["name"] for r in kc.get_composite_realm_roles_of_role("lead")) == ["analyst", "editor"]  # 둘 다 한 목록에
    assert [r["name"] for r in kc.connection.raw_get(f"admin/realms/{realm}/roles/lead/composites/clients/{iid}").json()] == ["editor"]
    kc.assign_realm_roles(alice, [kc.get_realm_role("lead")])
    realm_roles, client_roles = roles_of(token(realm, web))
    assert {"lead", "analyst"} <= set(realm_roles) and client_roles["web"] == ["editor"]
    assert [r["name"] for r in kc.get_realm_roles_of_user(alice) if r["name"] == "lead"] == ["lead"]
    assert "analyst" not in {r["name"] for r in kc.get_realm_roles_of_user(alice)}  # direct 엔 없다
    assert "analyst" in {r["name"] for r in kc.get_composite_realm_roles_of_user(alice)} and [r["name"] for r in kc.get_composite_client_roles_of_user(alice, iid)] == ["editor"]
    assert "tier" not in json.dumps(dec(token(realm, web)))  # 역할 attribute 는 토큰에 안 실린다
    kc.remove_composite_realm_roles_to_role("lead", [kc.get_realm_role("analyst")])
    assert "analyst" not in roles_of(token(realm, web))[0]  # 즉시 반영
    kc.add_composite_realm_roles_to_role("lead", [kc.get_realm_role("analyst")])
    kc.delete_realm_role("lead")
    realm_roles, client_roles = roles_of(token(realm, web))
    assert "analyst" not in realm_roles and "web" not in client_roles  # composite 를 지우면 그걸 통해 받던 역할도 사라진다
    assert kc.get_realm_role("analyst")["name"] == "analyst" and kc.get_client_role(iid, "editor")["name"] == "editor"  # 하위 역할 자체는 남는다
    assert [r["name"] for r in kc.get_realm_roles_of_user(alice)] == [f"default-roles-{realm}"]


def test_group_role_mapping_is_inherited(kc, realm, alice, web):
    cid, iid, _ = web
    team = kc.create_group({"name": "data-team"})
    kc.assign_group_realm_roles(team, [kc.get_realm_role("analyst")])
    kc.assign_group_client_roles(team, iid, [kc.get_client_role(iid, "viewer")])
    ml = kc.create_group({"name": "ml"}, parent=team)
    kc.group_user_add(alice, ml)  # 하위 그룹에만 넣는다
    realm_roles, client_roles = roles_of(token(realm, web))
    assert "analyst" in realm_roles and client_roles["web"] == ["viewer"]  # 상위 그룹의 역할을 상속
    assert "analyst" not in {r["name"] for r in kc.get_realm_roles_of_user(alice)}
    assert "analyst" in {r["name"] for r in kc.get_composite_realm_roles_of_user(alice)}
    assert kc.get_realm_role_members("analyst") == []  # 역할 멤버 API 는 직접 매핑만
    assert [g["name"] for g in kc.get_realm_role_groups("analyst")] == ["data-team"]
    kc.group_user_remove(alice, ml)
    assert "analyst" not in roles_of(token(realm, web))[0]


def test_default_roles_apply_to_existing_users(kc, realm, alice, web):
    kc.add_composite_realm_roles_to_role(f"default-roles-{realm}", [kc.get_realm_role("analyst")])
    try:
        bob = create_user(kc, "bob", password="pw")
        assert "analyst" in roles_of(token(realm, web, "bob"))[0]
        assert [r["name"] for r in kc.get_realm_roles_of_user(bob)] == [f"default-roles-{realm}"]
        assert "analyst" in roles_of(token(realm, web))[0]  # 기존 사용자 alice 도 (composite 를 통해)
    finally:
        kc.remove_composite_realm_roles_to_role(f"default-roles-{realm}", [kc.get_realm_role("analyst")])
    assert "analyst" not in roles_of(token(realm, web))[0]


def test_full_scope_off_and_scope_mappings(kc, realm, alice, web):
    cid, iid, _ = web
    kc.assign_realm_roles(alice, [kc.get_realm_role("analyst")])
    kc.assign_client_role(alice, iid, [kc.get_client_role(iid, "viewer"), kc.get_client_role(iid, "editor")])
    kc.update_client(iid, {"fullScopeAllowed": False})
    try:
        c = dec(token(realm, web))
        assert "realm_access" not in c and c["resource_access"] == {"web": {"roles": ["viewer", "editor"]}} or sorted(c["resource_access"]["web"]["roles"]) == ["editor", "viewer"]  # 자기 클라이언트의 역할은 남는다
        assert "realm_access" not in c and "account" not in c["resource_access"]
        kc.assign_realm_roles_to_client_scope(iid, [kc.get_realm_role("analyst")])
        c = dec(token(realm, web))
        assert c["realm_access"]["roles"] == ["analyst"]  # default-roles/offline_access 는 scope 에 없으므로 빠진다
        acc = kc.get_client_id("account")
        kc.assign_client_roles_to_client_scope(iid, acc, [kc.get_client_role(acc, "view-profile")])
        c = dec(token(realm, web))
        assert c["resource_access"]["account"] == {"roles": ["view-profile"]}
        assert [m["name"] for m in kc.get_client_scope_by_name("roles")["protocolMappers"]] and {m["name"] for m in kc.get_client_scope_by_name("roles")["protocolMappers"]} == {"realm roles", "client roles", "audience resolve"}
    finally:
        kc.update_client(iid, {"fullScopeAllowed": True})
        kc.delete_realm_roles_of_user(alice, [kc.get_realm_role("analyst")])
        kc.delete_client_roles_of_user(alice, iid, [kc.get_client_role(iid, "viewer"), kc.get_client_role(iid, "editor")])


def test_roles_mapper_claim_name_and_prefix(kc, realm, alice, web):
    scope = kc.get_client_scope_by_name("roles")
    m = next(m for m in scope["protocolMappers"] if m["protocolMapper"] == "oidc-usermodel-realm-role-mapper")
    assert m["config"]["claim.name"] == "realm_access.roles" and m["config"]["multivalued"] == "true"
    kc.assign_realm_roles(alice, [kc.get_realm_role("analyst")])
    kc.update_mapper_in_client_scope(scope["id"], m["id"], m | {"config": m["config"] | {"claim.name": "roles", "usermodel.realmRoleMapping.rolePrefix": "r_"}})
    try:
        c = dec(token(realm, web))
        assert "realm_access" not in c and sorted(c["roles"]) == sorted(f"r_{n}" for n in (f"default-roles-{realm}", "offline_access", "uma_authorization", "analyst"))
    finally:
        kc.update_mapper_in_client_scope(scope["id"], m["id"], m)
        kc.delete_realm_roles_of_user(alice, [kc.get_realm_role("analyst")])


def test_impersonation(admin, kc, realm, alice, web):
    cid, iid, secret = web
    r = kc.connection.raw_post(f"admin/realms/{realm}/users/{alice}/impersonation", data=json.dumps({}))
    assert r.status_code == 200 and r.json() == {"redirect": f"{BASE}/realms/{realm}/account", "sameRealm": False}  # master admin 이라 sameRealm=False
    assert {c.name for c in r.cookies} == {"KEYCLOAK_IDENTITY", "KEYCLOAK_SESSION"}
    ev = kc.get_events({"type": "IMPERSONATE", "max": 1})[0]
    assert ev["userId"] == alice and ev["details"]["impersonator"] == "admin" and ev["details"]["impersonator_realm"] == "master"
    s = browser_session()
    s.cookies.update(r.cookies)
    for c in s.cookies:
        c.secure = False
    r2 = s.get(f"{BASE}/realms/{realm}/protocol/openid-connect/auth?client_id={cid}&redirect_uri={R}&response_type=code&scope=openid", allow_redirects=False, timeout=10)
    assert r2.status_code == 302 and "code=" in r2.headers["Location"]  # 그 쿠키로 alice 로서 앱 로그인
    from urllib.parse import parse_qs, urlparse
    _, tok = exchange_code(realm, cid, parse_qs(urlparse(r2.headers["Location"]).query)["code"][0], R, secret)
    assert dec(tok["access_token"])["preferred_username"] == "alice" and not [k for k in dec(tok["access_token"]) if "impersonat" in k]  # 토큰엔 impersonator 표시가 없다
    # realm 안의 사용자에게 impersonation 권한만 주면
    carol = create_user(kc, "carol", password="pw")
    rm = kc.get_client_id("realm-management")
    kc.assign_client_role(carol, rm, [kc.get_client_role(rm, "impersonation")])
    ct = requests.post(token_url(realm), data={"grant_type": "password", "client_id": "admin-cli", "username": "carol", "password": "pw"}, timeout=10).json()["access_token"]
    h = {"Authorization": f"Bearer {ct}"}
    assert requests.get(f"{BASE}/admin/realms/{realm}/users", headers=h, timeout=10).status_code == 403  # view-users 가 없다
    r = requests.post(f"{BASE}/admin/realms/{realm}/users/{alice}/impersonation", headers=h, timeout=10)
    assert r.status_code == 200 and r.json()["sameRealm"] is True
    assert requests.get(f"{BASE}/admin/realms/{realm}/users", headers=h, timeout=10).status_code == 401  # 같은 realm 의 impersonation 은 impersonator 의 세션을 끝낸다
    assert requests.post(f"{BASE}/admin/realms/{realm}/users/{alice}/impersonation", headers=h, timeout=10).status_code == 401
    assert kc.get_events({"type": "IMPERSONATE", "max": 1})[0]["details"]["impersonator"] == "carol"
    kc.user_logout(alice)


def test_fastapi_role_guard(realm, alice, web):
    cid, iid, secret = web
    wk = well_known(realm)
    jwks = PyJWKClient(wk["jwks_uri"])
    app = FastAPI()
    bearer = HTTPBearer()

    def current_claims(cred: HTTPAuthorizationCredentials = Depends(bearer)):
        try:
            return jwt.decode(cred.credentials, jwks.get_signing_key_from_jwt(cred.credentials).key, algorithms=["RS256"], issuer=wk["issuer"], audience=cid)
        except jwt.PyJWTError as e:
            raise HTTPException(401, str(e))

    def require_role(*roles, client=None):
        def dep(claims=Depends(current_claims)):
            have = set(claims.get("resource_access", {}).get(client, {}).get("roles", []) if client else claims.get("realm_access", {}).get("roles", []))
            if not have & set(roles):
                raise HTTPException(403, f"needs one of {roles}")
            return claims
        return dep

    @app.get("/reports")
    def reports(claims=Depends(require_role("analyst"))):
        return {"user": claims["preferred_username"]}

    @app.get("/edit")
    def edit(claims=Depends(require_role("editor", client=cid))):
        return {"ok": True}

    import keycloak as _kc  # noqa: F401  (python-keycloak 과 이름 충돌 방지용)
    admin = _kc.KeycloakAdmin(server_url=BASE, username="admin", password=__import__("conftest").ADMIN_PASSWORD, realm_name=realm, user_realm_name="master")
    admin.add_mapper_to_client(iid, {"name": "aud-self", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper", "config": {"included.client.audience": cid, "access.token.claim": "true"}})
    c = TestClient(app)
    assert c.get("/reports").status_code == 401  # HTTPBearer: 헤더 없음 (fastapi 0.170)
    assert c.get("/reports", headers={"Authorization": "Bearer nope"}).status_code == 401
    at = token(realm, web)
    assert c.get("/reports", headers={"Authorization": f"Bearer {at}"}).json() == {"detail": "needs one of ('analyst',)"}
    admin.assign_realm_roles(alice, [admin.get_realm_role("analyst")])
    assert c.get("/reports", headers={"Authorization": f"Bearer {at}"}).status_code == 403  # 이미 발급된 토큰엔 반영 안 됨
    at = token(realm, web)
    assert c.get("/reports", headers={"Authorization": f"Bearer {at}"}).json() == {"user": "alice"}
    assert c.get("/edit", headers={"Authorization": f"Bearer {at}"}).status_code == 403
    admin.assign_client_role(alice, iid, [admin.get_client_role(iid, "editor")])
    assert c.get("/edit", headers={"Authorization": f"Bearer {token(realm, web)}"}).json() == {"ok": True}
