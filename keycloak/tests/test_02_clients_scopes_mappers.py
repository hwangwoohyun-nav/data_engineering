"""02. 클라이언트, 클라이언트 스코프, 프로토콜 매퍼.

- 사용자 access token 의 `aud` 는 `account`(roles 스코프의 audience resolve 매퍼가 사용자 역할이 있는 클라이언트를 넣는다) 이고
  요청한 클라이언트는 `azp` 에만 있다. ID token 의 `aud` 는 클라이언트.
- 스코프: 클라이언트에 할당된 default 는 항상, optional 은 `scope=` 로 요청할 때만. 할당 안 된/없는 스코프는 `invalid_scope` 400.
- 매퍼는 스코프(또는 클라이언트) 에 붙고 access/id/userinfo 별로 켠다. audience 매퍼는 realm 에 없는 clientId 면 조용히 빠진다.
- 클라이언트 인증: secret(401 unauthorized_client), signed JWT(jwks.string, jti 재사용 거부), public 은 secret 무시, bearer-only 는 토큰 발급 불가.
- `webOrigins: ["+"]` 는 redirect URI 의 origin 만 허용: 다른 Origin 헤더는 403 `Invalid origin`.
- consent 는 direct grant 를 막고(`Client requires user consent`) 브라우저에선 동의 페이지(session_code hidden + accept/cancel). revoke 는 세션도 끊는다.
- 동적 등록은 익명이면 Trusted Hosts 정책에 403, initial access token 으로 등록하면 registration access token 으로만 다시 읽는다.
"""
import json
import re
import time
import uuid

import jwt
import pytest
import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from conftest import BASE, LoginError, browser_login, create_client, create_user, exchange_code, submit_form, token_url, well_known

REDIRECT = "http://127.0.0.1:9/cb"


def dec(token):
    return jwt.decode(token, options={"verify_signature": False})


def grant(realm, **data):
    return requests.post(token_url(realm), data=data, timeout=10)


def password_grant(realm, client_id, secret=None, username="alice", **extra):
    data = {"grant_type": "password", "client_id": client_id, "username": username, "password": "pw"} | extra
    if secret:
        data["client_secret"] = secret
    return grant(realm, **data)


@pytest.fixture(scope="module")
def alice(kc, realm):
    up = kc.connection.raw_get(f"admin/realms/{realm}/users/profile").json()
    up["unmanagedAttributePolicy"] = "ENABLED"
    kc.connection.raw_put(f"admin/realms/{realm}/users/profile", data=json.dumps(up))
    return create_user(kc, "alice", password="pw", attributes={"dept": ["data"], "teams": ["a", "b"]})


@pytest.fixture(scope="module")
def app(kc, alice):
    """confidential 클라이언트 (clientId, internal id, secret)."""
    return create_client(kc, "app", serviceAccountsEnabled=True)


def test_client_defaults_and_builtin_scopes(kc, app):
    cid, iid, secret = app
    c = kc.get_client(iid)
    assert {k: c[k] for k in ["publicClient", "bearerOnly", "consentRequired", "fullScopeAllowed", "clientAuthenticatorType", "standardFlowEnabled",
                              "implicitFlowEnabled", "directAccessGrantsEnabled", "serviceAccountsEnabled", "protocol"]} == \
        {"publicClient": False, "bearerOnly": False, "consentRequired": False, "fullScopeAllowed": True, "clientAuthenticatorType": "client-secret",
         "standardFlowEnabled": True, "implicitFlowEnabled": False, "directAccessGrantsEnabled": True, "serviceAccountsEnabled": True, "protocol": "openid-connect"}
    assert c["attributes"]["backchannel.logout.session.required"] == "true" and "client.secret.creation.time" in c["attributes"]
    assert sorted(s["name"] for s in kc.get_client_default_client_scopes(iid)) == ["acr", "basic", "email", "profile", "roles", "service_account", "web-origins"]
    assert sorted(s["name"] for s in kc.get_client_optional_client_scopes(iid)) == ["address", "microprofile-jwt", "offline_access", "organization", "phone"]
    assert sorted(s["name"] for s in kc.get_default_default_client_scopes()) == ["AuthnContextClassRef", "acr", "basic", "email", "profile", "role_list", "roles", "saml_organization", "web-origins"]
    in_scope = {s["name"]: s.get("attributes", {}).get("include.in.token.scope") for s in kc.get_client_scopes()}
    assert in_scope["profile"] == "true" and in_scope["roles"] == "false" and in_scope["basic"] == "false"  # scope 클레임에 보이는 것/안 보이는 것
    assert {(m["name"], m["protocolMapper"]) for m in kc.get_mappers_from_client_scope(kc.get_client_scope_by_name("roles")["id"])} == \
        {("audience resolve", "oidc-audience-resolve-mapper"), ("realm roles", "oidc-usermodel-realm-role-mapper"), ("client roles", "oidc-usermodel-client-role-mapper")}


def test_user_token_audience_and_claims(realm, app):
    cid, _, secret = app
    r = password_grant(realm, cid, secret, scope="openid")
    assert r.status_code == 200
    body = r.json()
    assert sorted(body) == ["access_token", "expires_in", "id_token", "not-before-policy", "refresh_expires_in", "refresh_token", "scope", "session_state", "token_type"]
    assert set(body["scope"].split()) == {"openid", "profile", "email"}  # include.in.token.scope=true 인 것만 (순서는 불안정)
    at, idt = dec(body["access_token"]), dec(body["id_token"])
    assert at["aud"] == "account" and at["azp"] == cid and at["typ"] == "Bearer"  # 클라이언트 자신은 aud 에 없다
    assert set(at["realm_access"]["roles"]) == {"offline_access", "uma_authorization", f"default-roles-{realm}"}
    assert at["resource_access"] == {"account": {"roles": ["manage-account", "manage-account-links", "view-profile"]}}  # 이 역할 때문에 aud=account
    assert at["preferred_username"] == "alice" and at["email_verified"] is True and "sid" in at and at["acr"] == "1"
    assert idt["aud"] == cid and idt["azp"] == cid and idt["typ"] == "ID" and "at_hash" in idt and "realm_access" not in idt
    assert at["iss"] == idt["iss"] == f"{BASE}/realms/{realm}"


def test_service_account_client_credentials(kc, realm, app):
    cid, iid, secret = app
    body = grant(realm, grant_type="client_credentials", client_id=cid, client_secret=secret).json()
    assert "id_token" not in body and "refresh_token" not in body and set(body["scope"].split()) == {"profile", "email"}
    at = dec(body["access_token"])
    assert at["preferred_username"] == f"service-account-{cid}" and at["aud"] == "account" and at["client_id"] == cid and "clientHost" in at
    sa = kc.get_client_service_account_user(iid)
    assert sa["id"] == at["sub"] and sa["username"] == f"service-account-{cid}" and sa.get("email") is None
    pub, _, _ = create_client(kc, "spa", public=True)
    r = grant(realm, grant_type="client_credentials", client_id=pub)
    assert r.status_code == 401 and r.json()["error_description"] == "Public client not allowed to retrieve service account"


def test_client_authentication_secret_public_bearer_only(kc, realm, app):
    cid, iid, secret = app
    for s in ["wrong", None]:
        r = password_grant(realm, cid, s)
        assert (r.status_code, r.json()) == (401, {"error": "unauthorized_client", "error_description": "Invalid client or Invalid client credentials"})
    assert password_grant(realm, "spa", "ignored-secret").status_code == 200  # public 클라이언트는 secret 을 검사하지 않는다
    api, _, api_secret = create_client(kc, "api", bearerOnly=True)
    for data in [dict(grant_type="password", username="alice", password="pw"), dict(grant_type="client_credentials")]:
        r = grant(realm, client_id=api, client_secret=api_secret, **data)
        assert (r.status_code, r.json()) == (400, {"error": "invalid_client", "error_description": "Bearer-only not allowed"})
    old = kc.get_client_secrets(iid)["value"]
    new = kc.generate_client_secrets(iid)["value"]
    assert old == secret != new
    assert password_grant(realm, cid, old).status_code == 401 and password_grant(realm, cid, new).status_code == 200  # 회전 즉시 옛 secret 무효
    kc.update_client(iid, {"secret": secret})  # 다른 테스트가 쓰는 secret 으로 되돌린다
    assert password_grant(realm, cid, secret).status_code == 200


def test_client_authentication_signed_jwt(kc, realm):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = json.loads(RSAAlgorithm.to_jwk(key.public_key())) | {"kid": "k1", "use": "sig", "alg": "RS256"}
    cid, iid, _ = create_client(kc, "jwtclient", clientAuthenticatorType="client-jwt", serviceAccountsEnabled=True,
                                attributes={"use.jwks.string": "true", "jwks.string": json.dumps({"keys": [jwk]})})
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())

    def assertion(**claims):
        now = int(time.time())  # jti 재사용 감지는 realm 을 넘어 전역 캐시라 uuid 를 쓴다
        return jwt.encode({"iss": cid, "sub": cid, "aud": token_url(realm), "jti": uuid.uuid4().hex, "iat": now, "exp": now + 60} | claims, pem, algorithm="RS256", headers={"kid": "k1"})

    def cc(a):
        return grant(realm, grant_type="client_credentials", client_id=cid, client_assertion=a,
                     client_assertion_type="urn:ietf:params:oauth:client-assertion-type:jwt-bearer")

    a = assertion()
    r = cc(a)
    assert r.status_code == 200 and dec(r.json()["access_token"])["azp"] == cid
    assert cc(a).json()["error_description"] == "Token reuse detected"  # 같은 jti
    r = cc(assertion(aud=f"{BASE}/realms/{realm}"))
    assert r.status_code == 200, r.json()  # issuer URL 도 aud 로 허용
    assert cc(assertion(aud="http://other")).json()["error_description"] == "Invalid token audience"
    assert cc(assertion(aud=[f"{BASE}/realms/{realm}", token_url(realm)])).json()["error_description"] == "Multiple audiences not allowed"
    r = grant(realm, grant_type="client_credentials", client_id=cid, client_secret="x")
    assert r.json() == {"error": "invalid_client", "error_description": "Parameter client_assertion_type is missing"}


def test_optional_scopes_and_invalid_scope(kc, realm, app):
    cid, iid, secret = app
    assert set(password_grant(realm, cid, secret, scope="openid phone address").json()["scope"].split()) == {"openid", "phone", "email", "address", "profile"}  # 순서는 불안정
    phone = kc.get_client_scope_by_name("phone")["id"]
    kc.delete_client_optional_client_scope(iid, phone)
    r = password_grant(realm, cid, secret, scope="openid phone")
    assert (r.status_code, r.json()) == (400, {"error": "invalid_scope", "error_description": "Invalid scopes: openid phone"})  # 할당 안 된 스코프
    assert password_grant(realm, cid, secret, scope="openid nope").json()["error"] == "invalid_scope"  # 없는 스코프
    kc.add_client_optional_client_scope(iid, phone, {})
    body = password_grant(realm, cid, secret, scope="profile").json()
    assert "id_token" not in body and set(body["scope"].split()) == {"profile", "email"}  # openid 없으면 OAuth2 만: ID token 없음


def test_protocol_mappers_access_vs_id_vs_userinfo(kc, realm, app):
    cid, iid, secret = app
    sc = kc.create_client_scope({"name": "org", "protocol": "openid-connect", "attributes": {"include.in.token.scope": "true", "display.on.consent.screen": "false"}})
    base = {"protocol": "openid-connect", "config": {}}
    for name, mapper, cfg in [
        ("dept", "oidc-usermodel-attribute-mapper", {"user.attribute": "dept", "claim.name": "dept", "jsonType.label": "String", "id.token.claim": "true", "access.token.claim": "true", "userinfo.token.claim": "true"}),
        ("teams", "oidc-usermodel-attribute-mapper", {"user.attribute": "teams", "claim.name": "org.teams", "jsonType.label": "String", "multivalued": "true", "id.token.claim": "false", "access.token.claim": "true", "userinfo.token.claim": "false"}),
        ("tenant", "oidc-hardcoded-claim-mapper", {"claim.name": "tenant", "claim.value": "acme", "jsonType.label": "String", "access.token.claim": "true", "id.token.claim": "true", "userinfo.token.claim": "true"}),
        ("aud-api", "oidc-audience-mapper", {"included.client.audience": "api", "access.token.claim": "true", "id.token.claim": "false"}),
        ("aud-ghost", "oidc-audience-mapper", {"included.client.audience": "ghost", "access.token.claim": "true"}),
    ]:
        kc.add_mapper_to_client_scope(sc, base | {"name": name, "protocolMapper": mapper, "config": cfg})
    kc.add_client_optional_client_scope(iid, sc, {})
    at = dec(password_grant(realm, cid, secret, scope="openid").json()["access_token"])
    assert "dept" not in at and at["aud"] == "account"  # optional 이라 요청 전엔 없다
    body = password_grant(realm, cid, secret, scope="openid org").json()
    at, idt = dec(body["access_token"]), dec(body["id_token"])
    assert set(body["scope"].split()) == {"openid", "email", "org", "profile"}
    assert (at["dept"], at["org"], at["tenant"]) == ("data", {"teams": ["a", "b"]}, "acme")  # claim.name 의 점은 중첩
    assert sorted(at["aud"]) == ["account", "api"]  # ghost 는 realm 에 없는 클라이언트라 조용히 빠진다
    assert (idt["dept"], idt.get("org"), idt["tenant"], idt["aud"]) == ("data", None, "acme", cid)
    ui = requests.get(well_known(realm)["userinfo_endpoint"], headers={"Authorization": f"Bearer {body['access_token']}"}, timeout=10).json()
    assert (ui["dept"], ui.get("org"), ui["tenant"], ui["preferred_username"]) == ("data", None, "acme", "alice")
    kc.delete_client_optional_client_scope(iid, sc)
    kc.add_client_default_client_scope(iid, sc, {})
    assert dec(password_grant(realm, cid, secret, scope="openid").json()["access_token"])["dept"] == "data"  # default 면 요청 없이도
    kc.delete_client_default_client_scope(iid, sc)


def test_full_scope_off_and_scope_mappings(kc, realm, app, alice):
    cid, iid, secret = app
    kc.update_client(iid, {"fullScopeAllowed": False})
    at = dec(password_grant(realm, cid, secret, scope="openid").json()["access_token"])
    assert "realm_access" not in at and "resource_access" not in at and "aud" not in at  # 역할이 안 들어가니 account aud 도 사라진다
    kc.create_realm_role({"name": "analyst"})
    kc.assign_realm_roles(alice, [kc.get_realm_role("analyst")])
    kc.connection.raw_post(f"admin/realms/{realm}/clients/{iid}/scope-mappings/realm", data=json.dumps([kc.get_realm_role("analyst")]))
    at = dec(password_grant(realm, cid, secret, scope="openid").json()["access_token"])
    assert at["realm_access"] == {"roles": ["analyst"]} and "aud" not in at  # scope mapping 에 든 역할만
    kc.update_client(iid, {"fullScopeAllowed": True})


def test_redirect_uri_and_web_origins(kc, realm, app):
    cid, _, _ = app
    r = requests.get(f"{BASE}/realms/{realm}/protocol/openid-connect/auth", params={"client_id": cid, "redirect_uri": "http://evil/cb", "response_type": "code", "scope": "openid"},
                     allow_redirects=False, timeout=10)
    assert r.status_code == 400 and "Invalid parameter: redirect_uri" in r.text  # 리다이렉트하지 않고 오류 페이지
    spa = kc.get_client_id("spa")
    assert kc.get_client(spa)["webOrigins"] == ["+"]  # + = redirect URI 들의 origin 만
    r = requests.post(token_url(realm), data={"grant_type": "password", "client_id": "spa", "username": "alice", "password": "pw"}, headers={"Origin": "http://evil"}, timeout=10)
    assert (r.status_code, r.json()) == (403, {"error": "Invalid origin"})
    kc.update_client(spa, {"webOrigins": ["http://good"]})
    r = requests.post(token_url(realm), data={"grant_type": "password", "client_id": "spa", "username": "alice", "password": "pw"}, headers={"Origin": "http://good"}, timeout=10)
    assert r.headers["Access-Control-Allow-Origin"] == "http://good" and dec(r.json()["access_token"])["allowed-origins"] == ["http://good"]
    pre = requests.options(token_url(realm), headers={"Origin": "http://good", "Access-Control-Request-Method": "POST"}, timeout=10)
    assert pre.headers["Access-Control-Allow-Origin"] == "http://good" and "Authorization" in pre.headers["Access-Control-Allow-Headers"]


def test_consent(kc, realm, app, alice):
    cid, iid, secret = app
    kc.update_client(iid, {"consentRequired": True})
    r = password_grant(realm, cid, secret)
    assert (r.status_code, r.json()["error_description"]) == (400, "Client requires user consent")
    code, page, s = browser_login(realm, cid, REDIRECT, "alice", "pw")
    assert code is None and "Grant Access to app" in page and 'name="session_code"' in page
    assert {"User profile", "User roles", "Email address"} == {x.strip() for x in re.findall(r"<li>\s*<span>\s*([^<]*?)\s*</span>", page)}  # consent text 가 있는 스코프만
    code, qs, s = submit_form(s, page, {"accept": ""}, REDIRECT)
    assert code and exchange_code(realm, cid, code, REDIRECT, secret)[0] == 200
    assert [(c["clientId"], sorted(c["grantedClientScopes"])) for c in kc.user_consents(alice)] == [(cid, ["email", "profile", "roles"])]
    code2, _, _ = browser_login(realm, cid, REDIRECT, "alice", "pw")  # 새 세션: 동의는 기억된다
    assert code2
    code3, _, _ = browser_login(realm, cid, REDIRECT, "alice", "pw", session=s)  # 같은 세션: SSO 쿠키로 폼 없이
    assert code3
    kc.revoke_consent(alice, cid)
    assert kc.user_consents(alice) == []
    assert exchange_code(realm, cid, code2, REDIRECT, secret)[1]["error_description"] == "User session not found"  # revoke 가 세션도 끊는다
    code, page, s = browser_login(realm, cid, REDIRECT, "alice", "pw")
    with pytest.raises(LoginError, match="access_denied"):
        submit_form(s, page, {"cancel": ""}, REDIRECT)
    kc.update_client(iid, {"consentRequired": False})


def test_dynamic_client_registration(kc, realm):
    url = f"{BASE}/realms/{realm}/clients-registrations/openid-connect"
    r = requests.post(url, json={"client_name": "dyn", "redirect_uris": [REDIRECT]}, timeout=10)
    assert r.status_code == 403 and "Policy 'Trusted Hosts' rejected request" in r.json()["error_description"]
    policies = {(p["name"], p["subType"]) for p in kc.get_components(query={"type": "org.keycloak.services.clientregistration.policy.ClientRegistrationPolicy"})}
    assert {("Trusted Hosts", "anonymous"), ("Consent Required", "anonymous"), ("Allowed Client Scopes", "authenticated"), ("Max Clients Limit", "anonymous")} <= policies
    iat = kc.connection.raw_post(f"admin/realms/{realm}/clients-initial-access", data=json.dumps({"count": 2, "expiration": 60})).json()  # python-keycloak 7.1 의 create_initial_access_token 은 201 을 오류로 본다
    assert dec(iat["token"])["typ"] == "InitialAccessToken" and iat["remainingCount"] == 2
    r = requests.post(url, json={"client_name": "dyn", "redirect_uris": [REDIRECT], "grant_types": ["authorization_code", "client_credentials"]},
                      headers={"Authorization": f"Bearer {iat['token']}"}, timeout=10)
    assert r.status_code == 201
    reg = r.json()
    assert reg["token_endpoint_auth_method"] == "client_secret_basic" and reg["client_secret"] and reg["registration_access_token"]
    assert set(reg["scope"].split()) == {"address", "phone", "organization", "offline_access", "microprofile-jwt"}  # optional 스코프 목록
    c = kc.get_client(kc.get_client_id(reg["client_id"]))
    assert (c["publicClient"], c["serviceAccountsEnabled"], c["redirectUris"]) == (False, True, [REDIRECT])
    assert requests.get(reg["registration_client_uri"], headers={"Authorization": f"Bearer {reg['registration_access_token']}"}, timeout=10).status_code == 200
    assert requests.get(reg["registration_client_uri"], headers={"Authorization": f"Bearer {iat['token']}"}, timeout=10).status_code == 401
    assert kc.connection.raw_get(f"admin/realms/{realm}/clients-initial-access").json()[0]["remainingCount"] == 1
