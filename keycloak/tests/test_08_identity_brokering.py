"""08. Identity brokering (OIDC).

같은 서버의 두 realm 으로 실험한다: `learn-08idp-*` 가 외부 IdP(사용자·클라이언트 corp-sso-client), `learn-08-*` 가 브로커.
- 브로커 realm 에 identity provider(providerId oidc, alias corp) 를 만들면 로그인 페이지에 "Sign in with Corp SSO" 링크(`/broker/corp/login`) 가 생기고
  `kc_idp_hint=corp` 는 폼을 건너뛰어 바로 IdP 로 보낸다. IdP 로그인 뒤 `/broker/corp/endpoint` 콜백 → first broker login 플로우 → 로컬 사용자 생성(REGISTER 이벤트) → 앱으로 code.
- 브로커 사용자는 비밀번호가 없다(credentials 비어 있음, direct grant 실패). federated-identity 에 IdP 의 user id 가 연결된다.
- IdP 매퍼: 클레임→속성(oidc-user-attribute-idp-mapper), 하드코딩 역할, 클레임 조건 역할(advanced). syncMode IMPORT 는 첫 로그인만, FORCE 는 로그인마다 다시 계산.
- 같은 이메일의 로컬 계정이 있으면 "Account already exists" 확인 → 로컬 비밀번호로 재인증 → 연결. Admin 으로도 federated-identity 를 붙이고 뗄 수 있다.
- storeToken + 클라이언트 broker 의 read-token 역할 → `/broker/corp/token` 으로 외부 토큰 조회.
- 브로커 RP 로그아웃은 IdP `logoutUrl` 로 체인된다(id_token_hint 전달 → endpoint/logout_response 로 복귀).

함정: 컨테이너 안에서 자기 자신을 호출하므로 tokenUrl/jwksUrl 은 `http://localhost:8080`, authorizationUrl 은 브라우저가 가는 `http://127.0.0.1:18190`. ID token 의 iss 는 authorization 요청의 Host 를 따르므로
issuer 는 127.0.0.1:18190 쪽이고, userinfo 는 Host 가 달라 "Invalid token issuer" 가 나므로 `disableUserInfo=true`. 양쪽 realm 모두 unmanaged attribute 를 켜야 dept 속성이 흐른다.
"""
import json
import re
from urllib.parse import parse_qs, urlencode, urlparse

import jwt
import pytest
import requests

from conftest import BASE, browser_session, create_client, create_user, exchange_code, form_action, hidden_fields, page_error, token_url, unique

R = "http://127.0.0.1:9/cb"
INTERNAL = "http://localhost:8080"
ALIAS = "corp"


def dec(token):
    return jwt.decode(token, options={"verify_signature": False})


def template(page):
    m = re.search(r"<!-- template: ([^ ]*) -->", page)
    return m.group(1) if m else None


def enable_unmanaged(kc, realm):
    up = kc.connection.raw_get(f"admin/realms/{realm}/users/profile").json()
    up["unmanagedAttributePolicy"] = "ENABLED"
    kc.connection.raw_put(f"admin/realms/{realm}/users/profile", data=json.dumps(up))


@pytest.fixture(scope="module")
def idp(admin, realm, kc):
    """외부 IdP 역할의 두 번째 realm. 반환: (realm 이름, KeycloakAdmin, ext.alice id, 브로커용 클라이언트 (cid, iid, secret))"""
    from conftest import make_admin
    name = unique("08idp")
    admin.create_realm({"realm": name, "enabled": True})
    ki = make_admin(name)
    enable_unmanaged(ki, name)
    enable_unmanaged(kc, realm)
    uid = create_user(ki, "ext.alice", password="pw", email="alice@corp.example", firstName="Alice", lastName="Corp", attributes={"dept": ["data"]})
    client = create_client(ki, "corp-sso-client", redirect=f"{BASE}/realms/{realm}/broker/{ALIAS}/endpoint*")  # "broker" 는 realm 마다 이미 있는 내장 클라이언트
    ki.add_mapper_to_client(client[1], {"name": "dept", "protocol": "openid-connect", "protocolMapper": "oidc-usermodel-attribute-mapper",
                                       "config": {"user.attribute": "dept", "claim.name": "dept", "id.token.claim": "true", "access.token.claim": "true", "jsonType.label": "String"}})
    yield name, ki, uid, client
    admin.delete_realm(name)


def idp_config(idp_realm, client, **extra):
    cid, _, secret = client
    return {"clientId": cid, "clientSecret": secret, "clientAuthMethod": "client_secret_post",
            "authorizationUrl": f"{BASE}/realms/{idp_realm}/protocol/openid-connect/auth",
            "tokenUrl": f"{INTERNAL}/realms/{idp_realm}/protocol/openid-connect/token",
            "jwksUrl": f"{INTERNAL}/realms/{idp_realm}/protocol/openid-connect/certs", "useJwksUrl": "true", "validateSignature": "true",
            "issuer": f"{BASE}/realms/{idp_realm}", "defaultScope": "openid email profile", "syncMode": "IMPORT", "disableUserInfo": "true"} | extra


@pytest.fixture(scope="module")
def app(kc, admin, realm, idp):
    admin.update_realm(realm, {"eventsEnabled": True, "enabledEventTypes": []})
    return create_client(kc, "app", public=True)[0]


def follow(s, r, stop=R):
    hops = []
    while r.status_code in (302, 303) and not r.headers["Location"].startswith(stop):
        hops.append(r.headers["Location"])
        r = s.get(r.headers["Location"], allow_redirects=False, timeout=10)
    return r, hops


def broker_login(s, realm, app, username="ext.alice", password="pw", **params):
    """kc_idp_hint 로 IdP 에 가서 로그인하고 브로커로 돌아온다. 반환: (마지막 응답, 거친 URL 들). 302 → redirect_uri 면 성공."""
    r = s.get(f"{BASE}/realms/{realm}/protocol/openid-connect/auth?" + urlencode({"client_id": app, "redirect_uri": R, "response_type": "code", "scope": "openid", "kc_idp_hint": ALIAS} | params), allow_redirects=False, timeout=10)
    r, hops = follow(s, r)
    if r.status_code == 200 and template(r.text) == "login.ftl":
        r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": username, "password": password}, allow_redirects=False, timeout=10)
        r, more = follow(s, r)
        hops += more
    return r, hops


def code_of(r):
    assert r.status_code == 302 and r.headers["Location"].startswith(R), (r.status_code, template(r.text), page_error(r.text))
    return parse_qs(urlparse(r.headers["Location"]).query)["code"][0]


def test_create_idp_and_login_link(kc, realm, idp, app, admin):
    idp_realm, ki, ext_uid, client = idp
    r = kc.connection.raw_post(f"admin/realms/{realm}/identity-provider/instances", data=json.dumps({"alias": ALIAS, "displayName": "Corp SSO", "providerId": "oidc", "enabled": True, "trustEmail": True, "storeToken": True, "config": idp_config(idp_realm, client)}))
    assert r.status_code == 201
    rep = kc.connection.raw_get(f"admin/realms/{realm}/identity-provider/instances/{ALIAS}").json()
    assert rep["config"]["clientSecret"] == "**********" and rep["providerId"] == "oidc"  # secret 은 마스킹
    assert {"oidc-user-attribute-idp-mapper", "oidc-hardcoded-role-idp-mapper", "oidc-advanced-role-idp-mapper", "oidc-advanced-group-idp-mapper", "oidc-username-idp-mapper", "hardcoded-attribute-idp-mapper"} <= set(kc.connection.raw_get(f"admin/realms/{realm}/identity-provider/instances/{ALIAS}/mapper-types").json())
    s = browser_session()
    r = s.get(f"{BASE}/realms/{realm}/protocol/openid-connect/auth?" + urlencode({"client_id": app, "redirect_uri": R, "response_type": "code", "scope": "openid"}), allow_redirects=False, timeout=10)
    assert 'id="social-corp"' in r.text and 'aria-label="Sign in with Corp SSO"' in r.text and f"/realms/{realm}/broker/{ALIAS}/login?" in r.text
    r = s.get(f"{BASE}/realms/{realm}/protocol/openid-connect/auth?" + urlencode({"client_id": app, "redirect_uri": R, "response_type": "code", "scope": "openid", "kc_idp_hint": ALIAS}), allow_redirects=False, timeout=10)
    assert r.status_code == 303 and f"/realms/{realm}/broker/{ALIAS}/login?" in r.headers["Location"]  # 폼 없이 바로
    r, hops = follow(s, r)
    assert f"/realms/{idp_realm}/protocol/openid-connect/auth?" in hops[1]
    q = parse_qs(urlparse(hops[1]).query)
    assert q["client_id"] == [client[0]] and q["redirect_uri"] == [f"{BASE}/realms/{realm}/broker/{ALIAS}/endpoint"] and q["scope"] == ["openid email profile"] and "state" in q and "nonce" in q
    assert template(r.text) == "login.ftl" and f"/realms/{idp_realm}/login-actions" in form_action(r.text)  # IdP realm 의 로그인 폼
    r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": "ext.alice", "password": "pw"}, allow_redirects=False, timeout=10)
    assert r.status_code == 302 and r.headers["Location"].startswith(f"{BASE}/realms/{realm}/broker/{ALIAS}/endpoint?state=")
    r, hops = follow(s, r)
    assert [re.sub(r"\?.*", "", h.split(f"/realms/{realm}/")[1]) for h in hops] == [f"broker/{ALIAS}/endpoint", "login-actions/first-broker-login", "broker/after-first-broker-login"]
    _, tok = exchange_code(realm, app, code_of(r), R)
    c = dec(tok["id_token"])
    assert c["preferred_username"] == "ext.alice" and c["email"] == "alice@corp.example" and "dept" not in c and "identity_provider" not in c  # 매퍼 없이는 IdP 클레임이 안 넘어온다
    user = kc.get_users({"username": "ext.alice"})[0]
    assert (user["emailVerified"], user.get("attributes"), user.get("federationLink"), user["requiredActions"]) == (True, None, None, [])  # trustEmail → verified
    assert kc.connection.raw_get(f"admin/realms/{realm}/users/{user['id']}/federated-identity").json() == [{"identityProvider": ALIAS, "userId": ext_uid, "userName": "ext.alice"}]
    assert kc.get_credentials(user["id"]) == []  # 비밀번호는 IdP 에만 있다
    assert [(e["type"], e["details"].get("identity_provider"), e["details"].get("identity_provider_identity")) for e in kc.get_events({"max": 3})] == [("CODE_TO_TOKEN", None, None), ("LOGIN", ALIAS, "ext.alice"), ("REGISTER", ALIAS, "ext.alice")]
    r = requests.post(token_url(realm), data={"grant_type": "password", "client_id": app, "username": "ext.alice", "password": "pw"}, timeout=10)
    assert r.json()["error_description"] == "Invalid user credentials"
    pytest.alice_local = user["id"]


def test_stored_external_token_needs_read_token_role(kc, realm, idp, app):
    idp_realm = idp[0]
    s = browser_session()
    r, _ = broker_login(s, realm, app)
    _, tok = exchange_code(realm, app, code_of(r), R)
    r = requests.get(f"{BASE}/realms/{realm}/broker/{ALIAS}/token", headers={"Authorization": f"Bearer {tok['access_token']}"}, timeout=10)
    assert (r.status_code, r.json()["errorMessage"]) == (403, "Client not authorized to retrieve tokens from identity provider")
    broker = kc.get_client_id("broker")
    assert [x["name"] for x in kc.get_client_roles(broker)] == ["read-token"]
    kc.assign_client_role(pytest.alice_local, broker, [kc.get_client_role(broker, "read-token")])
    r, _ = broker_login(s, realm, app)  # IdP 쪽 SSO 쿠키로 폼 없이
    _, tok = exchange_code(realm, app, code_of(r), R)
    r = requests.get(f"{BASE}/realms/{realm}/broker/{ALIAS}/token", headers={"Authorization": f"Bearer {tok['access_token']}"}, timeout=10)
    assert r.status_code == 200 and {"access_token", "refresh_token", "id_token"} <= set(r.json())
    assert dec(r.json()["access_token"])["iss"] == f"{BASE}/realms/{idp_realm}" and dec(r.json()["access_token"])["azp"] == idp[3][0]  # IdP 가 발급한 토큰 그대로


def test_idp_mappers_and_sync_mode(kc, realm, idp, app):
    idp_realm, ki, ext_uid, client = idp
    post = lambda body: kc.connection.raw_post(f"admin/realms/{realm}/identity-provider/instances/{ALIAS}/mappers", data=json.dumps(body | {"identityProviderAlias": ALIAS}))  # noqa: E731
    kc.create_realm_role({"name": "external"})
    kc.create_realm_role({"name": "data-reader"})
    assert post({"name": "dept", "identityProviderMapper": "oidc-user-attribute-idp-mapper", "config": {"claim": "dept", "user.attribute": "dept", "syncMode": "INHERIT"}}).status_code == 201
    assert post({"name": "ext-role", "identityProviderMapper": "oidc-hardcoded-role-idp-mapper", "config": {"role": "external", "syncMode": "INHERIT"}}).status_code == 201
    assert post({"name": "dept-role", "identityProviderMapper": "oidc-advanced-role-idp-mapper", "config": {"claims": json.dumps([{"key": "dept", "value": "data"}]), "role": "data-reader", "syncMode": "FORCE", "are.claim.values.regex": "false"}}).status_code == 201
    kc.delete_user(pytest.alice_local)  # 처음부터 다시: 매퍼는 첫 로그인(IMPORT) 때 적용
    ki.user_logout(ext_uid)
    s = browser_session()
    r, _ = broker_login(s, realm, app)
    _, tok = exchange_code(realm, app, code_of(r), R)
    user = kc.get_users({"username": "ext.alice"})[0]
    assert user["attributes"] == {"dept": ["data"]} and {"external", "data-reader"} <= set(dec(tok["access_token"])["realm_access"]["roles"])
    ki.update_user(ext_uid, ki.get_user(ext_uid) | {"attributes": {"dept": ["ops"]}})  # 전체 표현으로 (attributes 만 보내면 email 등이 지워져 IdP 가 프로필 갱신을 요구한다)
    ki.user_logout(ext_uid)
    kc.user_logout(user["id"])
    r, _ = broker_login(s, realm, app)
    _, tok = exchange_code(realm, app, code_of(r), R)
    assert kc.get_user(user["id"])["attributes"] == {"dept": ["data"]}  # IdP syncMode IMPORT(INHERIT) → 첫 로그인 값 유지
    roles = set(dec(tok["access_token"])["realm_access"]["roles"])
    assert "external" in roles and "data-reader" not in roles  # FORCE 매퍼는 로그인마다 재평가: 조건이 깨지면 역할을 뺀다
    rep = kc.connection.raw_get(f"admin/realms/{realm}/identity-provider/instances/{ALIAS}").json()
    kc.connection.raw_put(f"admin/realms/{realm}/identity-provider/instances/{ALIAS}", data=json.dumps(rep | {"config": idp_config(idp_realm, client, syncMode="FORCE")}))
    kc.user_logout(user["id"])
    r, _ = broker_login(s, realm, app)
    assert code_of(r) and kc.get_user(user["id"])["attributes"] == {"dept": ["ops"]}  # IdP 를 FORCE 로 → INHERIT 매퍼도 갱신
    pytest.alice_local = user["id"]


def test_link_existing_account_by_email(kc, realm, idp, app):
    idp_realm, ki, _, _ = idp
    create_user(ki, "ext.bob", password="pw", email="bob@corp.example", firstName="Bob", lastName="Corp")
    bob = create_user(kc, "bob", password="localpw", email="bob@corp.example", firstName="Bob", lastName="Local")
    s = browser_session()
    r, _ = broker_login(s, realm, app, "ext.bob")
    assert template(r.text) == "login-idp-link-confirm.ftl" and "User with email bob@corp.example already exists. How do you want to continue?" in r.text
    r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"submitAction": "linkAccount"}, allow_redirects=False, timeout=10)
    r, _ = follow(s, r)
    assert template(r.text) == "login.ftl" and "Authenticate to link your account with Corp SSO" in r.text  # 로컬 자격 증명으로 재인증
    r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": "bob", "password": "wrong"}, allow_redirects=False, timeout=10)
    r, _ = follow(s, r)
    assert page_error(r.text) == "Invalid username or password."
    r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": "bob", "password": "localpw"}, allow_redirects=False, timeout=10)
    r, _ = follow(s, r)
    _, tok = exchange_code(realm, app, code_of(r), R)
    assert dec(tok["id_token"])["preferred_username"] == "bob" and dec(tok["id_token"])["family_name"] == "Corp"  # 새 사용자가 아니라 기존 bob 으로 (IdP 가 syncMode FORCE 라 이름은 IdP 값으로 덮인다)
    assert kc.connection.raw_get(f"admin/realms/{realm}/users/{bob}/federated-identity").json()[0]["userName"] == "ext.bob"
    assert kc.get_users({"username": "ext.bob"}) == []
    assert "FEDERATED_IDENTITY_LINK" in {e["type"] for e in kc.get_events({"max": 6})}
    # Admin 으로 직접 연결/해제
    carol_ext = create_user(ki, "ext.carol", password="pw", email="carol@corp.example")
    carol = create_user(kc, "carol", password="pw", email="carol@corp.example")
    assert kc.connection.raw_post(f"admin/realms/{realm}/users/{carol}/federated-identity/{ALIAS}", data=json.dumps({"identityProvider": ALIAS, "userId": carol_ext, "userName": "ext.carol"})).status_code == 204
    r, _ = broker_login(browser_session(), realm, app, "ext.carol")  # 새 브라우저 (s 에는 bob 의 SSO 쿠키가 있다)
    _, tok = exchange_code(realm, app, code_of(r), R)
    assert dec(tok["id_token"])["preferred_username"] == "carol"
    assert kc.connection.raw_delete(f"admin/realms/{realm}/users/{carol}/federated-identity/{ALIAS}").status_code == 204
    assert kc.connection.raw_get(f"admin/realms/{realm}/users/{carol}/federated-identity").json() == []


def test_review_profile_and_hints(kc, realm, admin, idp, app):
    idp_realm, ki, _, _ = idp
    r = requests.get(f"{BASE}/realms/{realm}/protocol/openid-connect/auth?" + urlencode({"client_id": app, "redirect_uri": R, "response_type": "code", "scope": "openid", "kc_idp_hint": "nope"}), allow_redirects=False, timeout=10)
    assert r.status_code == 200 and template(r.text) == "login.ftl"  # 모르는 hint 는 무시
    review = next(e for e in kc.get_authentication_flow_executions("first broker login") if e["displayName"] == "Review Profile")
    assert review["requirement"] == "REQUIRED" and kc.get_authenticator_config(review["authenticationConfig"])["config"] == {"update.profile.on.first.login": "missing"}
    cfg = kc.get_authenticator_config(review["authenticationConfig"])
    kc.update_authenticator_config(cfg | {"config": {"update.profile.on.first.login": "on"}}, cfg["id"])
    try:
        create_user(ki, "ext.dave", password="pw", email="dave@corp.example", firstName="Dave", lastName="Corp")
        s = browser_session()
        r, _ = broker_login(s, realm, app, "ext.dave")
        assert r.status_code == 200 and 'name="lastName" value="Corp"' in r.text and 'value="dave@corp.example"' in r.text  # 항상 검토 페이지(IdP 값이 채워져 있다; 이 템플릿엔 template 주석이 없다)
        r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": "dave", "email": "dave@corp.example", "firstName": "Dave", "lastName": "Reviewed"}, allow_redirects=False, timeout=10)
        r, _ = follow(s, r)
        _, tok = exchange_code(realm, app, code_of(r), R)
        assert (dec(tok["id_token"])["preferred_username"], dec(tok["id_token"])["family_name"]) == ("dave", "Reviewed")
    finally:
        kc.update_authenticator_config(cfg, cfg["id"])
    rep = kc.connection.raw_get(f"admin/realms/{realm}/identity-provider/instances/{ALIAS}").json()
    kc.connection.raw_put(f"admin/realms/{realm}/identity-provider/instances/{ALIAS}", data=json.dumps(rep | {"enabled": False}))
    r = requests.get(f"{BASE}/realms/{realm}/protocol/openid-connect/auth?" + urlencode({"client_id": app, "redirect_uri": R, "response_type": "code", "scope": "openid"}), allow_redirects=False, timeout=10)
    assert 'id="social-corp"' not in r.text
    kc.connection.raw_put(f"admin/realms/{realm}/identity-provider/instances/{ALIAS}", data=json.dumps(rep | {"enabled": True}))


def test_logout_chains_to_idp(kc, realm, idp, app):
    idp_realm, ki, ext_uid, client = idp
    rep = kc.connection.raw_get(f"admin/realms/{realm}/identity-provider/instances/{ALIAS}").json()
    kc.connection.raw_put(f"admin/realms/{realm}/identity-provider/instances/{ALIAS}", data=json.dumps(rep | {"config": idp_config(idp_realm, client, logoutUrl=f"{BASE}/realms/{idp_realm}/protocol/openid-connect/logout")}))
    ki.user_logout(ext_uid)
    kc.user_logout(pytest.alice_local)
    s = browser_session()
    r, _ = broker_login(s, realm, app)
    _, tok = exchange_code(realm, app, code_of(r), R)
    assert len(ki.get_sessions(ext_uid)) == 1 and len(kc.get_sessions(pytest.alice_local)) == 1
    r = s.get(f"{BASE}/realms/{realm}/protocol/openid-connect/logout?" + urlencode({"id_token_hint": tok["id_token"], "post_logout_redirect_uri": R}), allow_redirects=False, timeout=10)
    assert r.status_code == 302 and r.headers["Location"].startswith(f"{BASE}/realms/{idp_realm}/protocol/openid-connect/logout?state=") and "id_token_hint=" in r.headers["Location"]  # IdP 로그아웃으로 체인
    r2 = s.get(r.headers["Location"], allow_redirects=False, timeout=10)
    assert r2.status_code == 302 and r2.headers["Location"].startswith(f"{BASE}/realms/{realm}/broker/{ALIAS}/endpoint/logout_response?state=")
    r3 = s.get(r2.headers["Location"], allow_redirects=False, timeout=10)
    assert r3.status_code == 302 and r3.headers["Location"].startswith(R)
    assert ki.get_sessions(ext_uid) == [] and kc.get_sessions(pytest.alice_local) == []


def test_provider_catalogue(admin):
    si = admin.get_server_info()
    ids = {p["id"] for p in si["identityProviders"]}
    assert {"oidc", "keycloak-oidc", "saml", "oauth2", "google", "github", "microsoft"} <= ids
    assert {p["id"] for p in si["socialProviders"]} <= ids and "oidc" not in {p["id"] for p in si["socialProviders"]}  # 소셜은 미리 설정된 OIDC/OAuth2
