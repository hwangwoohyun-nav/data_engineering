"""15. 고급 프로토콜, Organizations, 비교.

- 표준 token exchange v2(26.2+, 기본 on): 요청 클라이언트에 `standard.token.exchange.enabled` → 같은 realm 의 access token 을 다른 audience 로 바꾼다. 결과 aud = 요청한 audience, azp = 요청 클라이언트, sub/sid 는 그대로, act 없음.
- 클라이언트 정책/프로필: 프로필(executor 묶음) + 정책(condition → profiles). 전역 프로필(fapi-*, oauth-2-1-*) 이 미리 있다.
- PAR: request_uri 는 60초·1회용·클라이언트 귀속. `require.pushed.authorization.requests` 면 일반 auth 요청 거부.
- DPoP: `dpop.bound.access.tokens` 클라이언트는 DPoP 증명 없이는 토큰을 못 받고, 토큰은 cnf.jkt 로 키에 묶인다(Bearer 로 못 쓴다).
- Organizations: realm `organizationsEnabled` → identity-first 로그인(username 먼저), 조직/도메인/멤버/IdP 연결, `organization` 스코프 클레임.
"""
import base64
import hashlib
import json
import re
import time
import uuid

import jwt
import pytest
import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec

from conftest import BASE, browser_session, create_client, create_user, form_action, hidden_fields, token_url

R = "http://127.0.0.1:9/cb"
TE = "urn:ietf:params:oauth:grant-type:token-exchange"
AT = "urn:ietf:params:oauth:token-type:access_token"


def dec(t):
    return jwt.decode(t, options={"verify_signature": False})


def b64(b):
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def err_in_location(r):
    from urllib.parse import parse_qs, urlparse
    q = parse_qs(urlparse(r.headers.get("Location", "")).query)
    return q.get("error", [None])[0], q.get("error_description", [None])[0]


@pytest.fixture(scope="module")
def setup(kc, realm):
    alice = create_user(kc, "alice", password="pw", email="alice@acme.com")
    wcid, wiid, wsec = create_client(kc, "web", redirect=R + "/*", attributes={"standard.token.exchange.enabled": "true"})
    acid, aiid, asec = create_client(kc, "api")
    create_client(kc, "other")
    kc.add_mapper_to_client(wiid, {"name": "aud-api", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper", "config": {"included.client.audience": "api", "access.token.claim": "true"}})
    return {"alice": alice, "web": (wcid, wiid, wsec), "api": (acid, aiid, asec)}


def test_standard_token_exchange_v2(kc, realm, setup):
    wcid, wiid, wsec = setup["web"]
    acid, aiid, asec = setup["api"]
    tok = requests.post(token_url(realm), data={"grant_type": "password", "client_id": wcid, "client_secret": wsec, "username": "alice", "password": "pw", "scope": "openid"}, timeout=10).json()
    sub = dec(tok["access_token"])
    assert sub["aud"] == ["api", "account"] and sub["azp"] == wcid
    base = {"grant_type": TE, "client_id": wcid, "client_secret": wsec, "subject_token": tok["access_token"], "subject_token_type": AT}
    r = requests.post(token_url(realm), data=base | {"audience": "api"}, timeout=10)
    b = r.json()
    assert r.status_code == 200 and b["issued_token_type"] == AT and b["token_type"] == "Bearer" and "refresh_token" not in b  # 기본은 access token 만
    d = dec(b["access_token"])
    assert d["aud"] == "api" and d["azp"] == wcid and d["sub"] == setup["alice"] and d["sid"] == sub["sid"] and "act" not in d  # 질문: aud 는 요청 audience, azp 는 요청 클라이언트(위임 체인 act 없음)
    assert set(requests.post(token_url(realm), data=base | {"audience": "api", "scope": "email"}, timeout=10).json()["scope"].split()) == {"email", "profile"}  # 스코프 축소 (openid 가 빠진다)
    d2 = dec(requests.post(token_url(realm), data=base, timeout=10).json()["access_token"])
    assert d2["aud"] == ["api", "account"]  # audience 를 안 주면 원래 aud 그대로
    for extra, msg in (({"audience": "other"}, "Requested audience not available: other"),  # subject token 의 aud 에 없는 클라이언트
                       ({"audience": "api", "requested_token_type": "urn:ietf:params:oauth:token-type:refresh_token"}, "requested_token_type unsupported"),
                       ({"subject_token": tok["refresh_token"], "subject_token_type": "urn:ietf:params:oauth:token-type:refresh_token", "audience": "api"}, "Parameter 'subject_token' supports access tokens only")):
        r = requests.post(token_url(realm), data=base | extra, timeout=10)
        assert r.status_code == 400 and r.json()["error_description"] == msg, (extra, r.text)
    r = requests.post(token_url(realm), data=base | {"client_id": acid, "client_secret": asec, "audience": "other"}, timeout=10)
    assert r.json()["error_description"] == "Standard token exchange is not enabled for the requested client"
    assert requests.post(token_url(realm) + "/introspect", data={"token": b["access_token"]}, auth=(acid, asec), timeout=10).json()["active"] is True  # api 는 자기 aud 토큰을 검사할 수 있다


def test_client_policies_pkce_enforcer(kc, realm, setup):
    A = f"admin/realms/{realm}/client-policies"
    prof = kc.connection.raw_get(f"{A}/profiles?include-global-profiles=true").json()
    assert prof["profiles"] == [] and {"fapi-1-baseline", "fapi-1-advanced", "fapi-2-security-profile", "oauth-2-1-for-public-client", "oauth-2-1-for-confidential-client", "fapi-2-dpop-security-profile"} <= {p["name"] for p in prof["globalProfiles"]}
    fapi = next(p for p in prof["globalProfiles"] if p["name"] == "fapi-1-baseline")
    assert {"secure-session", "pkce-enforcer", "secure-client-authenticator"} <= {e["executor"] for e in fapi["executors"]}
    assert kc.connection.raw_put(f"{A}/profiles", data=json.dumps({"profiles": [{"name": "public-pkce", "executors": [{"executor": "pkce-enforcer", "configuration": {"auto-configure": True}}]}]})).status_code == 204
    assert kc.connection.raw_put(f"{A}/policies", data=json.dumps({"policies": [{"name": "public-must-pkce", "enabled": True, "conditions": [{"condition": "client-access-type", "configuration": {"type": ["public"]}}], "profiles": ["public-pkce"]}]})).status_code == 204
    pcid, piid, _ = create_client(kc, "spa2", public=True, redirect=R + "/*")
    assert kc.get_client(piid)["attributes"]["pkce.code.challenge.method"] == "S256"  # auto-configure: 만들 때 S256 을 박는다
    auth = f"{BASE}/realms/{realm}/protocol/openid-connect/auth"
    base = {"client_id": pcid, "response_type": "code", "redirect_uri": R, "scope": "openid"}
    assert err_in_location(requests.get(auth, params=base, allow_redirects=False, timeout=10)) == ("invalid_request", "Missing parameter: code_challenge_method")
    assert err_in_location(requests.get(auth, params=base | {"code_challenge": "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM", "code_challenge_method": "plain"}, allow_redirects=False, timeout=10)) == ("invalid_request", "Invalid parameter: code challenge method is not matching the configured one")
    assert requests.get(auth, params=base | {"code_challenge": "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM", "code_challenge_method": "S256"}, allow_redirects=False, timeout=10).status_code == 200
    wcid = setup["web"][0]
    assert requests.get(auth, params=base | {"client_id": wcid}, allow_redirects=False, timeout=10).status_code == 200  # 조건(public) 밖의 confidential 은 그대로


def test_pushed_authorization_request(kc, realm, setup):
    wcid, wiid, wsec = setup["web"]
    acid, _, _ = setup["api"]
    d = requests.get(f"{BASE}/realms/{realm}/.well-known/openid-configuration", timeout=10).json()
    par = d["pushed_authorization_request_endpoint"]
    assert par.endswith("/protocol/openid-connect/ext/par/request") and d["require_pushed_authorization_requests"] is False
    r = requests.post(par, data={"client_id": wcid, "client_secret": wsec, "response_type": "code", "redirect_uri": R, "scope": "openid", "state": "s1"}, timeout=10)
    assert r.status_code == 201 and r.json()["expires_in"] == 60 and r.json()["request_uri"].startswith("urn:ietf:params:oauth:request_uri:")
    ru = r.json()["request_uri"]
    assert requests.post(par, data={"client_id": wcid, "client_secret": wsec, "response_type": "code", "redirect_uri": "http://evil/cb"}, timeout=10).json() == {"error": "invalid_request", "error_description": "Invalid parameter: redirect_uri"}  # 검증은 push 시점에
    assert requests.post(par, data={"client_id": wcid, "response_type": "code", "redirect_uri": R}, timeout=10).status_code == 401  # 클라이언트 인증 필수
    auth = f"{BASE}/realms/{realm}/protocol/openid-connect/auth"
    s = browser_session()
    r = s.get(auth, params={"client_id": wcid, "request_uri": ru}, allow_redirects=False, timeout=10)  # 파라미터는 request_uri 하나
    assert r.status_code == 302 and "/login-actions/authenticate" in r.headers["Location"]
    r = s.get(r.headers["Location"], timeout=10)
    r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": "alice"}, timeout=10)  # organizations 가 켜지면 identity-first (아래 테스트) 이지만 여기선 아직 꺼져 있다
    if 'name="password"' in r.text and 'name="username"' not in r.text:
        r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"password": "pw"}, allow_redirects=False, timeout=10)
    else:
        r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": "alice", "password": "pw"}, allow_redirects=False, timeout=10)
    assert r.status_code == 302 and r.headers["Location"].startswith(R + "?state=s1")  # push 한 state 가 돌아온다
    for cid in (wcid, acid):  # 1회용 + 다른 클라이언트 불가
        r = requests.get(auth, params={"client_id": cid, "request_uri": ru}, allow_redirects=False, timeout=10)
        assert r.status_code == 400 and "Invalid Request" in r.text
    kc.update_client(wiid, {"attributes": {"require.pushed.authorization.requests": "true"}})
    try:
        assert err_in_location(requests.get(auth, params={"client_id": wcid, "response_type": "code", "redirect_uri": R, "scope": "openid"}, allow_redirects=False, timeout=10)) == ("invalid_request", "Pushed Authorization Request is only allowed.")
    finally:
        kc.update_client(wiid, {"attributes": {"require.pushed.authorization.requests": "false"}})


class DPoPKey:
    def __init__(self):
        key = ec.generate_private_key(ec.SECP256R1())
        self.pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
        pub = key.public_key().public_numbers()
        self.jwk = {"kty": "EC", "crv": "P-256", "x": b64(pub.x.to_bytes(32, "big")), "y": b64(pub.y.to_bytes(32, "big"))}
        self.jkt = b64(hashlib.sha256(json.dumps({"crv": "P-256", "kty": "EC", "x": self.jwk["x"], "y": self.jwk["y"]}, separators=(",", ":")).encode()).digest())  # RFC 7638 thumbprint

    def proof(self, htm, htu, access_token=None):
        c = {"jti": uuid.uuid4().hex, "htm": htm, "htu": htu, "iat": int(time.time())}
        if access_token:
            c["ath"] = b64(hashlib.sha256(access_token.encode()).digest())
        return jwt.encode(c, self.pem, algorithm="ES256", headers={"typ": "dpop+jwt", "jwk": self.jwk})


def test_dpop_bound_tokens(kc, realm, setup):
    wcid, _, wsec = setup["web"]
    scid, siid, _ = create_client(kc, "spa", public=True, attributes={"dpop.bound.access.tokens": "true"})
    kc.add_mapper_to_client(siid, {"name": "aud-web", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper", "config": {"included.client.audience": "web", "access.token.claim": "true"}})
    T, ui = token_url(realm), f"{BASE}/realms/{realm}/protocol/openid-connect/userinfo"
    k = DPoPKey()
    data = {"grant_type": "password", "client_id": scid, "username": "alice", "password": "pw", "scope": "openid"}
    assert requests.post(T, data=data, timeout=10).json() == {"error": "invalid_request", "error_description": "DPoP proof is missing"}
    b = requests.post(T, data=data, headers={"DPoP": k.proof("POST", T)}, timeout=10).json()
    assert b["token_type"] == "DPoP" and dec(b["access_token"])["cnf"] == {"jkt": k.jkt, "kc-jkt-type": "DPoP"} and dec(b["access_token"])["typ"] == "DPoP"
    at = b["access_token"]
    assert requests.get(ui, headers={"Authorization": f"Bearer {at}"}, timeout=10).status_code == 401  # 묶인 토큰은 Bearer 로 못 쓴다
    assert requests.get(ui, headers={"Authorization": f"DPoP {at}"}, timeout=10).status_code == 401  # 증명 없음
    assert requests.get(ui, headers={"Authorization": f"DPoP {at}", "DPoP": k.proof("GET", ui, at)}, timeout=10).json()["preferred_username"] == "alice"
    assert requests.get(ui, headers={"Authorization": f"DPoP {at}", "DPoP": DPoPKey().proof("GET", ui, at)}, timeout=10).status_code == 401  # 다른 키의 증명
    assert requests.get(ui, headers={"Authorization": f"DPoP {at}", "DPoP": k.proof("GET", ui)}, timeout=10).status_code == 401  # ath 없음
    i = requests.post(T + "/introspect", data={"token": at}, auth=(wcid, wsec), timeout=10).json()
    assert i["active"] and i["cnf"]["jkt"] == k.jkt and i["token_type"] == "DPoP"
    assert requests.post(T, data={"grant_type": "refresh_token", "client_id": scid, "refresh_token": b["refresh_token"]}, timeout=10).json()["error_description"] == "DPoP proof is missing"
    assert requests.post(T, data={"grant_type": "refresh_token", "client_id": scid, "refresh_token": b["refresh_token"]}, headers={"DPoP": k.proof("POST", T)}, timeout=10).status_code == 200  # public 클라이언트의 refresh 도 같은 키
    assert requests.post(T, data={"grant_type": "refresh_token", "client_id": scid, "refresh_token": b["refresh_token"]}, headers={"DPoP": DPoPKey().proof("POST", T)}, timeout=10).status_code == 400


def test_ciba_and_device_endpoints_exist(kc, realm, setup):
    wcid, wiid, wsec = setup["web"]
    d = requests.get(f"{BASE}/realms/{realm}/.well-known/openid-configuration", timeout=10).json()
    assert d["backchannel_token_delivery_modes_supported"] == ["poll", "ping"] and "urn:openid:params:grant-type:ciba" in d["grant_types_supported"] and "urn:ietf:params:oauth:grant-type:device_code" in d["grant_types_supported"]
    ciba = d["backchannel_authentication_endpoint"]
    r = requests.post(ciba, data={"client_id": wcid, "client_secret": wsec, "login_hint": "alice", "scope": "openid"}, timeout=10)
    assert r.status_code == 401 and r.json()["error_description"] == "Client not allowed OIDC CIBA Grant"
    kc.update_client(wiid, {"attributes": {"oidc.ciba.grant.enabled": "true"}})
    r = requests.post(ciba, data={"client_id": wcid, "client_secret": wsec, "login_hint": "alice", "scope": "openid"}, timeout=10)
    assert r.status_code == 503 and r.json() == {"error": "server_error", "error_description": "Failed to send authentication request"}  # 인증 채널(외부 인증 장치 HTTP) 이 없다
    assert kc.connection.raw_get(f"admin/realms/{realm}/workflows").status_code == 200  # Workflows(26.5+, 기본 on): 이벤트 기반 자동화 (예: 비활성 사용자 비활성화) API


def test_organizations(kc, realm, setup):
    alice = setup["alice"]
    wcid, wiid, wsec = setup["web"]
    A = f"admin/realms/{realm}/organizations"
    kc.update_realm(realm, {"organizationsEnabled": True})
    assert kc.connection.raw_post(A, data=json.dumps({"name": "Acme", "alias": "acme", "domains": [{"name": "acme.com", "verified": True}], "attributes": {"tier": ["gold"]}})).status_code == 201
    (org,) = kc.connection.raw_get(A).json()
    assert org["alias"] == "acme" and org["domains"][0]["name"] == "acme.com" and org["domains"][0]["verified"] and org["domains"][0]["autoRedirect"] is False
    r = kc.connection.raw_post(A, data=json.dumps({"name": "Beta", "alias": "beta", "domains": [{"name": "beta.com", "identityProviderAlias": "nope"}]}))
    assert r.status_code == 400 and "does not exist in realm" in r.json()["errorMessage"]  # 도메인의 IdP 는 존재하고(그리고 조직에 연결돼) 있어야
    oid = org["id"]
    assert kc.connection.raw_post(f"{A}/{oid}/members", data=json.dumps(alice)).status_code == 201  # 본문은 user id 문자열
    (m,) = kc.connection.raw_get(f"{A}/{oid}/members").json()
    assert m["username"] == "alice" and m["membershipType"] == "UNMANAGED"  # 로컬 계정 = UNMANAGED, IdP 가 만든 계정 = MANAGED
    assert [o["alias"] for o in kc.connection.raw_get(f"{A}/members/{alice}/organizations").json()] == ["acme"]
    H = {"Authorization": f"Bearer {kc.connection.token['access_token']}"}
    assert requests.post(f"{BASE}/{A}/{oid}/members/invite-user", data={"email": "bob@acme.com"}, headers=H, timeout=10).json() == {"errorMessage": "Failed to send invite email"}  # SMTP 없음
    assert {"organization", "saml_organization"} <= {s["name"] for s in kc.get_client_scopes()}  # realm 에 생기는 스코프
    for scope, expect in (("openid", None), ("openid organization", ["acme"]), ("openid organization:acme", ["acme"]), ("openid organization:*", ["acme"])):
        tok = requests.post(token_url(realm), data={"grant_type": "password", "client_id": wcid, "client_secret": wsec, "username": "alice", "password": "pw", "scope": scope}, timeout=10).json()
        assert dec(tok["access_token"]).get("organization") == expect and dec(tok["id_token"]).get("organization") == expect, scope
    assert requests.post(token_url(realm), data={"grant_type": "password", "client_id": wcid, "client_secret": wsec, "username": "alice", "password": "pw", "scope": "openid organization:nope"}, timeout=10).json()["error"] == "invalid_scope"
    pytest.org = oid


def org_login_start(realm, cid):
    s = browser_session()
    r = s.get(f"{BASE}/realms/{realm}/protocol/openid-connect/auth", params={"client_id": cid, "response_type": "code", "redirect_uri": R, "scope": "openid"}, timeout=10)
    return s, r


def inputs(r):
    return [i for i in re.findall(r'<input[^>]*name="(\w+)"', r.text) if i != "credentialId"]


def test_organization_identity_first_login_and_idp_redirect(kc, realm, setup):
    wcid = setup["web"][0]
    oid = pytest.org
    A = f"admin/realms/{realm}/organizations"
    s, r = org_login_start(realm, wcid)
    assert inputs(r) == ["username"]  # identity-first: 사용자명/이메일 먼저
    r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": "alice"}, timeout=10)
    assert inputs(r) == ["password"]
    r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"password": "pw"}, allow_redirects=False, timeout=10)
    assert r.status_code == 302 and r.headers["Location"].startswith(R + "?")
    # 조직 IdP 연결: https 만 받는다. 링크는 autoMembership/membershipType 만 가진다
    kc.create_idp({"alias": "acme-idp", "providerId": "oidc", "enabled": True, "config": {"authorizationUrl": "https://idp.acme.com/auth", "tokenUrl": "https://idp.acme.com/token", "clientId": "x", "clientSecret": "y"}})
    assert kc.connection.raw_post(f"{A}/{oid}/identity-providers", data="acme-idp").status_code == 204
    (link,) = kc.connection.raw_get(f"{A}/{oid}/identity-providers").json()
    assert link["alias"] == "acme-idp" and link["organizationLinks"] == [{"organizationId": oid, "autoMembership": True, "membershipType": "UNMANAGED"}]
    assert requests.put(f"{BASE}/{A}/{oid}/identity-providers/acme-idp", json={"autoMembership": True, "membershipType": "MANAGED"}, headers={"Authorization": f"Bearer {kc.connection.token['access_token']}"}, timeout=10).status_code == 204
    # 모르는 acme.com 이메일: 도메인에 IdP 가 매핑되고 autoRedirect 가 켜져야 조직 IdP 로 리다이렉트 (아니면 비밀번호 단계)
    s, r = org_login_start(realm, wcid)
    r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": "nobody@acme.com"}, allow_redirects=False, timeout=10)
    assert r.status_code == 200 and inputs(r) == ["password"]
    org = kc.connection.raw_get(f"{A}/{oid}").json()
    org["domains"] = [{"name": "acme.com", "verified": True, "autoRedirect": True, "identityProviderAlias": "acme-idp"}]  # 옛 IdP 설정 kc.org.domain/redirect.mode 는 26.8 에서 도메인 쪽으로 옮겨졌다 (PUT 하면 config 에서 사라진다)
    assert kc.connection.raw_put(f"{A}/{oid}", data=json.dumps(org)).status_code == 204
    assert kc.connection.raw_get(f"{A}/{oid}").json()["domains"][0]["identityProviderAlias"] == "acme-idp"
    s, r = org_login_start(realm, wcid)
    r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": "nobody@acme.com"}, allow_redirects=False, timeout=10)
    assert r.status_code == 303 and "/broker/acme-idp/login?" in r.headers["Location"] and "login_hint=nobody%40acme.com" in r.headers["Location"], (r.status_code, r.headers.get("Location"), inputs(r))  # 303 으로 브로커 엔드포인트 + login_hint
    s, r = org_login_start(realm, wcid)
    r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": "other@gmail.com"}, allow_redirects=False, timeout=10)
    assert r.status_code == 200 and inputs(r) == ["password"]  # 다른 도메인은 로컬 비밀번호
    # 멤버 제거 → 클레임 사라짐
    assert kc.connection.raw_delete(f"{A}/{oid}/members/{setup['alice']}").status_code == 204
    tok = requests.post(token_url(realm), data={"grant_type": "password", "client_id": wcid, "client_secret": setup["web"][2], "username": "alice", "password": "pw", "scope": "openid organization"}, timeout=10).json()
    assert "organization" not in dec(tok["access_token"])
