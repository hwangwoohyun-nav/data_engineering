"""04. 토큰 해부와 검증.

- access token 은 realm 의 활성 RSA 키로 서명된 JWT. JWKS(`jwks_uri`) 엔 공개키(sig RSA, enc RSA-OAEP) 만 있고 AES/HMAC 키는 없다.
- 서명 검증(PyJWT + PyJWKClient) 은 Keycloak 과 무관하게 `exp` 까지 통과한다. 로그아웃/취소를 반영하려면 introspection.
- 26.8 introspection: 호출 클라이언트가 토큰 `aud` 에 없으면 `active=false` (로그에 "Client 'x' is not in the token audience").
  `aud` 기본값은 `account` 뿐이라 audience 매퍼 없이는 자기 토큰도 introspect 못 한다.
- 키 로테이션: 높은 priority 의 새 키가 서명하고 옛 키는 JWKS 에 남아 옛 토큰 검증이 된다. active=false → PASSIVE(검증만), enabled=false → JWKS 에서 제거.
- HS256 은 realm HMAC 키로 서명한다(클라이언트 secret 아님). ES256 을 요구하면 EC 키가 자동 생성된다.
- offline token(`scope=offline_access`): typ Offline, 수명은 offline idle(30일), DB offline_flag=1. 관리자 logout/consent revoke 는 offline 도 지운다.
- revocation endpoint: refresh token 취소는 세션 전체, access token 취소는 그 토큰만. notBefore 는 그 전에 발급된 토큰을 모두 무효화("Stale token").
"""
import json
import time

import jwt
import pytest
import requests
from jwt import PyJWKClient

from conftest import create_client, create_user, psql, token_url, well_known


def dec(token):
    return jwt.decode(token, options={"verify_signature": False})


hdr = jwt.get_unverified_header


@pytest.fixture(scope="module")
def alice(kc, admin, realm):
    admin.update_realm(realm, {"eventsEnabled": True, "enabledEventTypes": []})
    return create_user(kc, "alice", password="pw")


@pytest.fixture(scope="module")
def web(kc, alice):
    cid, iid, secret = create_client(kc, "web")
    kc.add_mapper_to_client(iid, {"name": "aud-self", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper",
                                  "config": {"included.client.audience": cid, "access.token.claim": "true"}})  # introspection 을 위해 자기 자신을 aud 에
    return cid, iid, secret


@pytest.fixture(scope="module")
def wk(realm):
    return well_known(realm)


def password(realm, client, scope="openid", **extra):
    cid, _, secret = client
    r = requests.post(token_url(realm), data={"grant_type": "password", "client_id": cid, "client_secret": secret, "username": "alice", "password": "pw", "scope": scope} | extra, timeout=10)
    assert r.status_code == 200, r.text
    return r.json()


def refresh(realm, client, rt):
    cid, _, secret = client
    return requests.post(token_url(realm), data={"grant_type": "refresh_token", "client_id": cid, "client_secret": secret, "refresh_token": rt}, timeout=10)


def introspect(wk, client, token, **extra):
    cid, _, secret = client
    data = {"token": token, "client_id": cid} | extra
    if secret:
        data["client_secret"] = secret
    return requests.post(wk["introspection_endpoint"], data=data, timeout=10)


def verify(wk, token, **kw):
    key = PyJWKClient(wk["jwks_uri"]).get_signing_key_from_jwt(token).key
    return jwt.decode(token, key, algorithms=[hdr(token)["alg"]], issuer=wk["issuer"], **kw)


def test_jwks_and_signature_verification(kc, realm, web, wk):
    tok = password(realm, web)
    h = hdr(tok["access_token"])
    assert h["alg"] == "RS256" and h["typ"] == "JWT" and h["kid"]
    jwks = requests.get(wk["jwks_uri"], timeout=10).json()["keys"]
    assert {(k["kty"], k["alg"], k["use"]) for k in jwks} == {("RSA", "RS256", "sig"), ("RSA", "RSA-OAEP", "enc")}  # 공개키만(순서 불안정)
    assert {(k["algorithm"], k["use"], k["status"]) for k in kc.get_keys()["keys"]} == {("RS256", "SIG", "ACTIVE"), ("RSA-OAEP", "ENC", "ACTIVE"), ("HS512", "SIG", "ACTIVE"), ("AES", "ENC", "ACTIVE")}
    assert h["kid"] == next(k["kid"] for k in kc.get_keys()["keys"] if k["algorithm"] == "RS256")
    claims = verify(wk, tok["access_token"], audience=web[0])
    assert claims["preferred_username"] == "alice" and sorted(claims["aud"]) == sorted([web[0], "account"])
    with pytest.raises(jwt.InvalidAudienceError):
        verify(wk, tok["access_token"], audience="someone-else")
    with pytest.raises(jwt.InvalidIssuerError):
        jwt.decode(tok["access_token"], PyJWKClient(wk["jwks_uri"]).get_signing_key_from_jwt(tok["access_token"]).key, algorithms=["RS256"], audience=web[0], issuer="http://other/realms/x")
    idt = verify(wk, tok["id_token"], audience=web[0])
    assert idt["typ"] == "ID" and idt["sid"] == claims["sid"] and "scope" not in idt


def test_introspection_requires_client_in_audience(kc, realm, web, wk):
    tok = password(realm, web)
    body = introspect(wk, web, tok["access_token"]).json()
    assert body["active"] is True and body["client_id"] == web[0] and body["username"] == "alice" and body["typ"] == "Bearer" and body["sid"]
    assert introspect(wk, web, tok["refresh_token"]).json()["typ"] == "Refresh"
    assert introspect(wk, web, "garbage").json() == {"active": False}
    other = create_client(kc, "other")
    assert introspect(wk, other, tok["access_token"]).json() == {"active": False}  # other 는 aud 에 없다
    tok2 = password(realm, other)
    assert dec(tok2["access_token"])["aud"] == "account"
    assert introspect(wk, other, tok2["access_token"]).json() == {"active": False}  # 자기 토큰인데도 aud 에 없으면 inactive
    assert introspect(wk, web, tok2["access_token"]).json() == {"active": False}  # 서버 로그: INTROSPECT_TOKEN_ERROR "Client 'web' is not in the token audience"
    pub = create_client(kc, "spa", public=True)
    r = introspect(wk, pub, tok["access_token"])
    assert (r.status_code, r.json()["error_description"]) == (403, "Client not allowed.")  # public 클라이언트는 introspect 불가


def test_logout_does_not_invalidate_signed_token(realm, web, wk):
    tok = password(realm, web)
    cid, _, secret = web
    r = requests.post(wk["end_session_endpoint"], data={"client_id": cid, "client_secret": secret, "refresh_token": tok["refresh_token"]}, timeout=10)
    assert r.status_code == 204
    assert verify(wk, tok["access_token"], audience=cid)["preferred_username"] == "alice"  # 서명/exp 만 보는 리소스 서버는 여전히 받아들인다
    assert introspect(wk, web, tok["access_token"]).json() == {"active": False}
    r = requests.get(wk["userinfo_endpoint"], headers={"Authorization": f"Bearer {tok['access_token']}"}, timeout=10)
    assert r.status_code == 401 and 'error="invalid_token"' in r.headers["WWW-Authenticate"]
    assert refresh(realm, web, tok["refresh_token"]).json()["error_description"] == "Session not active"


def test_lifespans_and_expiry(admin, kc, realm, web, wk):
    cid, iid, _ = web
    tok = password(realm, web)
    at = dec(tok["access_token"])
    assert at["exp"] - at["iat"] == tok["expires_in"] == 300 and tok["refresh_expires_in"] == 1800  # realm accessTokenLifespan / ssoSessionIdleTimeout
    kc.update_client(iid, {"attributes": {"access.token.lifespan": "30"}})
    assert password(realm, web)["expires_in"] == 30  # 클라이언트 override
    kc.update_client(iid, {"attributes": {"access.token.lifespan": ""}})
    admin.update_realm(realm, {"accessTokenLifespan": 2})
    try:
        tok = password(realm, web)
        time.sleep(3)
        with pytest.raises(jwt.ExpiredSignatureError):
            verify(wk, tok["access_token"], audience=cid)
        assert introspect(wk, web, tok["access_token"]).json() == {"active": False}
        assert refresh(realm, web, tok["refresh_token"]).status_code == 200  # refresh token 은 따로 산다
    finally:
        admin.update_realm(realm, {"accessTokenLifespan": 300})


def test_key_rotation(kc, realm, web, wk):
    tok = password(realm, web)
    old_kid = hdr(tok["access_token"])["kid"]
    old_prov = next(k["providerId"] for k in kc.get_keys()["keys"] if k.get("kid") == old_kid)
    new_prov = kc.create_component({"name": "rsa-new", "providerId": "rsa-generated", "providerType": "org.keycloak.keys.KeyProvider",
                                    "config": {"priority": ["200"], "algorithm": ["RS256"], "keySize": ["2048"]}})
    new_kid = hdr(password(realm, web)["access_token"])["kid"]
    jwks_kids = lambda: {k["kid"] for k in requests.get(wk["jwks_uri"], timeout=10).json()["keys"]}  # noqa: E731
    assert new_kid != old_kid and {old_kid, new_kid} <= jwks_kids()  # 높은 priority 가 서명, 옛 키는 남는다
    assert verify(wk, tok["access_token"], audience=web[0])["azp"] == web[0]  # 옛 토큰은 kid 로 옛 키를 찾아 검증
    comp = kc.get_component(old_prov)
    comp["config"]["active"] = ["false"]
    kc.update_component(old_prov, comp)
    assert old_kid in jwks_kids() and next(k["status"] for k in kc.get_keys()["keys"] if k.get("kid") == old_kid) == "PASSIVE"  # 검증 전용
    comp["config"]["enabled"] = ["false"]
    kc.update_component(old_prov, comp)
    assert old_kid not in jwks_kids() and old_kid in {k.get("kid") for k in kc.get_keys()["keys"]}  # JWKS 에서 사라지고 Admin 엔 DISABLED 로 남는다
    assert introspect(wk, web, tok["access_token"]).json() == {"active": False}
    with pytest.raises(jwt.PyJWKClientError):  # kid 를 못 찾는다
        PyJWKClient(wk["jwks_uri"]).get_signing_key_from_jwt(tok["access_token"])
    kc.delete_component(old_prov)
    kc.delete_component(new_prov)  # 뒤 테스트는 다시 자동 생성된 키를 쓴다 (활성 RS256 키가 없으면 realm 이 하나 만든다)
    assert hdr(password(realm, web)["access_token"])["kid"] not in (old_kid, new_kid)


def test_signature_algorithms(kc, realm, web, wk):
    cid, iid, secret = web
    try:
        kc.update_client(iid, {"attributes": {"access.token.signed.response.alg": "ES256"}})
        tok = password(realm, web)
        assert hdr(tok["access_token"])["alg"] == "ES256" and hdr(tok["id_token"])["alg"] == "RS256"  # ID token 은 별도 설정
        assert ("ES256", -100) in {(k["algorithm"], k["providerPriority"]) for k in kc.get_keys()["keys"]}  # 요구한 알고리즘의 키를 자동 생성(낮은 priority)
        assert verify(wk, tok["access_token"], audience=cid)["azp"] == cid
        kc.update_client(iid, {"attributes": {"access.token.signed.response.alg": "HS256", "id.token.signed.response.alg": "ES256"}})
        tok = password(realm, web)
        assert hdr(tok["access_token"])["alg"] == "HS256" and hdr(tok["id_token"])["alg"] == "ES256"
        key = next(k for k in kc.get_keys()["keys"] if k.get("kid") == hdr(tok["access_token"])["kid"])
        assert (key["algorithm"], key["providerPriority"], key["type"]) == ("HS256", -100, "OCT")  # realm 의 HMAC 키(자동 생성)
        with pytest.raises(jwt.InvalidSignatureError):
            jwt.decode(tok["access_token"], secret, algorithms=["HS256"], audience=cid)  # 클라이언트 secret 으로는 못 푼다
        assert introspect(wk, web, tok["access_token"]).json()["active"] is True  # 대칭키 토큰은 introspection 으로만
    finally:
        kc.update_client(iid, {"attributes": {"access.token.signed.response.alg": "", "id.token.signed.response.alg": ""}})


def test_lightweight_access_token(kc, realm, web, wk):
    cid, iid, _ = web
    kc.update_client(iid, {"attributes": {"client.use.lightweight.access.token.enabled": "true"}})
    try:
        tok = password(realm, web)
        assert sorted(dec(tok["access_token"])) == ["azp", "exp", "iat", "iss", "jti", "scope", "sid", "typ"]  # sub/aud/preferred_username 도 없다
        body = introspect(wk, web, tok["access_token"]).json()
        assert body["active"] and body["preferred_username"] == "alice" and body["sub"] and "realm_access" in body  # 전체 클레임은 introspection 에서
    finally:
        kc.update_client(iid, {"attributes": {"client.use.lightweight.access.token.enabled": "false"}})


def test_offline_tokens(kc, realm, alice, web, wk):
    cid, iid, secret = web
    tok = password(realm, web, scope="openid offline_access")
    rt = dec(tok["refresh_token"])
    assert rt["typ"] == "Offline" and tok["refresh_expires_in"] == 2592000 and rt["exp"] - rt["iat"] == 2592000  # offlineSessionIdleTimeout 30일
    assert "offline_access" in tok["scope"].split()
    (realm_id,) = psql(f"select id from realm where name = '{realm}'")[0]
    assert ["1"] in [r[:1] for r in psql(f"select offline_flag from offline_user_session where realm_id = '{realm_id}' and user_id = '{alice}'")]
    offline = kc.connection.raw_get(f"admin/realms/{realm}/users/{alice}/offline-sessions/{iid}").json()
    assert [s["clients"] for s in offline] == [{iid: cid}]
    online = password(realm, web)
    r = requests.post(wk["end_session_endpoint"], data={"client_id": cid, "client_secret": secret, "refresh_token": online["refresh_token"]}, timeout=10)
    assert r.status_code == 204 and refresh(realm, web, tok["refresh_token"]).status_code == 200  # 온라인 세션 로그아웃은 offline 과 무관
    kc.user_logout(alice)
    assert refresh(realm, web, tok["refresh_token"]).json()["error_description"] == "Offline user session not found"  # 관리자 "모두 로그아웃" 은 offline 도 지운다
    tok = password(realm, web, scope="openid offline_access")
    kc.revoke_consent(alice, cid)
    assert refresh(realm, web, tok["refresh_token"]).json()["error_description"] == "Offline user session not found"


def test_revocation_endpoint(realm, web, wk):
    cid, _, secret = web
    tok = password(realm, web)
    assert requests.post(wk["revocation_endpoint"], data={"token": tok["refresh_token"], "client_id": cid, "client_secret": secret}, timeout=10).status_code == 200
    assert refresh(realm, web, tok["refresh_token"]).json()["error_description"] == "Session not active"
    assert introspect(wk, web, tok["access_token"]).json() == {"active": False}  # refresh token 취소 = 세션 종료 → access token 도 inactive
    tok = password(realm, web)
    assert requests.post(wk["revocation_endpoint"], data={"token": tok["access_token"], "client_id": cid, "client_secret": secret}, timeout=10).status_code == 200
    assert introspect(wk, web, tok["access_token"]).json() == {"active": False}
    assert requests.get(wk["userinfo_endpoint"], headers={"Authorization": f"Bearer {tok['access_token']}"}, timeout=10).status_code == 401
    assert refresh(realm, web, tok["refresh_token"]).status_code == 200  # access token 만 취소: 세션은 산다
    assert verify(wk, tok["access_token"], audience=cid)  # 서명 검증만 하는 쪽엔 여전히 유효


def test_not_before(admin, kc, realm, web, wk):
    cid, iid, _ = web
    tok = password(realm, web)
    time.sleep(1.1)
    now = int(time.time())
    admin.update_realm(realm, {"notBefore": now})
    try:
        assert introspect(wk, web, tok["access_token"]).json() == {"active": False}
        assert refresh(realm, web, tok["refresh_token"]).json()["error_description"] == "Stale token"
        assert password(realm, web)["not-before-policy"] == now  # 새 토큰 응답에 정책 시각이 실린다
    finally:
        admin.update_realm(realm, {"notBefore": 0})
    tok = password(realm, web)
    time.sleep(1.1)
    assert kc.connection.raw_post(f"admin/realms/{realm}/clients/{iid}/push-revocation", data={}).status_code == 200  # admin URL 이 있는 앱에 밀어 넣기만 한다
    assert introspect(wk, web, tok["access_token"]).json()["active"] is True
    kc.connection.raw_put(f"admin/realms/{realm}/clients/{iid}", data=json.dumps(kc.get_client(iid) | {"notBefore": int(time.time())}))
    try:
        assert introspect(wk, web, tok["access_token"]).json() == {"active": False}  # 클라이언트 단위 notBefore
        assert refresh(realm, web, tok["refresh_token"]).json()["error_description"] == "Stale token"
    finally:
        kc.connection.raw_put(f"admin/realms/{realm}/clients/{iid}", data=json.dumps(kc.get_client(iid) | {"notBefore": 0}))
