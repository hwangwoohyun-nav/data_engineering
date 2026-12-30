"""03. OIDC/OAuth2 플로우.

- authorization code: 응답 쿼리에 code/state/iss/session_state. public 클라이언트의 code 는 client_id 만으로 교환되므로 PKCE 가 필요하다.
  code 는 1회용이고 재사용하면 400 `Code not valid` + 그 클라이언트 세션이 지워진다(이후 refresh 도 실패).
- PKCE 강제(`pkce.code.challenge.method=S256`): challenge 없는 요청은 `invalid_request`, verifier 틀리면 `PKCE verification failed` 와 함께 code 소각.
- refresh: 기본은 새 refresh token 을 주면서 옛 것도 유효. `revokeRefreshToken` 이면 재사용 감지 시 둘 다 무효.
- prompt/max_age/login_hint/nonce/state, response_mode(query/fragment/form_post), implicit 금지, 오류는 redirect_uri 로 돌아온다(클라이언트가 틀리면 페이지).
- device authorization grant: 클라이언트 속성으로 켜고, pending → slow_down → 브라우저 승인(login + Grant Access) → 토큰, device_code 1회용.
"""
import base64
import hashlib
import re
import secrets
import time
from urllib.parse import urlencode

import jwt
import pytest
import requests

from conftest import BASE, LoginError, browser_login, browser_session, create_client, create_user, exchange_code, form_action, hidden_fields, token_url, well_known

R = "http://127.0.0.1:9/cb"
DEVICE_GRANT = "urn:ietf:params:oauth:grant-type:device_code"


def dec(token):
    return jwt.decode(token, options={"verify_signature": False})


def auth_url(realm, **q):
    return f"{BASE}/realms/{realm}/protocol/openid-connect/auth?" + urlencode(q)


def refresh(realm, client_id, rt, secret=None):
    data = {"grant_type": "refresh_token", "client_id": client_id, "refresh_token": rt}
    if secret:
        data["client_secret"] = secret
    return requests.post(token_url(realm), data=data, timeout=10)


@pytest.fixture(scope="module")
def alice(kc, admin, realm):
    admin.update_realm(realm, {"eventsEnabled": True, "enabledEventTypes": []})
    return create_user(kc, "alice", password="pw")


@pytest.fixture(scope="module")
def spa(kc, alice):
    return create_client(kc, "spa", public=True)


@pytest.fixture(scope="module")
def web(kc, alice):
    return create_client(kc, "web")


def test_authorization_code_public_client_and_code_reuse(kc, realm, alice, spa):
    pub = spa[0]
    code, qs, _ = browser_login(realm, pub, R, "alice", "pw", state="st-1")
    assert sorted(qs) == ["code", "iss", "session_state", "state"] and qs["state"] == "st-1" and qs["iss"] == f"{BASE}/realms/{realm}"
    status, tok = exchange_code(realm, pub, code, R)  # secret 없이, PKCE 없이: code 를 가로채면 누구나 토큰을 받는다
    assert status == 200 and tok["expires_in"] == 300 and tok["refresh_expires_in"] == 1800 and tok["session_state"] == qs["session_state"]
    assert dec(tok["access_token"])["sid"] == qs["session_state"] == dec(tok["refresh_token"])["sid"]
    assert exchange_code(realm, pub, code, R) == (400, {"error": "invalid_grant", "error_description": "Code not valid"})
    assert kc.get_sessions(alice)  # SSO 세션 자체는 남지만
    r = refresh(realm, pub, tok["refresh_token"])
    assert (r.status_code, r.json()["error_description"]) == (400, "Session doesn't have required client")  # 클라이언트 세션이 지워졌다
    assert exchange_code(realm, pub, browser_login(realm, pub, R, "alice", "pw")[0], "http://127.0.0.1:9/other") == \
        (400, {"error": "invalid_grant", "error_description": "Incorrect redirect_uri"})


def test_pkce_enforced(kc, realm, spa):
    pub, pid, _ = spa
    kc.update_client(pid, {"attributes": {"pkce.code.challenge.method": "S256"}})
    with pytest.raises(LoginError, match="invalid_request: Missing parameter: code_challenge_method"):
        browser_login(realm, pub, R, "alice", "pw")
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    with pytest.raises(LoginError, match="code challenge method is not matching"):
        browser_login(realm, pub, R, "alice", "pw", code_challenge=challenge, code_challenge_method="plain")
    code, _, _ = browser_login(realm, pub, R, "alice", "pw", code_challenge=challenge, code_challenge_method="S256")
    assert exchange_code(realm, pub, code, R, code_verifier="x" * 48)[1]["error_description"] == "PKCE verification failed: Code mismatch"
    assert exchange_code(realm, pub, code, R, code_verifier=verifier)[1]["error_description"] == "Code not valid"  # 실패해도 code 는 소각
    code, _, _ = browser_login(realm, pub, R, "alice", "pw", code_challenge=challenge, code_challenge_method="S256")
    assert exchange_code(realm, pub, code, R, code_verifier=verifier)[0] == 200
    kc.update_client(pid, {"attributes": {"pkce.code.challenge.method": ""}})


def test_refresh_token_rotation_and_reuse_detection(admin, realm, web):
    cid, _, secret = web
    code, _, _ = browser_login(realm, cid, R, "alice", "pw")
    _, tok = exchange_code(realm, cid, code, R, secret)
    rt = dec(tok["refresh_token"])
    assert rt["typ"] == "Refresh" and rt["azp"] == cid and "realm_access" not in rt
    r1 = refresh(realm, cid, tok["refresh_token"], secret).json()
    assert sorted(r1) == sorted(tok) and r1["refresh_token"] != tok["refresh_token"] and dec(r1["access_token"])["sid"] == rt["sid"]
    assert refresh(realm, cid, tok["refresh_token"], secret).status_code == 200  # 기본: 옛 refresh token 도 계속 유효
    admin.update_realm(realm, {"revokeRefreshToken": True, "refreshTokenMaxReuse": 0})
    try:
        r2 = refresh(realm, cid, r1["refresh_token"], secret).json()
        r = refresh(realm, cid, r1["refresh_token"], secret)
        assert (r.status_code, r.json()["error_description"]) == (400, "Maximum allowed refresh token reuse exceeded")
        r = refresh(realm, cid, r2["refresh_token"], secret)
        assert r.json()["error_description"] == "Session doesn't have required client"  # 재사용 감지 → 최신 토큰까지 무효(클라이언트 세션 삭제)
    finally:
        admin.update_realm(realm, {"revokeRefreshToken": False})


def test_grant_toggles(kc, realm, web):
    cid, iid, secret = web
    kc.update_client(iid, {"directAccessGrantsEnabled": False})
    r = requests.post(token_url(realm), data={"grant_type": "password", "client_id": cid, "client_secret": secret, "username": "alice", "password": "pw"}, timeout=10)
    assert (r.status_code, r.json()) == (400, {"error": "unauthorized_client", "error_description": "Client not allowed for direct access grants"})
    kc.update_client(iid, {"directAccessGrantsEnabled": True})
    r = requests.post(token_url(realm), data={"grant_type": "client_credentials", "client_id": cid, "client_secret": secret}, timeout=10)
    assert r.status_code == 401 and r.json()["error"] == "unauthorized_client", r.json()  # serviceAccountsEnabled=false
    r = requests.post(token_url(realm), data={"grant_type": "nope", "client_id": cid, "client_secret": secret}, timeout=10)
    assert r.json()["error"] == "unsupported_grant_type"


def test_nonce_state_prompt_max_age_login_hint(realm, web):
    cid, _, secret = web
    s = browser_session()
    code, qs, s = browser_login(realm, cid, R, "alice", "pw", session=s, nonce="n-1", state="s-1")
    idt = dec(exchange_code(realm, cid, code, R, secret)[1]["id_token"])
    assert idt["nonce"] == "n-1" and qs["state"] == "s-1" and "auth_time" in idt
    r = s.get(auth_url(realm, client_id=cid, redirect_uri=R, response_type="code", scope="openid", prompt="none"), allow_redirects=False, timeout=10)
    assert r.status_code == 302 and "code=" in r.headers["Location"]  # SSO 쿠키가 있으면 폼 없이
    r = requests.get(auth_url(realm, client_id=cid, redirect_uri=R, response_type="code", scope="openid", prompt="none", state="x"), allow_redirects=False, timeout=10)
    assert r.headers["Location"].startswith(f"{R}?error=login_required&state=x&iss=")  # 세션이 없으면 오류로 돌아온다
    r = s.get(auth_url(realm, client_id=cid, redirect_uri=R, response_type="code", scope="openid", prompt="login"), allow_redirects=False, timeout=10)
    assert r.status_code == 200 and 'name="password"' in r.text and 'name="username"' not in r.text  # SSO 가 있으면 "재인증" 폼: 사용자는 고정, 비밀번호만
    assert '<input id="kc-attempted-username" value="alice" readonly>' in r.text
    r = s.get(auth_url(realm, client_id=cid, redirect_uri=R, response_type="code", scope="openid", max_age="0"), allow_redirects=False, timeout=10)
    assert r.status_code == 302 and "code=" in r.headers["Location"]  # auth_time 이 같은 초 안이면 max_age=0 도 통과
    time.sleep(2)
    r = s.get(auth_url(realm, client_id=cid, redirect_uri=R, response_type="code", scope="openid", max_age="1"), allow_redirects=False, timeout=10)
    assert r.status_code == 200 and 'name="password"' in r.text  # auth_time + max_age 가 지나면 재인증
    r = requests.get(auth_url(realm, client_id=cid, redirect_uri=R, response_type="code", scope="openid", login_hint="alice"), allow_redirects=False, timeout=10)
    assert 'name="username"' in r.text and 'value="alice"' in r.text  # 새 세션: login_hint 로 username 미리 채움
    r = s.get(auth_url(realm, client_id=cid, redirect_uri=R, response_type="code", scope="openid", prompt="consent"), allow_redirects=False, timeout=10)
    assert r.status_code == 302 and "code=" in r.headers["Location"]  # consentRequired=false 면 prompt=consent 도 그냥 통과


def test_response_modes_types_and_errors(kc, realm, web):
    cid, _, _ = web
    s = browser_session()
    browser_login(realm, cid, R, "alice", "pw", session=s)
    r = s.get(auth_url(realm, client_id=cid, redirect_uri=R, response_type="code", scope="openid", response_mode="fragment"), allow_redirects=False, timeout=10)
    assert r.headers["Location"].startswith(R + "#") and "code=" in r.headers["Location"]
    r = s.get(auth_url(realm, client_id=cid, redirect_uri=R, response_type="code", scope="openid", response_mode="form_post", state="s9"), allow_redirects=False, timeout=10)
    assert r.status_code == 200 and f'<FORM METHOD="POST" ACTION="{R}">' in r.text
    assert set(re.findall(r'NAME="(\w+)"', r.text)) == {"code", "iss", "state", "session_state"}
    r = s.get(auth_url(realm, client_id=cid, redirect_uri=R, response_type="token", scope="openid"), allow_redirects=False, timeout=10)
    assert "error=unauthorized_client" in r.headers["Location"] and "Implicit+flow+is+disabled" in r.headers["Location"]
    r = requests.get(auth_url(realm, client_id=cid, redirect_uri=R, response_type="nope", scope="openid", state="s"), allow_redirects=False, timeout=10)
    assert r.headers["Location"].startswith(f"{R}?error=unsupported_response_type&state=s&iss=")
    r = requests.get(auth_url(realm, client_id=cid, redirect_uri=R, scope="openid"), allow_redirects=False, timeout=10)
    assert "error=invalid_request&error_description=Missing+parameter%3A+response_type" in r.headers["Location"]
    r = requests.get(auth_url(realm, client_id="nope", redirect_uri=R, response_type="code", scope="openid"), allow_redirects=False, timeout=10)
    assert r.status_code == 400 and "Client not found." in r.text  # 클라이언트를 모르면 redirect 할 수 없으니 페이지
    errors = [e["error"] for e in kc.get_events({"type": "LOGIN_ERROR", "max": 10})]
    assert {"client_not_found", "invalid_request", "not_allowed"} <= set(errors)


def test_device_authorization_grant(kc, realm, web):
    cid, iid, secret = web
    dev_url = well_known(realm)["device_authorization_endpoint"]
    r = requests.post(dev_url, data={"client_id": cid, "client_secret": secret}, timeout=10)
    assert r.status_code == 400 and "Device Authorization Grant" in r.json()["error_description"]
    kc.update_client(iid, {"attributes": {"oauth2.device.authorization.grant.enabled": "true"}})
    d = requests.post(dev_url, data={"client_id": cid, "client_secret": secret, "scope": "openid"}, timeout=10).json()
    assert sorted(d) == ["device_code", "expires_in", "interval", "user_code", "verification_uri", "verification_uri_complete"]
    assert d["interval"] == 5 and d["expires_in"] == 600 and re.fullmatch(r"[A-Z]{4}-[A-Z]{4}", d["user_code"])
    assert d["verification_uri"] == f"{BASE}/realms/{realm}/device" and d["verification_uri_complete"].endswith(f"?user_code={d['user_code']}")

    def poll(code=d["device_code"]):
        return requests.post(token_url(realm), data={"grant_type": DEVICE_GRANT, "client_id": cid, "client_secret": secret, "device_code": code}, timeout=10)

    assert poll().json()["error"] == "authorization_pending"
    assert poll().json()["error"] == "slow_down"  # interval 보다 빨리
    assert poll("bogus").json() == {"error": "invalid_grant", "error_description": "Device code not valid"}
    assert 'name="device_user_code"' in requests.get(d["verification_uri"], timeout=10).text  # 코드 입력 페이지
    s = browser_session()
    r = s.get(d["verification_uri_complete"], allow_redirects=False, timeout=10)
    while r.status_code == 302:
        r = s.get(r.headers["Location"], allow_redirects=False, timeout=10)
    assert 'name="username"' in r.text
    r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": "alice", "password": "pw"}, allow_redirects=False, timeout=10)
    assert "execution=OAUTH_GRANT" in r.headers["Location"]  # 로그인 뒤 기기 승인(consent) 페이지
    while r.status_code == 302:
        r = s.get(r.headers["Location"], allow_redirects=False, timeout=10)
    assert "Grant Access to web" in r.text
    r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"accept": ""}, allow_redirects=False, timeout=10)
    assert r.headers["Location"].endswith("/device/status")
    assert "Device Login Successful" in s.get(r.headers["Location"], timeout=10).text
    time.sleep(5.5)
    tok = poll()
    assert tok.status_code == 200, tok.json()
    at = dec(tok.json()["access_token"])
    assert at["azp"] == cid and at["preferred_username"] == "alice" and "sid" in at and "id_token" in tok.json()
    assert poll().json()["error_description"] == "Device code not valid"  # 1회용
