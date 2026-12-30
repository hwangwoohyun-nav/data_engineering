"""05. 세션과 로그아웃.

- SSO 세션(사용자당 하나, `sid`) 아래에 클라이언트 세션이 붙는다. 쿠키 KEYCLOAK_IDENTITY/KEYCLOAK_SESSION/AUTH_SESSION_ID.
- idle/max: realm `ssoSessionIdleTimeout`(1800)/`ssoSessionMaxLifespan`(36000) 이 refresh token 수명. 클라이언트 `client.session.idle.timeout` 은 그 클라이언트 세션만.
- Admin API: 사용자 세션 조회, 세션 하나 삭제(`DELETE /sessions/{id}`), 사용자 전체 로그아웃, 클라이언트 세션 통계.
- RP-initiated logout: `id_token_hint` + 등록된 `post_logout_redirect_uri` → 302, 없으면 확인 페이지. refresh_token POST 는 클라이언트 인증.
- back-channel logout: 클라이언트 `backchannel.logout.url` 로 `logout_token`(typ logout+jwt, sid, events) POST. 수신기가 죽어도 로그아웃은 204.
- front-channel: 로그아웃 페이지에 iframe `<frontchannel.logout.url>?sid&iss`.
- remember me: 체크박스 → KEYCLOAK_REMEMBER_ME 쿠키 + `ssoSessionIdleTimeoutRememberMe`.
- 사용자당 세션 수 제한은 인증 플로우의 "User session count limiter"(forms 서브플로우 안, REQUIRED).
- 지속 세션(persistent-user-sessions, 26 기본): Keycloak 재시작 뒤에도 online/offline 세션 유지.
"""
import json
import re
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlencode

import jwt
import pytest
import requests

from conftest import BASE, browser_login, browser_session, create_client, create_user, exchange_code, hidden_fields, form_action, login_code_flow, page_error, psql, submit_form, token_url, wait_for, well_known

R = "http://127.0.0.1:9/cb"
HOST_BIND = "172.17.0.1"  # 컨테이너의 host.docker.internal (docker 기본 브리지 게이트웨이)
RECV_PORT = 19199


def dec(token):
    return jwt.decode(token, options={"verify_signature": False})


@pytest.fixture(scope="module")
def alice(kc, admin, realm):
    admin.update_realm(realm, {"eventsEnabled": True, "enabledEventTypes": []})
    return create_user(kc, "alice", password="pw")


@pytest.fixture(scope="module")
def web(kc, alice):
    return create_client(kc, "web")


@pytest.fixture(scope="module")
def app2(kc, alice):
    return create_client(kc, "app2")


@pytest.fixture(scope="module")
def wk(realm):
    return well_known(realm)


@pytest.fixture(scope="module")
def receiver():
    """back-channel/front-channel 로그아웃 수신기. Keycloak 컨테이너가 host.docker.internal:19199 로 부른다."""
    received = []

    class H(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0))).decode()
            received.append((self.path, {k: v[0] for k, v in parse_qs(body).items()}))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *_):
            pass

    srv = HTTPServer((HOST_BIND, RECV_PORT), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield received
    srv.shutdown()


def refresh(realm, client, rt):
    cid, _, secret = client
    return requests.post(token_url(realm), data={"grant_type": "refresh_token", "client_id": cid, "client_secret": secret, "refresh_token": rt}, timeout=10)


def auth_get(s, realm, cid, **params):
    q = {"client_id": cid, "redirect_uri": R, "response_type": "code", "scope": "openid"} | params
    return s.get(f"{BASE}/realms/{realm}/protocol/openid-connect/auth?{urlencode(q)}", allow_redirects=False, timeout=10)


def test_sso_session_and_client_sessions(admin, kc, realm, alice, web, app2):
    assert {k: admin.get_realm(realm)[k] for k in ("ssoSessionIdleTimeout", "ssoSessionMaxLifespan", "clientSessionIdleTimeout", "clientSessionMaxLifespan", "offlineSessionIdleTimeout")} == \
        {"ssoSessionIdleTimeout": 1800, "ssoSessionMaxLifespan": 36000, "clientSessionIdleTimeout": 0, "clientSessionMaxLifespan": 0, "offlineSessionIdleTimeout": 2592000}
    s = browser_session()
    code, qs, _ = browser_login(realm, web[0], R, "alice", "pw", session=s)
    _, tok = exchange_code(realm, web[0], code, R, web[2])
    code2, _, _ = browser_login(realm, app2[0], R, "alice", "pw", session=s)  # SSO 쿠키로 폼 없이
    _, tok2 = exchange_code(realm, app2[0], code2, R, app2[2])
    assert dec(tok["access_token"])["sid"] == dec(tok2["access_token"])["sid"] == qs["session_state"]  # 하나의 SSO 세션
    assert {c.name for c in s.cookies} >= {"AUTH_SESSION_ID", "KEYCLOAK_IDENTITY", "KEYCLOAK_SESSION", "KC_AUTH_SESSION_HASH"}
    sessions = kc.get_sessions(alice)
    assert [(x["id"], sorted(x["clients"].values()), x["rememberMe"]) for x in sessions] == [(qs["session_state"], ["app2", "web"], False)]
    assert [sorted(x["clients"].values()) for x in kc.get_client_all_sessions(web[1])] == [["app2", "web"]]
    assert {(x["clientId"], x["active"], x["offline"]) for x in kc.get_client_sessions_stats()} == {("web", "1", "0"), ("app2", "1", "0")}
    # 세션 하나 삭제(DELETE /sessions/{id}): 쿠키도 죽는다
    assert kc.connection.raw_delete(f"admin/realms/{realm}/sessions/{qs['session_state']}").status_code == 204
    assert kc.get_sessions(alice) == []
    assert refresh(realm, web, tok["refresh_token"]).json()["error_description"] == "Session not active"
    assert refresh(realm, app2, tok2["refresh_token"]).json()["error_description"] == "Session not active"
    assert auth_get(s, realm, web[0]).status_code == 200  # 다시 로그인 폼


def test_client_session_idle_is_per_client(kc, realm, alice, web, app2):
    s = browser_session()
    code, _, _ = browser_login(realm, web[0], R, "alice", "pw", session=s)
    _, tok = exchange_code(realm, web[0], code, R, web[2])
    kc.update_client(app2[1], {"attributes": {"client.session.idle.timeout": "2"}})
    try:
        code2, _, _ = browser_login(realm, app2[0], R, "alice", "pw", session=s)
        _, tok2 = exchange_code(realm, app2[0], code2, R, app2[2])
        assert tok2["refresh_expires_in"] == 2 and tok["refresh_expires_in"] == 1800
        time.sleep(3.5)
        assert refresh(realm, app2, tok2["refresh_token"]).json()["error_description"] == "Token is not active"
        assert sorted(kc.get_sessions(alice)[0]["clients"].values()) == ["web"]  # app2 클라이언트 세션만 사라지고 SSO 세션은 산다
        assert refresh(realm, web, tok["refresh_token"]).status_code == 200
    finally:
        kc.update_client(app2[1], {"attributes": {"client.session.idle.timeout": ""}})
        kc.user_logout(alice)


def test_sso_max_lifespan(admin, kc, realm, alice, web):
    admin.update_realm(realm, {"ssoSessionMaxLifespan": 3})
    try:
        tok = login_code_flow(realm, web[0], R, "alice", "pw", web[2])
        assert tok["expires_in"] == 3 and tok["refresh_expires_in"] == 3  # access token 도 세션 수명에 잘린다
        time.sleep(4)
        assert refresh(realm, web, tok["refresh_token"]).json()["error_description"] == "Token is not active"
        assert kc.get_sessions(alice) == []
    finally:
        admin.update_realm(realm, {"ssoSessionMaxLifespan": 36000})
        kc.user_logout(alice)


def test_rp_initiated_logout(kc, realm, alice, web, wk):
    cid, iid, secret = web
    s = browser_session()
    tok = login_code_flow(realm, cid, R, "alice", "pw", secret)
    code, _, _ = browser_login(realm, cid, R, "alice", "pw", session=s)
    _, tok = exchange_code(realm, cid, code, R, secret)
    r = s.get(wk["end_session_endpoint"] + "?" + urlencode({"id_token_hint": tok["id_token"], "post_logout_redirect_uri": "http://127.0.0.1:9/bye"}), allow_redirects=False, timeout=10)
    assert r.status_code == 400 and "Invalid redirect uri" in r.text  # 등록 안 된 post_logout_redirect_uri
    assert len(kc.get_sessions(alice)) >= 1
    kc.update_client(iid, {"attributes": {"post.logout.redirect.uris": "http://127.0.0.1:9/bye"}})
    r = s.get(wk["end_session_endpoint"] + "?" + urlencode({"id_token_hint": tok["id_token"], "post_logout_redirect_uri": "http://127.0.0.1:9/bye", "state": "xyz"}), allow_redirects=False, timeout=10)
    assert (r.status_code, r.headers["Location"]) == (302, "http://127.0.0.1:9/bye?state=xyz")
    assert kc.get_sessions(alice) == [] or all(x["id"] != dec(tok["id_token"])["sid"] for x in kc.get_sessions(alice))
    assert "LOGOUT" in {e["type"] for e in kc.get_events({"max": 3})}
    # 파라미터 없이: 확인 페이지
    code, _, _ = browser_login(realm, cid, R, "alice", "pw", session=s)
    r = s.get(wk["end_session_endpoint"], allow_redirects=False, timeout=10)
    assert r.status_code == 200 and 'name="confirmLogout"' in r.text and "session_code" in hidden_fields(r.text)
    r2 = s.post(form_action(r.text), data=hidden_fields(r.text) | {"confirmLogout": "Logout"}, allow_redirects=False, timeout=10)
    assert r2.status_code == 200 and "You are logged out" in r2.text
    assert all(x["id"] != dec(tok["id_token"])["sid"] for x in kc.get_sessions(alice))
    # refresh_token POST (클라이언트 인증) 는 브라우저 없이
    tok = login_code_flow(realm, cid, R, "alice", "pw", secret)
    r = requests.post(wk["end_session_endpoint"], data={"client_id": cid, "client_secret": secret, "refresh_token": tok["refresh_token"]}, timeout=10)
    assert r.status_code == 204 and refresh(realm, web, tok["refresh_token"]).json()["error_description"] == "Session not active"
    kc.user_logout(alice)


def test_backchannel_and_frontchannel_logout(kc, realm, alice, web, app2, wk, receiver):
    cid, iid, secret = web
    kc.update_client(iid, {"attributes": {"backchannel.logout.url": f"http://host.docker.internal:{RECV_PORT}/bcl", "backchannel.logout.session.required": "true", "post.logout.redirect.uris": "+"}})  # "+" = redirect URIs 와 같게
    kc.update_client(app2[1], {"frontchannelLogout": True, "attributes": {"frontchannel.logout.url": f"http://host.docker.internal:{RECV_PORT}/fcl"}})
    s = browser_session()
    code, qs, _ = browser_login(realm, cid, R, "alice", "pw", session=s)
    _, tok = exchange_code(realm, cid, code, R, secret)
    code2, _, _ = browser_login(realm, app2[0], R, "alice", "pw", session=s)
    exchange_code(realm, app2[0], code2, R, app2[2])
    kc.user_logout(alice)  # 관리자 로그아웃도 back-channel 을 부른다
    wait_for(lambda: len(receiver) >= 1, what="backchannel logout")
    path, body = receiver.pop()
    assert path == "/bcl" and list(body) == ["logout_token"]
    lt = body["logout_token"]
    assert jwt.get_unverified_header(lt)["typ"] == "logout+jwt"
    claims = dec(lt)
    assert claims["typ"] == "Logout" and claims["aud"] == cid and claims["sub"] == alice and claims["sid"] == qs["session_state"] and claims["iss"] == wk["issuer"]
    assert claims["events"] == {"http://schemas.openid.net/event/backchannel-logout": {}} and "jti" in claims and "nonce" not in claims
    assert claims["exp"] - claims["iat"] == 120
    # 앞 채널 클라이언트가 세션에 있으면 RP 로그아웃 응답은 iframe 페이지
    code, qs, _ = browser_login(realm, cid, R, "alice", "pw", session=s)
    _, tok = exchange_code(realm, cid, code, R, secret)
    code2, _, _ = browser_login(realm, app2[0], R, "alice", "pw", session=s)
    exchange_code(realm, app2[0], code2, R, app2[2])
    r = s.get(wk["end_session_endpoint"] + "?" + urlencode({"id_token_hint": tok["id_token"], "post_logout_redirect_uri": R}), allow_redirects=False, timeout=10)
    assert r.status_code == 200
    (src,) = re.findall(r'<iframe[^>]*src="([^"]+)"', r.text)
    assert src.startswith(f"http://host.docker.internal:{RECV_PORT}/fcl?sid={qs['session_state']}&amp;iss=")
    wait_for(lambda: len(receiver) >= 1, what="backchannel logout on RP logout")
    assert receiver.pop()[0] == "/bcl" and kc.get_sessions(alice) == []
    # 수신기가 죽어 있어도 로그아웃은 성공한다
    kc.update_client(iid, {"attributes": {"backchannel.logout.url": f"http://host.docker.internal:{RECV_PORT + 1}/bcl"}})
    tok = login_code_flow(realm, cid, R, "alice", "pw", secret)
    r = requests.post(wk["end_session_endpoint"], data={"client_id": cid, "client_secret": secret, "refresh_token": tok["refresh_token"]}, timeout=10)
    assert r.status_code == 204 and kc.get_sessions(alice) == [] and receiver == []
    kc.update_client(iid, {"attributes": {"backchannel.logout.url": ""}})
    kc.update_client(app2[1], {"frontchannelLogout": False, "attributes": {"frontchannel.logout.url": ""}})


def test_remember_me(admin, kc, realm, alice, web):
    cid, _, secret = web
    s = browser_session()
    r = auth_get(s, realm, cid)
    assert 'name="rememberMe"' not in r.text
    admin.update_realm(realm, {"rememberMe": True, "ssoSessionIdleTimeoutRememberMe": 7200})
    try:
        r = auth_get(s, realm, cid)
        assert 'name="rememberMe"' in r.text
        code, _, _ = submit_form(s, r.text, {"username": "alice", "password": "pw", "rememberMe": "on"}, R)
        _, tok = exchange_code(realm, cid, code, R, secret)
        assert tok["refresh_expires_in"] == 7200
        assert next(x for x in kc.get_sessions(alice) if x["id"] == dec(tok["id_token"])["sid"])["rememberMe"] is True
        remember = next(c for c in s.cookies if c.name == "KEYCLOAK_REMEMBER_ME")
        assert remember.value == '"username:alice"' and remember.expires > time.time() + 86400 * 300  # 1년짜리 username 기억 쿠키
        assert next(c for c in s.cookies if c.name == "KEYCLOAK_IDENTITY").expires >= time.time() + 7000  # 세션 쿠키가 아니라 만료가 있는 쿠키
    finally:
        admin.update_realm(realm, {"rememberMe": False})
        kc.user_logout(alice)


def test_user_session_limit(admin, kc, realm, alice, web):
    cid, _, secret = web
    kc.user_logout(alice)
    assert kc.get_sessions(alice) == []
    kc.copy_authentication_flow({"newName": "browser-limited"}, "browser")  # python-keycloak 은 (payload, alias) 순서
    kc.create_authentication_flow_execution({"provider": "user-session-limits"}, "browser-limited forms")  # 서브플로우 alias 는 "<flow> forms"
    ex = next(e for e in kc.get_authentication_flow_executions("browser-limited") if e.get("providerId") == "user-session-limits")
    assert (ex["displayName"], ex["requirement"], ex["level"]) == ("User session count limiter", "DISABLED", 1)
    assert kc.connection.raw_put(f"admin/realms/{realm}/authentication/flows/browser-limited forms/executions", data=json.dumps(ex | {"requirement": "REQUIRED"})).status_code == 204
    r = kc.connection.raw_post(f"admin/realms/{realm}/authentication/executions/{ex['id']}/config",
                               data=json.dumps({"alias": "limit1", "config": {"userRealmLimit": "1", "userClientLimit": "0", "behavior": "Deny new session", "errorMessage": "too many sessions"}}))
    assert r.status_code == 201
    admin.update_realm(realm, {"browserFlow": "browser-limited"})
    try:
        code, _, _ = browser_login(realm, cid, R, "alice", "pw", session=browser_session())
        assert code
        s2 = browser_session()
        code2, page, _ = submit_form(s2, auth_get(s2, realm, cid).text, {"username": "alice", "password": "pw"}, R)
        assert code2 is None and "too many sessions" in page
        assert len(kc.get_sessions(alice)) == 1
        assert kc.get_events({"type": "LOGIN_ERROR", "max": 1})[0]["error"] == "generic_authentication_error"
        tok = requests.post(token_url(realm), data={"grant_type": "password", "client_id": cid, "client_secret": secret, "username": "alice", "password": "pw"}, timeout=10)
        assert tok.status_code == 200 and len(kc.get_sessions(alice)) == 2  # direct grant 플로우엔 제한이 없다
        cfg = kc.get_authenticator_config(next(e for e in kc.get_authentication_flow_executions("browser-limited") if e.get("providerId") == "user-session-limits")["authenticationConfig"])
        cfg["config"]["behavior"] = "Terminate oldest session"
        kc.update_authenticator_config(cfg, cfg["id"])
        old = {x["id"] for x in kc.get_sessions(alice)}
        code3, _, _ = browser_login(realm, cid, R, "alice", "pw", session=browser_session())
        new = {x["id"] for x in kc.get_sessions(alice)}
        assert code3 and len(new) == 1 and not (old & new)  # 초과분(2개) 을 모두 끊고 새 세션만 남는다
    finally:
        admin.update_realm(realm, {"browserFlow": "browser"})
        kc.user_logout(alice)


def test_sessions_survive_restart(kc, realm, alice, web, server):
    cid, _, secret = web
    tok = login_code_flow(realm, cid, R, "alice", "pw", secret)
    off = requests.post(token_url(realm), data={"grant_type": "password", "client_id": cid, "client_secret": secret, "username": "alice", "password": "pw", "scope": "openid offline_access"}, timeout=10).json()
    assert sorted(psql(f"select offline_flag from offline_user_session where user_id = '{alice}'")) == [["0"], ["1"]]  # online 도 같은 테이블(persistent-user-sessions)
    subprocess.run(["docker", "restart", "learn-keycloak"], check=True, capture_output=True, timeout=120)

    def up():
        try:
            return requests.get(f"{BASE}/realms/master", timeout=3).status_code == 200
        except requests.ConnectionError:
            return False
    wait_for(up, timeout=180, interval=1, what="keycloak restart")
    kc.connection.get_token()
    assert len(kc.get_sessions(alice)) == 1  # online 세션 (offline 은 별도 목록)
    assert len(kc.connection.raw_get(f"admin/realms/{realm}/users/{alice}/offline-sessions/{web[1]}").json()) == 1
    assert refresh(realm, web, tok["refresh_token"]).status_code == 200
    assert refresh(realm, web, off["refresh_token"]).status_code == 200
    kc.user_logout(alice)
