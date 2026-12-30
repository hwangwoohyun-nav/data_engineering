"""12. 애플리케이션 연계: FastAPI (app/fastapi_app.py).

uvicorn 으로 앱을 docker 브리지 게이트웨이(172.17.0.1, 컨테이너의 host.docker.internal) 에 띄우고, requests 세션을 "브라우저" 로 써서
실제 HTTP 로 code flow → 세션 쿠키 → 리소스 서버(bearer) → 갱신 → back-channel logout 까지 돈다.
- RP: Authlib `authorize_redirect`(state/nonce) → Keycloak 로그인 → `/callback` 에서 code 교환 + id_token 검증 → 서버 세션 + HttpOnly 쿠키.
- 리소스 서버: PyJWKClient 로 서명 검증(JWKS 캐시, 모르는 kid 면 한 번 더 받아온다), iss/aud/typ 검사, 역할 가드. Keycloak 에 매 요청 묻지 않는다 → 로그아웃된 토큰도 exp 까지 통과(그게 싫으면 introspection).
- 토큰 갱신: 만료 직전 refresh_token 으로 갱신. 서비스 간 호출: client_credentials. 게이트웨이: 세션 쿠키 → bearer 릴레이.
"""
import json
import os
import socket
import sys
import threading
import time
from urllib.parse import parse_qs, urlparse

import jwt
import pytest
import requests

from conftest import BASE, browser_session, create_client, create_user, form_action, hidden_fields, token_url

HOST_BIND = "172.17.0.1"  # docker 기본 브리지 게이트웨이 = 컨테이너의 host.docker.internal


def dec(token):
    return jwt.decode(token, options={"verify_signature": False})


@pytest.fixture(scope="module")
def web(kc, admin, realm):
    """Keycloak 쪽 준비: confidential client web(+service account, audience=api, back-channel logout), 역할, 사용자."""
    with socket.socket() as s:
        s.bind((HOST_BIND, 0))
        port = s.getsockname()[1]
    self_url = f"http://{HOST_BIND}:{port}"
    cid, iid, secret = create_client(kc, "web", redirect=f"{self_url}/*", serviceAccountsEnabled=True,
                                     attributes={"backchannel.logout.url": f"http://host.docker.internal:{port}/backchannel-logout", "backchannel.logout.session.required": "true", "post.logout.redirect.uris": "+"})
    kc.add_mapper_to_client(iid, {"name": "aud-api", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper", "config": {"included.custom.audience": "api", "access.token.claim": "true"}})
    kc.create_realm_role({"name": "admin"})
    users = {u: create_user(kc, u, password="pw") for u in ("alice", "bob")}
    kc.assign_realm_roles(users["bob"], [kc.get_realm_role("admin")])
    return {"cid": cid, "iid": iid, "secret": secret, "port": port, "self": self_url, "users": users}


@pytest.fixture(scope="module")
def srv(web, realm):
    """uvicorn 을 스레드로. 환경 변수는 import 전에."""
    os.environ.update({"KC_BASE": BASE, "KC_REALM": realm, "KC_CLIENT_ID": web["cid"], "KC_CLIENT_SECRET": web["secret"], "KC_API_AUDIENCE": "api", "KC_SELF_URL": web["self"]})
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
    import uvicorn
    from fastapi_app import app
    server = uvicorn.Server(uvicorn.Config(app, host=HOST_BIND, port=web["port"], log_level="warning"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    for _ in range(100):
        try:
            requests.get(f"{web['self']}/logged-out", timeout=1)
            break
        except requests.ConnectionError:
            time.sleep(0.1)
    yield web["self"]
    server.should_exit = True
    t.join(timeout=10)


def browser_code_flow(srv, username, password="pw", s=None, **params):
    """브라우저처럼: /login → Keycloak → 폼 → /callback → /me. 반환 (세션, 마지막 응답)."""
    s = s or browser_session()
    r = s.get(f"{srv}/login", params=params, allow_redirects=False, timeout=10)
    assert r.status_code == 302 and "/protocol/openid-connect/auth?" in r.headers["Location"], r.text
    r = s.get(r.headers["Location"], allow_redirects=False, timeout=10)
    if r.status_code == 200:  # 로그인 폼
        r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": username, "password": password}, allow_redirects=False, timeout=10)
    assert r.status_code == 302 and r.headers["Location"].startswith(f"{srv}/callback?"), r.text[:300]
    r = s.get(r.headers["Location"], allow_redirects=False, timeout=10)
    assert r.status_code == 302 and r.headers["Location"] == f"{srv}/me", r.text
    return s, s.get(f"{srv}/me", timeout=10)


def test_code_flow_login_and_session_cookie(srv, web, realm):
    s = browser_session()
    r = s.get(f"{srv}/login", allow_redirects=False, timeout=10)
    q = parse_qs(urlparse(r.headers["Location"]).query)
    assert q["client_id"] == [web["cid"]] and q["redirect_uri"] == [f"{srv}/callback"] and q["response_type"] == ["code"] and q["scope"] == ["openid profile email"] and "state" in q and "nonce" in q  # Authlib 가 state/nonce 생성
    s, me = browser_code_flow(srv, "alice", s=s)
    assert me.status_code == 200 and me.json()["preferred_username"] == "alice" and me.json()["sub"] == web["users"]["alice"] and me.json()["refreshes"] == 0
    c = next(c for c in s.cookies if c.name == "app_session")
    assert c.has_nonstandard_attr("HttpOnly") and len(c.value) > 20  # 토큰은 서버에, 브라우저엔 불투명 쿠키
    assert requests.get(f"{srv}/me", timeout=10).status_code == 401  # 쿠키 없음
    r = s.get(f"{srv}/callback?code=bogus&state=bogus", allow_redirects=False, timeout=10)
    assert r.status_code == 500  # 모르는 state → Authlib MismatchingStateError (앱은 처리 안 함)
    assert len(kc_sessions(web, realm, "alice")) == 1


def kc_sessions(web, realm, username):
    from conftest import make_admin
    kc = make_admin(realm)
    return kc.get_sessions(kc.get_users({"username": username})[0]["id"])


def test_resource_server_bearer_and_jwks_cache(srv, web, realm):
    stats0 = requests.get(f"{srv}/api/_stats", timeout=10).json()["jwks_fetches"]
    tok = requests.post(token_url(realm), data={"grant_type": "password", "client_id": web["cid"], "client_secret": web["secret"], "username": "alice", "password": "pw", "scope": "openid"}, timeout=10).json()
    at = tok["access_token"]
    assert dec(at)["aud"] == ["api", "account"] if isinstance(dec(at)["aud"], list) else dec(at)["aud"] == "api"
    H = {"Authorization": f"Bearer {at}"}
    for _ in range(5):
        r = requests.get(f"{srv}/api/data", headers=H, timeout=10)
        assert r.status_code == 200 and r.json()["preferred_username"] == "alice" and r.json()["azp"] == web["cid"]
    assert requests.get(f"{srv}/api/_stats", timeout=10).json()["jwks_fetches"] - stats0 <= 1  # JWKS 는 한 번만, 요청마다 Keycloak 에 묻지 않는다
    assert requests.get(f"{srv}/api/data", timeout=10).status_code == 401  # 헤더 없음
    tampered = at[:-1] + ("A" if at[-1] != "A" else "B")
    assert requests.get(f"{srv}/api/data", headers={"Authorization": f"Bearer {tampered}"}, timeout=10).json()["detail"] == "Signature verification failed"
    assert requests.get(f"{srv}/api/data", headers={"Authorization": f"Bearer {tok['refresh_token']}"}, timeout=10).status_code == 401  # refresh token 은 HS512 → 서명 키 못 찾음
    assert requests.get(f"{srv}/api/data", headers={"Authorization": f"Bearer {tok['id_token']}"}, timeout=10).json()["detail"] == "Audience doesn't match"  # ID token 은 aud=web 이라 리소스 서버(api) 에서 거부 (aud 가 같아도 typ ID 로 거부)
    pub = create_client(kc_of(realm), "spa", public=True)[0]  # audience 매퍼 없는 클라이언트의 토큰
    at2 = requests.post(token_url(realm), data={"grant_type": "password", "client_id": pub, "username": "alice", "password": "pw"}, timeout=10).json()["access_token"]
    assert requests.get(f"{srv}/api/data", headers={"Authorization": f"Bearer {at2}"}, timeout=10).json()["detail"] == "Audience doesn't match"
    # 로그아웃해도 exp 까지는 통과한다 (로컬 검증의 대가)
    requests.post(f"{BASE}/realms/{realm}/protocol/openid-connect/logout", data={"client_id": web["cid"], "client_secret": web["secret"], "refresh_token": tok["refresh_token"]}, timeout=10)
    assert requests.get(f"{srv}/api/data", headers=H, timeout=10).status_code == 200
    assert requests.post(f"{BASE}/realms/{realm}/protocol/openid-connect/token/introspect", data={"token": at}, auth=(web["cid"], web["secret"]), timeout=10).json()["active"] is False  # introspection 은 안다


def kc_of(realm):
    from conftest import make_admin
    return make_admin(realm)


def test_key_rotation_refetches_jwks_once(srv, web, realm, kc):
    stats0 = requests.get(f"{srv}/api/_stats", timeout=10).json()["jwks_fetches"]
    comp = kc.create_component({"name": "rsa-rotated", "providerId": "rsa-generated", "providerType": "org.keycloak.keys.KeyProvider", "parentId": kc.get_realm(realm)["id"] if hasattr(kc, "get_realm") else realm, "config": {"priority": ["200"], "algorithm": ["RS256"], "keySize": ["2048"], "active": ["true"], "enabled": ["true"]}})
    try:
        at = requests.post(token_url(realm), data={"grant_type": "password", "client_id": web["cid"], "client_secret": web["secret"], "username": "alice", "password": "pw"}, timeout=10).json()["access_token"]
        new_kid = jwt.get_unverified_header(at)["kid"]
        assert new_kid == next(k["kid"] for k in kc.get_keys()["keys"] if k.get("providerId") == comp)  # 우선순위 높은 새 키로 서명
        r = requests.get(f"{srv}/api/data", headers={"Authorization": f"Bearer {at}"}, timeout=10)
        if r.status_code == 401:  # 직전 JWKS 조회로부터 cooldown(2초) 안이면 재조회하지 않는다 (키 회전을 가장한 JWKS 폭주 방지)
            assert r.json()["detail"].startswith("Unable to find a signing key that matches")
            time.sleep(2.2)
        for _ in range(3):
            r = requests.get(f"{srv}/api/data", headers={"Authorization": f"Bearer {at}"}, timeout=10)
            assert r.status_code == 200, r.text
        assert requests.get(f"{srv}/api/_stats", timeout=10).json()["jwks_fetches"] - stats0 == 1  # 모르는 kid → JWKS 한 번 재조회, 이후 캐시
    finally:
        kc.delete_component(comp)


def test_role_guard(srv, web, realm):
    for user, status in (("alice", 403), ("bob", 200)):
        at = requests.post(token_url(realm), data={"grant_type": "password", "client_id": web["cid"], "client_secret": web["secret"], "username": user, "password": "pw"}, timeout=10).json()["access_token"]
        r = requests.get(f"{srv}/api/admin", headers={"Authorization": f"Bearer {at}"}, timeout=10)
        assert r.status_code == status, r.text
    assert r.json() == {"ok": True, "sub": web["users"]["bob"]}


def test_refresh_when_access_token_expires(srv, web, realm, kc):
    kc.update_client(web["iid"], {"attributes": {"access.token.lifespan": "12"}})  # 갱신 기준(만료 10초 전) 에 걸리도록
    try:
        s, me = browser_code_flow(srv, "alice")
        t1 = s.get(f"{srv}/token-info", timeout=10).json()
        assert t1["refreshes"] == 0 and t1["has_refresh"]
        time.sleep(3)
        t2 = s.get(f"{srv}/token-info", timeout=10).json()
        assert t2["refreshes"] == 1 and t2["access_token_jti"] != t1["access_token_jti"]  # 만료 임박 → refresh grant
        assert s.get(f"{srv}/gw/data", timeout=10).json()["upstream"]["preferred_username"] == "alice"  # 게이트웨이: 쿠키 → bearer 릴레이
    finally:
        kc.update_client(web["iid"], {"attributes": {"access.token.lifespan": ""}})


def test_backchannel_logout_drops_session(srv, web, realm, kc):
    s, me = browser_code_flow(srv, "bob")
    sid = me.json()["sid"]
    assert s.get(f"{srv}/me", timeout=10).status_code == 200
    kc.user_logout(web["users"]["bob"])  # 관리자가 끊음 → Keycloak 이 backchannel.logout.url 로 logout_token POST
    deadline = time.time() + 10
    while time.time() < deadline and s.get(f"{srv}/me", timeout=10).status_code == 200:
        time.sleep(0.2)
    bc = requests.get(f"{srv}/api/_stats", timeout=10).json()["backchannel"]
    assert s.get(f"{srv}/me", timeout=10).status_code == 401, bc
    assert {"sid": sid, "dropped": 1, "events": ["http://schemas.openid.net/event/backchannel-logout"]} in bc  # bob 의 세션(직접 grant 포함) 마다 logout token 이 하나씩 온다
    r = requests.post(f"{srv}/backchannel-logout", data={"logout_token": "garbage"}, timeout=10)
    assert r.status_code == 400  # 검증 실패는 400 (스펙)
    at = requests.post(token_url(realm), data={"grant_type": "password", "client_id": web["cid"], "client_secret": web["secret"], "username": "bob", "password": "pw"}, timeout=10).json()["access_token"]
    r = requests.post(f"{srv}/backchannel-logout", data={"logout_token": at}, timeout=10)
    assert r.status_code == 400 and r.json()["detail"] == "Audience doesn't match"  # access token(aud=api) 을 logout token(aud=web) 으로 속여도 거부
    idt = requests.post(token_url(realm), data={"grant_type": "password", "client_id": web["cid"], "client_secret": web["secret"], "username": "bob", "password": "pw", "scope": "openid"}, timeout=10).json()["id_token"]
    r = requests.post(f"{srv}/backchannel-logout", data={"logout_token": idt}, timeout=10)
    assert r.status_code == 400 and r.json()["detail"] == "typ ID != Logout"  # aud 가 web 인 ID token 도 typ 으로 거부


def test_rp_initiated_logout(srv, web, realm):
    s, me = browser_code_flow(srv, "alice")
    r = s.get(f"{srv}/logout", allow_redirects=False, timeout=10)
    assert r.status_code == 302 and r.headers["Location"].startswith(f"{BASE}/realms/{realm}/protocol/openid-connect/logout?id_token_hint=")
    r = s.get(r.headers["Location"], allow_redirects=False, timeout=10)
    assert r.status_code == 302 and r.headers["Location"] == f"{srv}/logged-out"
    assert s.get(f"{srv}/me", timeout=10).status_code == 401 and me.json()["sid"] not in {x["id"] for x in kc_sessions(web, realm, "alice")}
    s2, me = browser_code_flow(srv, "alice", s=s)  # SSO 쿠키도 끊겨 다시 폼을 탄다 → browser_code_flow 안에서 폼 제출
    assert me.status_code == 200


def test_service_to_service_client_credentials(srv, web, realm):
    r = requests.get(f"{srv}/report", timeout=10).json()
    assert r["status"] == 200 and r["upstream"]["preferred_username"] == f"service-account-{web['cid']}" and r["upstream"]["azp"] == web["cid"]
    assert requests.get(f"{srv}/report", timeout=10).json()["upstream"]["jti"] == r["upstream"]["jti"]  # 서비스 토큰은 캐시해서 재사용
