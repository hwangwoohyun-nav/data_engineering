"""12장 학습용 FastAPI 앱: OIDC relying party(Authlib) + 리소스 서버(PyJWT JWKS) + 서비스 간 호출 + 토큰 릴레이 게이트웨이.

환경 변수: KC_BASE(브라우저/서버가 보는 Keycloak URL), KC_REALM, KC_CLIENT_ID, KC_CLIENT_SECRET, KC_API_AUDIENCE(리소스 서버가 요구하는 aud),
KC_SELF_URL(이 앱의 외부 URL; redirect_uri 와 서비스 간 호출에 쓴다).
세션은 itsdangerous 없이 서버 메모리 dict + 무작위 쿠키로 둔다(back-channel logout 이 sid 로 지우기 쉽다).
"""
import os
import secrets
import time
from urllib.parse import parse_qs, urlencode

import httpx
import jwt
from authlib.integrations.starlette_client import OAuth
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

BASE = os.environ["KC_BASE"]
REALM = os.environ["KC_REALM"]
ISSUER = f"{BASE}/realms/{REALM}"
CLIENT_ID = os.environ["KC_CLIENT_ID"]
CLIENT_SECRET = os.environ["KC_CLIENT_SECRET"]
API_AUD = os.environ.get("KC_API_AUDIENCE", CLIENT_ID)
SELF = os.environ["KC_SELF_URL"]

app = FastAPI()
oauth = OAuth()
oauth.register("keycloak", server_metadata_url=f"{ISSUER}/.well-known/openid-configuration", client_id=CLIENT_ID, client_secret=CLIENT_SECRET,
               client_kwargs={"scope": "openid profile email"})

SESSIONS: dict[str, dict] = {}       # cookie value → {tokens, claims, sid}
STATES: dict[str, dict] = {}         # Authlib 가 state 별로 저장하는 데이터(nonce, redirect_uri 등) — 실제 앱에선 서버 세션
STATS = {"jwks_fetches": 0, "backchannel": []}


# ---------- Authlib 가 요구하는 "세션" 인터페이스: request.session 대신 state 저장소 ----------
class _StateSession(dict):
    pass


@app.middleware("http")
async def attach_session(request: Request, call_next):
    sid = request.cookies.get("app_session")
    request.state.sid = sid
    request.state.session = SESSIONS.get(sid) if sid else None
    request.scope["session"] = STATES  # Authlib 는 request.session 에 _state_keycloak_<state> 키로 저장한다
    return await call_next(request)


# ---------- RP ----------
@app.get("/login")
async def login(request: Request, prompt: str | None = None):
    kw = {"prompt": prompt} if prompt else {}
    return await oauth.keycloak.authorize_redirect(request, f"{SELF}/callback", **kw)


@app.get("/callback")
async def callback(request: Request):
    token = await oauth.keycloak.authorize_access_token(request)  # code 교환 + id_token 검증(nonce, iss, aud, 서명)
    claims = token["userinfo"]
    cookie = secrets.token_urlsafe(24)
    SESSIONS[cookie] = {"tokens": token, "claims": dict(claims), "sid": claims.get("sid"), "refreshes": 0}
    resp = RedirectResponse(f"{SELF}/me", status_code=302)
    resp.set_cookie("app_session", cookie, httponly=True, samesite="lax")
    return resp


def _session(request: Request) -> dict:
    s = request.state.session
    if not s:
        raise HTTPException(401, "no session")
    return s


async def _fresh_access_token(s: dict) -> str:
    """만료 10초 전이면 refresh_token 으로 갱신한다."""
    tok = s["tokens"]
    if tok["expires_at"] - time.time() < 10:
        async with httpx.AsyncClient() as c:
            r = await c.post(f"{ISSUER}/protocol/openid-connect/token", data={"grant_type": "refresh_token", "refresh_token": tok["refresh_token"], "client_id": CLIENT_ID, "client_secret": CLIENT_SECRET})
        if r.status_code != 200:
            raise HTTPException(401, f"refresh failed: {r.json().get('error_description')}")
        new = r.json()
        new["expires_at"] = int(time.time()) + new["expires_in"]
        s["tokens"] = new
        s["refreshes"] += 1
    return s["tokens"]["access_token"]


@app.get("/me")
async def me(request: Request):
    s = _session(request)
    return {"sub": s["claims"]["sub"], "preferred_username": s["claims"].get("preferred_username"), "sid": s["sid"], "refreshes": s["refreshes"], "expires_at": s["tokens"]["expires_at"]}


@app.get("/token-info")
async def token_info(request: Request):
    s = _session(request)
    at = await _fresh_access_token(s)
    return {"access_token_jti": jwt.decode(at, options={"verify_signature": False})["jti"], "refreshes": s["refreshes"], "has_refresh": "refresh_token" in s["tokens"]}


@app.get("/logout")
async def logout(request: Request):
    s = request.state.session
    params = {"id_token_hint": s["tokens"]["id_token"], "post_logout_redirect_uri": f"{SELF}/logged-out"} if s else {"client_id": CLIENT_ID, "post_logout_redirect_uri": f"{SELF}/logged-out"}
    resp = RedirectResponse(f"{ISSUER}/protocol/openid-connect/logout?" + urlencode(params), status_code=302)
    if request.state.sid:
        SESSIONS.pop(request.state.sid, None)
    resp.delete_cookie("app_session")
    return resp


@app.get("/logged-out")
async def logged_out():
    return {"logged_out": True}


@app.post("/backchannel-logout")
async def backchannel_logout(request: Request):
    form = parse_qs((await request.body()).decode())  # python-multipart 없이 urlencoded 폼 파싱
    try:
        claims = _verify(form["logout_token"][0], audience=CLIENT_ID, typ="Logout")  # 헤더 typ 은 logout+jwt, 클레임 typ 은 Logout
        if "http://schemas.openid.net/event/backchannel-logout" not in claims.get("events", {}) or "nonce" in claims:
            raise jwt.InvalidTokenError("not a logout token")
    except (jwt.PyJWTError, KeyError) as e:
        STATS["backchannel"].append({"error": str(e)})
        return JSONResponse({"error": "invalid_request", "detail": str(e)}, status_code=400)
    sid = claims.get("sid")
    dropped = [k for k, v in SESSIONS.items() if v["sid"] == sid]
    for k in dropped:
        SESSIONS.pop(k)
    STATS["backchannel"].append({"sid": sid, "dropped": len(dropped), "events": list(claims.get("events", {}))})
    return Response(status_code=200)


# ---------- 리소스 서버 ----------
class _CountingJWKClient(jwt.PyJWKClient):
    def fetch_data(self):
        STATS["jwks_fetches"] += 1
        return super().fetch_data()


JWKS = _CountingJWKClient(f"{ISSUER}/protocol/openid-connect/certs", cache_keys=True, lifespan=3600, cooldown_duration=2)  # 모르는 kid 재조회는 2초에 한 번만 (기본 30초)
bearer = HTTPBearer()


def _verify(token: str, audience: str, typ: str = "Bearer") -> dict:
    key = JWKS.get_signing_key_from_jwt(token)  # kid 가 캐시에 없으면 한 번 더 받아온다
    claims = jwt.decode(token, key.key, algorithms=["RS256"], audience=audience, issuer=ISSUER, options={"require": ["exp", "iat", "iss", "aud"]})
    if claims.get("typ") != typ:
        raise jwt.InvalidTokenError(f"typ {claims.get('typ')} != {typ}")
    return claims


def current_user(cred: HTTPAuthorizationCredentials = Depends(bearer)) -> dict:
    try:
        return _verify(cred.credentials, audience=API_AUD)
    except jwt.PyJWTError as e:
        raise HTTPException(401, str(e)) from e


def require_role(role: str):
    def dep(claims: dict = Depends(current_user)):
        if role not in claims.get("realm_access", {}).get("roles", []):
            raise HTTPException(403, f"role {role} required")
        return claims
    return dep


@app.get("/api/data")
async def api_data(claims: dict = Depends(current_user)):
    return {"sub": claims["sub"], "azp": claims.get("azp"), "preferred_username": claims.get("preferred_username"), "jti": claims["jti"]}


@app.get("/api/admin")
async def api_admin(claims: dict = Depends(require_role("admin"))):
    return {"ok": True, "sub": claims["sub"]}


@app.get("/api/_stats")
async def api_stats():
    return STATS


# ---------- 서비스 간 호출 (client credentials) ----------
_svc_token: dict = {}


async def service_token() -> str:
    if _svc_token.get("expires_at", 0) - time.time() > 10:
        return _svc_token["access_token"]
    async with httpx.AsyncClient() as c:
        r = await c.post(f"{ISSUER}/protocol/openid-connect/token", data={"grant_type": "client_credentials"}, auth=(CLIENT_ID, CLIENT_SECRET))
    r.raise_for_status()
    _svc_token.update(r.json())
    _svc_token["expires_at"] = time.time() + r.json()["expires_in"]
    return _svc_token["access_token"]


@app.get("/report")
async def report():
    """세션 없이(배치/백엔드) 자기 자신의 /api/data 를 service account 토큰으로 부른다."""
    at = await service_token()
    async with httpx.AsyncClient() as c:
        r = await c.get(f"{SELF}/api/data", headers={"Authorization": f"Bearer {at}"})
    return {"status": r.status_code, "upstream": r.json()}


# ---------- 게이트웨이: 세션 쿠키 → bearer 릴레이 ----------
@app.get("/gw/data")
async def gw_data(request: Request):
    s = _session(request)
    at = await _fresh_access_token(s)
    async with httpx.AsyncClient() as c:
        r = await c.get(f"{SELF}/api/data", headers={"Authorization": f"Bearer {at}"})
    return {"status": r.status_code, "upstream": r.json()}
