"""docker-compose.yml 로 띄운 로컬 Keycloak(127.0.0.1:18190) 에 붙는 공용 픽스처.

- 서버가 없으면 세션 전체를 skip 한다 (`docker compose up -d --wait` 안내). 관리자 비밀번호는 `keycloak/.env` 의
  LEARN_KC_ADMIN_PASSWORD (`.env.example` 참고). 다른 서버는 LEARN_KC_URL (실제 운영 서버에 절대 돌리지 않는다:
  테스트가 realm 을 만들고 지우며 master realm 설정을 조회한다).
- `admin` 은 master realm 의 KeycloakAdmin(세션). 모듈마다 `realm` 픽스처가 `learn-NN-<uuid8>` realm 을 만들고 끝나면 지운다.
  `kc` 는 그 realm 을 보는 KeycloakAdmin. 한 모듈 안의 테스트는 realm 상태를 공유한다.
- OIDC 는 `openid(realm, client_id, secret)`(KeycloakOpenID) 와 raw 엔드포인트(`well_known`/`token_url`) 를 쓴다.
  브라우저 없이 authorization code 플로우를 돌릴 땐 `browser_login()` 이 requests 로 로그인 폼을 제출하고 code 를 돌려준다
  (세션은 `browser_session()`: Keycloak 이 HTTP 에도 Secure 쿠키를 내리므로 Secure 검사를 끈 cookiejar).
- 비동기(이벤트 저장, 세션 만료, 클러스터 전파) 는 `wait_for` 로 기다린다.
"""
import html
import os
import re
import subprocess
import time
import uuid
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlparse

import pytest
import requests
from keycloak import KeycloakAdmin, KeycloakOpenID

ROOT = Path(__file__).resolve().parent.parent
BASE = os.environ.get("LEARN_KC_URL", "http://127.0.0.1:18190").rstrip("/")
MGMT = os.environ.get("LEARN_KC_MGMT_URL", "http://127.0.0.1:18199").rstrip("/")
CONTAINER = os.environ.get("LEARN_KC_CONTAINER", "learn-keycloak")
PG_CONTAINER = os.environ.get("LEARN_KC_PG_CONTAINER", "learn-keycloak-pg")
ADMIN_USER = "admin"


def _dotenv():
    env = {}
    p = ROOT / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    return env


DOTENV = _dotenv()
ADMIN_PASSWORD = os.environ.get("LEARN_KC_ADMIN_PASSWORD", DOTENV.get("LEARN_KC_ADMIN_PASSWORD", ""))


def unique(prefix="x"):
    return f"learn-{prefix}-{uuid.uuid4().hex[:8]}"


def wait_for(pred, timeout=30, interval=0.3, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다. 예외는 삼키지 않는다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


def docker_exec(container, *cmd, check=True, timeout=120):
    r = subprocess.run(["docker", "exec", container, *cmd], capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"docker exec {container} {' '.join(cmd)} 실패({r.returncode}): {r.stderr[-2000:]}")
    return r


def kcadm(*args, login=True):
    """컨테이너 안의 kcadm.sh (설정은 컨테이너의 ~/.keycloak/kcadm.config 에 남는다)."""
    if login:
        docker_exec(CONTAINER, "/opt/keycloak/bin/kcadm.sh", "config", "credentials", "--server", "http://localhost:8080",
                    "--realm", "master", "--user", ADMIN_USER, "--password", ADMIN_PASSWORD)
    return docker_exec(CONTAINER, "/opt/keycloak/bin/kcadm.sh", *args)


def psql(sql):
    """Keycloak 메타데이터 DB 에 바로 질의 (튜플 목록, `|` 구분)."""
    r = docker_exec(PG_CONTAINER, "psql", "-U", "keycloak", "-d", "keycloak", "-Atc", sql)
    return [line.split("|") for line in r.stdout.splitlines()]


# ---------- 서버/관리자 ----------

@pytest.fixture(scope="session")
def server():
    if not ADMIN_PASSWORD:
        pytest.skip("keycloak/.env 에 LEARN_KC_ADMIN_PASSWORD 가 없음 (.env.example 참고)")
    try:
        r = requests.get(f"{BASE}/realms/master/.well-known/openid-configuration", timeout=3)
        r.raise_for_status()
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"Keycloak {BASE} 에 접근할 수 없음 ({type(e).__name__}: {e}). keycloak/ 에서 `docker compose up -d --wait`")
    return BASE


def make_admin(realm="master", **kw):
    """master 의 admin 으로 로그인해 realm 을 보는 KeycloakAdmin. 토큰은 만료 전에 자동 갱신된다."""
    return KeycloakAdmin(server_url=BASE, username=ADMIN_USER, password=ADMIN_PASSWORD,
                         realm_name=realm, user_realm_name="master", **kw)


@pytest.fixture(scope="session")
def admin(server):
    return make_admin()


@pytest.fixture(scope="module")
def realm(admin, request):
    """모듈 전용 realm `learn-NN-<uuid8>` (NN 은 테스트 파일 번호). 끝나면 지운다."""
    m = re.match(r"test_(\d+)_", request.module.__name__.rsplit(".", 1)[-1])
    name = unique(m.group(1) if m else "x")
    admin.create_realm({"realm": name, "enabled": True})
    yield name
    try:
        admin.delete_realm(name)
    except Exception:  # noqa: BLE001
        pass


@pytest.fixture(scope="module")
def kc(realm):
    return make_admin(realm)


# ---------- OIDC 헬퍼 ----------

def well_known(realm):
    return requests.get(f"{BASE}/realms/{realm}/.well-known/openid-configuration", timeout=10).json()


def token_url(realm):
    return f"{BASE}/realms/{realm}/protocol/openid-connect/token"


def openid(realm, client_id, secret=None):
    return KeycloakOpenID(server_url=BASE, realm_name=realm, client_id=client_id, client_secret_key=secret)


class LoginError(AssertionError):
    pass


class BrowserSession(requests.Session):
    """Keycloak 26 은 HTTP 여도 쿠키를 `Secure; SameSite=None` 으로 내린다(브라우저는 localhost 를 secure context 로 본다).
    requests 는 요청마다 기본 정책의 새 cookiejar 로 병합하므로 Secure 쿠키를 http:// 로 보내지 않는다 → 받은 쿠키의 secure 플래그를 지운다."""

    def request(self, *args, **kwargs):
        r = super().request(*args, **kwargs)
        for c in self.cookies:
            c.secure = False
        return r


def browser_session():
    return BrowserSession()


def browser_login(realm, client_id, redirect_uri, username, password, scope="openid", session=None, **params):
    """브라우저 없이 authorization code 플로우를 흉내 낸다.

    GET authorization_endpoint → 로그인 폼(action URL 을 HTML 에서 뽑는다) → POST username/password →
    302 Location 이 redirect_uri 면 쿼리의 code 를 돌려준다. 로그인 페이지가 다시 나오면(오류/추가 단계) LoginError.
    같은 requests.Session 을 다시 주면 SSO 쿠키로 폼 없이 바로 code 를 받는다.
    반환: (code, parsed query dict, session)
    """
    s = session or browser_session()
    q = {"client_id": client_id, "redirect_uri": redirect_uri, "response_type": "code", "scope": scope,
         "state": uuid.uuid4().hex} | params
    r = s.get(f"{BASE}/realms/{realm}/protocol/openid-connect/auth?{urlencode(q)}", allow_redirects=False, timeout=10)
    if r.status_code == 302:
        loc = r.headers["Location"]
        if not loc.startswith(redirect_uri):
            raise LoginError(f"redirect_uri 가 아닌 곳으로 리다이렉트: {loc}")
        qs = {k: v[0] for k, v in parse_qs(urlparse(loc).query).items()}
        if "error" in qs:
            raise LoginError(f"{qs['error']}: {qs.get('error_description')}")
        return qs["code"], qs, s
    if r.status_code != 200:
        raise LoginError(f"authorization endpoint {r.status_code}: {r.text[:300]}")
    return submit_form(s, r.text, {"username": username, "password": password}, redirect_uri)


def form_action(page_html):
    m = re.search(r'<form[^>]*id="kc-form-login"[^>]*action="([^"]+)"', page_html) or re.search(r'<form[^>]*action="([^"]+)"', page_html)
    if not m:
        raise LoginError("폼을 찾을 수 없음: " + re.sub(r"\s+", " ", page_html)[:400])
    action = html.unescape(m.group(1))
    return action if action.startswith("http") else BASE + action  # consent 폼은 상대 경로


def hidden_fields(page_html):
    """첫 폼의 hidden input (consent 의 session_code 등)."""
    m = re.search(r"<form.*?</form>", page_html, re.S)
    return dict(re.findall(r'<input[^>]*type="hidden"[^>]*name="([^"]+)"[^>]*value="([^"]*)"', m.group(0))) if m else {}


def submit_form(s, page_html, fields, redirect_uri):
    """로그인/OTP/consent 같은 Keycloak 폼을 hidden input 과 함께 제출하고 code 를 돌려준다. 302 가 아니면 (None, page_html, s) 로 다음 단계 폼을 돌려준다."""
    r = s.post(form_action(page_html), data=hidden_fields(page_html) | fields, allow_redirects=False, timeout=10)
    if r.status_code == 302:
        loc = r.headers["Location"]
        if loc.startswith(redirect_uri):
            qs = {k: v[0] for k, v in parse_qs(urlparse(loc).query).items()}
            if "error" in qs:
                raise LoginError(f"{qs['error']}: {qs.get('error_description')}")
            return qs["code"], qs, s
        r = s.get(loc, allow_redirects=False, timeout=10)  # 다음 단계(required action 등) 로 가는 302
        if r.status_code == 302 and r.headers["Location"].startswith(redirect_uri):
            qs = {k: v[0] for k, v in parse_qs(urlparse(r.headers["Location"]).query).items()}
            return qs["code"], qs, s
    return None, r.text, s


def page_error(page_html):
    """로그인 페이지의 오류 문구 (span.kc-feedback-text 또는 alert)."""
    m = re.search(r'kc-feedback-text[^>]*>([^<]+)<', page_html) or re.search(r'pf-v5-c-alert__title[^>]*>(?:<span[^>]*>[^<]*</span>)?\s*([^<]+)<', page_html)
    return html.unescape(m.group(1)).strip() if m else None


def exchange_code(realm, client_id, code, redirect_uri, secret=None, **extra):
    data = {"grant_type": "authorization_code", "client_id": client_id, "code": code, "redirect_uri": redirect_uri} | extra
    if secret:
        data["client_secret"] = secret
    r = requests.post(token_url(realm), data=data, timeout=10)
    return r.status_code, r.json()


def login_code_flow(realm, client_id, redirect_uri, username, password, secret=None, scope="openid", **params):
    """로그인 폼 + code 교환까지 한 번에: 토큰 응답 dict."""
    code, _, _ = browser_login(realm, client_id, redirect_uri, username, password, scope=scope, **params)
    status, tok = exchange_code(realm, client_id, code, redirect_uri, secret)
    assert status == 200, tok
    return tok


# ---------- 자주 쓰는 리소스 ----------

def create_user(kc, username=None, password="pw", **rep):
    """사용자를 만들고 영구 비밀번호를 준다. 반환: user id."""
    username = username or unique("user")
    payload = {"username": username, "enabled": True, "email": f"{username}@example.com", "emailVerified": True,
               "firstName": "Learn", "lastName": username.split("-")[-1]} | rep
    uid = kc.create_user(payload, exist_ok=False)
    if password is not None:
        kc.set_user_password(uid, password, temporary=False)
    return uid


def create_client(kc, client_id=None, public=False, redirect="http://127.0.0.1:9/cb/*", **rep):
    """클라이언트를 만든다. 반환: (clientId, internal id, secret|None)."""
    client_id = client_id or unique("client")
    payload = {"clientId": client_id, "enabled": True, "protocol": "openid-connect", "publicClient": public,
               "standardFlowEnabled": True, "directAccessGrantsEnabled": True,
               "redirectUris": [redirect], "webOrigins": ["+"]} | rep
    cid = kc.create_client(payload)
    secret = None if public else kc.get_client_secrets(cid)["value"]
    return client_id, cid, secret
