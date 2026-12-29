"""docker-compose.yml 로 띄운 로컬 OpenMetadata(http://127.0.0.1:18585) 에 붙는 공용 픽스처.

- 서버가 없으면 세션 전체를 skip 한다 (`cp .env.example .env && docker compose up -d --wait` 안내).
- admin 계정/원천 DB 비밀번호는 `.env` 에서 읽는다 (커밋하지 않는다).
- 다른 서버로 돌리려면 LEARN_OM_URL 로 지정한다 (실제 운영 서버에 절대 돌리지 않는다).
- `api`(requests 래퍼, admin JWT) / `om`(Python SDK `OpenMetadata`, admin JWT) / `bot_om`(ingestion-bot JWT) 을 쓴다.
- 서비스/엔티티 이름은 `unique(prefix)` 로 `learn_<prefix>_<uuid8>` 을 만들고 모듈이 끝나면 hard delete 한다.
- 원천 PostgreSQL(127.0.0.1:15461, DB shop) 은 `source_conn` 으로 직접 조작한다. ingestion 은 `ingest_shop()`.
"""
import base64
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import time
import uuid
from pathlib import Path

import pytest
import requests

ROOT = Path(__file__).resolve().parent.parent


def _load_env():
    p = ROOT / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


_load_env()

OM_URL = os.environ.get("LEARN_OM_URL", "http://127.0.0.1:18585").rstrip("/")
API = f"{OM_URL}/api/v1"
ADMIN_EMAIL = os.environ.get("LEARN_OM_ADMIN_EMAIL", "admin@open-metadata.org")
ADMIN_PASSWORD = os.environ.get("LEARN_OM_ADMIN_PASSWORD", "admin")
ES_URL = os.environ.get("LEARN_OM_ES_URL", "http://127.0.0.1:19210")

# 적재 대상 PostgreSQL. 호스트에서 돌리는 워크플로는 SOURCE 를, Airflow 컨테이너에서 돌리는 14장은 SOURCE_IN_DOCKER 를 쓴다.
SOURCE = dict(host="127.0.0.1", port=15461, dbname="shop", user="learn",
              password=os.environ.get("LEARN_OM_SOURCE_PASSWORD", ""))
SOURCE_HOSTPORT_IN_DOCKER = "source:5432"


def wait_for(pred, timeout=30, interval=0.5, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


def unique(prefix):
    return f"learn_{prefix}_{uuid.uuid4().hex[:8]}"


# ---------------------------------------------------------------- REST 클라이언트

class OMError(Exception):
    def __init__(self, resp):
        self.status = resp.status_code
        try:
            self.body = resp.json()
        except ValueError:
            self.body = resp.text
        super().__init__(f"{resp.request.method} {resp.url} -> {self.status}: {str(self.body)[:500]}")

    @property
    def message(self):
        return self.body.get("message", "") if isinstance(self.body, dict) else str(self.body)


class Api:
    """`/api/v1` 아래를 부르는 얇은 requests 래퍼. 2xx 가 아니면 OMError."""

    def __init__(self, token=None):
        self.s = requests.Session()
        if token:
            self.s.headers["Authorization"] = f"Bearer {token}"

    def req(self, method, path, raw=False, **kw):
        """raw=True 면 상태 코드와 무관하게 Response 를 돌려준다 (오류 응답을 검사할 때)."""
        url = path if path.startswith("http") else f"{API}{path}"
        r = self.s.request(method, url, timeout=60, **kw)
        if not raw and not r.ok:
            raise OMError(r)
        return r

    def _json(self, r):
        return r.json() if r.content else None

    def get(self, path, **params):
        return self._json(self.req("GET", path, params=params))

    def post(self, path, body=None, **kw):
        return self._json(self.req("POST", path, json=body, **kw))

    def put(self, path, body=None, **kw):
        return self._json(self.req("PUT", path, json=body, **kw))

    def patch(self, path, ops, **kw):
        return self._json(self.req("PATCH", path, data=__import__("json").dumps(ops),
                                   headers={"Content-Type": "application/json-patch+json"}, **kw))

    def delete(self, path, **params):
        return self._json(self.req("DELETE", path, params=params))


def login(email=ADMIN_EMAIL, password=ADMIN_PASSWORD):
    """basic 인증 로그인. 비밀번호는 base64 로 보내고 JWT access token 을 받는다."""
    r = requests.post(f"{API}/users/login", timeout=30,
                      json={"email": email, "password": base64.b64encode(password.encode()).decode()})
    if not r.ok:
        raise OMError(r)
    return r.json()["accessToken"]


def bot_token(api, bot_name="ingestion-bot"):
    bot = api.get(f"/bots/name/{bot_name}")
    return api.get(f"/users/auth-mechanism/{bot['botUser']['id']}")["config"]["JWTToken"]


def sdk_client(token):
    from metadata.generated.schema.entity.services.connections.metadata.openMetadataConnection import (
        OpenMetadataConnection,
    )
    from metadata.generated.schema.security.client.openMetadataJWTClientConfig import OpenMetadataJWTClientConfig
    from metadata.ingestion.ometa.ometa_api import OpenMetadata

    return OpenMetadata(OpenMetadataConnection(
        hostPort=f"{OM_URL}/api", authProvider="openmetadata",
        securityConfig=OpenMetadataJWTClientConfig(jwtToken=token)))


def server_version():
    try:
        r = requests.get(f"{API}/system/version", timeout=3)
        return r.json()["version"] if r.ok else None
    except requests.RequestException:
        return None


def personal_access_token(login_token, name, expiry="1"):
    """로그인 토큰(1시간 만료) 대신 쓰는 personal access token. 돌려주는 dict 의 jwtToken 을 Bearer 로 쓴다."""
    return Api(login_token).put("/users/security/token", {"tokenName": name, "JWTTokenExpiry": expiry})


@pytest.fixture(scope="session")
def admin_token():
    """세션 동안 쓰는 admin JWT. 로그인 토큰은 1시간이면 만료되므로 하루짜리 personal access token 을 만들고 끝나면 지운다."""
    if not server_version():
        pytest.skip(f"OpenMetadata {OM_URL} 에 접근할 수 없음. openmetadata/ 에서 `cp .env.example .env && docker compose up -d --wait`")
    pat = personal_access_token(login(), unique("session"))
    yield pat["jwtToken"]
    Api(pat["jwtToken"]).put("/users/security/token/revoke", {"tokenIds": [pat["token"]]})


@pytest.fixture(scope="session")
def api(admin_token):
    return Api(admin_token)


@pytest.fixture(scope="session")
def ingestion_token(api):
    return bot_token(api, "ingestion-bot")


@pytest.fixture(scope="session")
def om(admin_token):
    client = sdk_client(admin_token)
    yield client
    client.close()


@pytest.fixture(scope="session")
def bot_om(ingestion_token):
    client = sdk_client(ingestion_token)
    yield client
    client.close()


# ---------------------------------------------------------------- 정리 헬퍼

def hard_delete(api, path, entity_id, recursive=True):
    """soft delete 든 아니든 완전히 지운다. 이미 없으면 무시."""
    try:
        api.delete(f"{path}/{entity_id}", hardDelete="true", recursive=str(recursive).lower())
    except OMError as e:
        if e.status != 404:
            raise


class Registry:
    """모듈이 만든 엔티티를 (경로, id) 로 기록해 끝에 역순으로 hard delete 한다."""

    def __init__(self, api):
        self.api = api
        self.items = []

    def add(self, path, entity):
        self.items.append((path, entity["id"] if isinstance(entity, dict) else str(entity)))
        return entity

    def cleanup(self):
        for path, entity_id in reversed(self.items):
            hard_delete(self.api, path, entity_id)
        self.items.clear()


@pytest.fixture(scope="module")
def registry(api):
    reg = Registry(api)
    yield reg
    reg.cleanup()


# ---------------------------------------------------------------- 원천 DB 와 ingestion

@pytest.fixture(scope="module")
def source_conn():
    import psycopg

    if not SOURCE["password"]:
        pytest.skip("LEARN_OM_SOURCE_PASSWORD 가 없음 (.env)")
    try:
        conn = psycopg.connect(**SOURCE, autocommit=True, connect_timeout=5)
    except psycopg.OperationalError as e:
        pytest.skip(f"원천 PostgreSQL 127.0.0.1:15461 에 접근할 수 없음 ({e})")
    yield conn
    conn.close()


def postgres_service_connection(hostport=None, database="shop"):
    return {"type": "Postgres", "username": SOURCE["user"], "authType": {"password": SOURCE["password"]},
            "hostPort": hostport or f"{SOURCE['host']}:{SOURCE['port']}", "database": database}


def workflow_config(token, logger_level="WARN"):
    return {"loggerLevel": logger_level,
            "openMetadataServerConfig": {"hostPort": f"{OM_URL}/api", "authProvider": "openmetadata",
                                         "securityConfig": {"jwtToken": token}}}


def metadata_workflow_config(service_name, token, source_config=None, service_connection=None,
                             source_type="postgres", sink=None, logger_level="WARN"):
    """`metadata ingest -c` 에 주는 YAML 과 같은 dict (DatabaseMetadata 워크플로)."""
    cfg = {"type": "DatabaseMetadata"}
    cfg.update(source_config or {})
    return {
        "source": {"type": source_type, "serviceName": service_name,
                   "serviceConnection": {"config": service_connection or postgres_service_connection()},
                   "sourceConfig": {"config": cfg}},
        "sink": sink or {"type": "metadata-rest", "config": {}},
        "workflowConfig": workflow_config(token, logger_level),
    }


def run_workflow(workflow_cls, config, raise_on_failure=True):
    """워크플로를 만들고 끝까지 실행한 뒤 (멈추기 전에) 객체를 돌려준다. 상태는 workflow.steps / result_status()."""
    wf = workflow_cls.create(config)
    try:
        wf.execute()
        if raise_on_failure:
            wf.raise_from_status()
    finally:
        wf.stop()
    return wf


def ingest_shop(service_name, token, source_config=None, raise_on_failure=True, **kw):
    """원천 shop DB 메타데이터를 service_name 으로 적재한다. 기본으로 scratch 스키마와 tmp_ 테이블은 뺀다."""
    from metadata.workflow.metadata import MetadataWorkflow

    cfg = {"schemaFilterPattern": {"excludes": ["^scratch$", "^public$", "^pg_.*", "^information_schema$"]},
           "tableFilterPattern": {"excludes": ["^tmp_.*"]}}
    cfg.update(source_config or {})
    return run_workflow(MetadataWorkflow, metadata_workflow_config(service_name, token, cfg, **kw),
                        raise_on_failure=raise_on_failure)


def workflow_summary(wf):
    """단계별 records/warnings/failures 수 (source, sink ...)."""
    out = {}
    for step in [wf.source, *wf.steps]:
        st = step.get_status()
        out[step.name if hasattr(step, "name") else type(step).__name__] = {
            "records": len(st.records), "warnings": len(st.warnings), "failures": len(st.failures),
            "filtered": len(st.filtered) if hasattr(st, "filtered") else None}
    return out


@pytest.fixture(scope="module")
def shop_service(api, ingestion_token, registry, source_conn):
    """shop DB 를 적재한 DatabaseService(이름 learn_<모듈>_<uuid>). 모듈 끝에 recursive hard delete."""
    name = unique("shop")
    ingest_shop(name, ingestion_token)
    svc = api.get(f"/services/databaseServices/name/{name}")
    registry.add("/services/databaseServices", svc)
    return svc


# ---------------------------------------------------------------- webhook 수신기 (11장)
# 서버는 webhook 목적지로 사설망 주소(RFC1918/loopback/link-local) 를 거부한다(SSRF 보호). compose 네트워크를
# 198.51.100.0/24 로 두었으므로 호스트 쪽 게이트웨이 198.51.100.1 에 바인딩하면 컨테이너가 "공인" 주소로 호스트에 닿는다.

def _host_bind():
    if os.environ.get("LEARN_HOST_BIND"):
        return os.environ["LEARN_HOST_BIND"]
    import subprocess
    try:
        out = subprocess.run(["docker", "network", "inspect", "openmetadata_default", "-f", "{{(index .IPAM.Config 0).Subnet}}"],
                             capture_output=True, text=True, timeout=10)
        if out.returncode == 0 and "/" in out.stdout:
            return out.stdout.strip().split("/")[0].rsplit(".", 1)[0] + ".1"
    except Exception:
        pass
    return "0.0.0.0"


HOST_BIND = _host_bind()


class _CapturingHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(n)
        try:
            data = json.loads(raw)
        except Exception:
            data = raw.decode(errors="replace")
        self.server.received.append({"path": self.path, "headers": dict(self.headers), "json": data, "raw": raw, "at": time.time()})
        self.send_response(self.server.status)
        self.end_headers()

    def log_message(self, *a):
        pass


class Receiver:
    """webhook 수신기. `status` 를 바꾸면 그 HTTP 상태로 응답한다 (전송 실패 실험)."""

    def __init__(self, port):
        self.server = ThreadingHTTPServer((HOST_BIND, port), _CapturingHandler)
        self.server.received = []
        self.server.status = 200
        self.port = port
        self.url = f"http://{HOST_BIND}:{port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    @property
    def received(self):
        return self.server.received

    @property
    def status(self):
        return self.server.status

    @status.setter
    def status(self, code):
        self.server.status = code

    def clear(self):
        self.server.received.clear()

    def wait(self, pred=lambda r: True, timeout=60, what="webhook"):
        return wait_for(lambda: [r for r in self.received if pred(r)] or None, timeout=timeout, what=what)

    def close(self):
        self.server.shutdown()
        self.server.server_close()
