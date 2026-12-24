"""docker-compose.yml 로 띄운 로컬 Trino(127.0.0.1:18180) 에 붙는 공용 픽스처.

- Trino 가 없으면 세션 전체를 skip 한다 (`docker compose up -d --wait` 안내).
- 다른 클러스터로 돌리려면 LEARN_TRINO_HOST/LEARN_TRINO_PORT 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
- 자격 증명(S3, PostgreSQL)은 .env 에서 읽는다 (.env.example 참고). docker compose 도 같은 파일을 읽는다.
- 테이블/스키마 이름은 `learn_` 접두어 + uuid 로 만들고 테스트가 끝나면 지운다.
"""
import os
import time
import uuid
from pathlib import Path

import pytest
import requests
import trino
import trino.auth
import trino.dbapi

HERE = Path(__file__).resolve().parent.parent
HOST = os.environ.get("LEARN_TRINO_HOST", "127.0.0.1")
PORT = int(os.environ.get("LEARN_TRINO_PORT", "18180"))
SECURE_HTTP_PORT = int(os.environ.get("LEARN_TRINO_SECURE_PORT", "18181"))     # 11장 보안 노드 (HTTP, 인증 없이 통과되는 함정용)
SECURE_HTTPS_PORT = int(os.environ.get("LEARN_TRINO_SECURE_HTTPS_PORT", "18444"))
SECURE_CERT = HERE / ".trino" / "secure" / "cert.pem"                           # etc/secure/setup.sh 가 만든다
FTE_PORT = int(os.environ.get("LEARN_TRINO_FTE_PORT", "18183"))              # 12장 장애 허용 실행 클러스터 (--profile fte)
EVENT_PORT = 18555                                                              # etc/fte/event-listener.properties 가 보내는 곳
S3_ENDPOINT = os.environ.get("LEARN_S3_ENDPOINT", "http://127.0.0.1:19010")
PG_DSN_TEMPLATE = "host=127.0.0.1 port=15432 dbname=learn user=learn password={password}"


def load_dotenv() -> dict:
    """trino/.env 를 읽는다 (환경 변수가 있으면 환경 변수가 이긴다)."""
    env = {}
    p = HERE / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    env.update({k: v for k, v in os.environ.items() if k.startswith("LEARN_")})
    return env


def wait_for(pred, timeout=60, interval=0.5, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


def connect(user="learn", catalog=None, schema=None, **kwargs):
    """DB-API 연결. 기본 사용자는 learn (인증 없음: HTTP 헤더의 사용자 이름을 그대로 믿는다)."""
    return trino.dbapi.connect(host=HOST, port=PORT, user=user, catalog=catalog, schema=schema, **kwargs)


def run(conn, sql, params=None):
    """한 문장을 실행하고 모든 행을 돌려준다 (DDL/DML 도 fetchall 까지 해야 완료된다)."""
    cur = conn.cursor()
    cur.execute(sql, params)
    return cur.fetchall()


def unique(prefix="t"):
    return f"learn_{prefix}_{uuid.uuid4().hex[:8]}"


@pytest.fixture(scope="session")
def env():
    e = load_dotenv()
    if "LEARN_S3_ACCESS_KEY" not in e:
        pytest.skip(".env 가 필요하다 (cp .env.example .env)")
    return e


@pytest.fixture(scope="session")
def trino_conn():
    """세션 공용 연결. coordinator 가 없거나 아직 뜨는 중이면 skip."""
    try:
        info = requests.get(f"http://{HOST}:{PORT}/v1/info", timeout=5).json()
    except requests.RequestException as e:
        pytest.skip(f"Trino {HOST}:{PORT} 에 접근할 수 없음 ({e}). trino/ 에서 `docker compose up -d --wait`")
    if info.get("starting"):
        pytest.skip("Trino 가 아직 뜨는 중이다. 잠시 뒤 다시 실행")
    conn = connect()
    # worker 가 붙을 때까지 기다린다 (coordinator 만 있으면 쿼리가 실행되지 않는다)
    wait_for(lambda: run(conn, "SELECT count(*) FROM system.runtime.nodes WHERE state = 'active'")[0][0] >= 2,
             timeout=90, what="active 노드 2개")
    yield conn
    conn.close()


@pytest.fixture
def conn(trino_conn):
    """테스트마다 새 연결 (세션 속성/트랜잭션이 다른 테스트로 새지 않게)."""
    c = connect()
    yield c
    c.close()


@pytest.fixture(scope="session")
def s3(env):
    """RustFS(S3 호환) 파일시스템. 레이크 버킷(learn-lake)과 FTE exchange 버킷(learn-exchange)을 만들어 둔다."""
    import pyarrow.fs as pafs
    fs = pafs.S3FileSystem(access_key=env["LEARN_S3_ACCESS_KEY"], secret_key=env["LEARN_S3_SECRET_KEY"],
                           endpoint_override=S3_ENDPOINT, scheme="http", region="us-east-1", allow_bucket_creation=True)
    for bucket in ("learn-lake", "learn-exchange"):
        fs.create_dir(bucket)
    return fs


def s3_files(fs, prefix):
    """prefix(버킷/경로) 아래의 파일 경로 목록 (디렉터리 제외)."""
    import pyarrow.fs as pafs
    try:
        infos = fs.get_file_info(pafs.FileSelector(prefix, recursive=True))
    except FileNotFoundError:
        return []
    return sorted(i.path for i in infos if i.type == pafs.FileType.File)


@pytest.fixture(scope="session")
def secure(env):
    """11장 보안 노드. 인증서가 없거나 HTTPS 로 /v1/info 가 안 되면 skip."""
    if not SECURE_CERT.exists():
        pytest.skip("etc/secure/setup.sh 를 먼저 실행 (인증서/비밀번호 파일)")
    try:
        r = requests.get(f"https://{HOST}:{SECURE_HTTPS_PORT}/v1/info", verify=str(SECURE_CERT), timeout=5)
        if r.status_code != 200 or r.json().get("starting"):
            pytest.skip("보안 노드가 아직 준비되지 않음")
    except requests.RequestException as e:
        pytest.skip(f"보안 노드({SECURE_HTTPS_PORT})에 연결 불가: {e}")
    return {"alice": env["LEARN_TRINO_ALICE_PASSWORD"], "bob": env["LEARN_TRINO_BOB_PASSWORD"]}


def secure_connect(user, password, auth_user=None, **kwargs):
    """HTTPS + Basic 인증. auth_user 를 주면 그 계정으로 인증하고 user 로 행세한다(impersonation)."""
    return trino.dbapi.connect(host=HOST, port=SECURE_HTTPS_PORT, http_scheme="https", verify=str(SECURE_CERT), user=user,
                               auth=trino.auth.BasicAuthentication(auth_user or user, password), **kwargs)


@pytest.fixture(scope="session")
def fte(env):
    """12장 FTE 클러스터(coordinator + worker). `docker compose --profile fte up -d --wait` 로 띄운다. 없으면 skip."""
    try:
        r = requests.get(f"http://{HOST}:{FTE_PORT}/v1/info", timeout=5)
        if r.status_code != 200 or r.json().get("starting"):
            pytest.skip("FTE 클러스터가 아직 준비되지 않음")
    except requests.RequestException as e:
        pytest.skip(f"FTE 클러스터({FTE_PORT})에 연결 불가: {e}")
    conn = trino.dbapi.connect(host=HOST, port=FTE_PORT, user="learn")
    wait_for(lambda: active_nodes(conn) == 2, timeout=120, what="FTE 노드 2개")
    return conn


def active_nodes(conn):
    """워커가 재시작 중이면 쿼리 자체가 실패하므로 0 으로 센다."""
    try:
        return run(conn, "SELECT count(*) FROM system.runtime.nodes WHERE state = 'active'")[0][0]
    except trino.exceptions.TrinoQueryError:
        return 0
