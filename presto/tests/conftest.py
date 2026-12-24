"""docker-compose.yml 로 띄운 로컬 Presto(127.0.0.1:18090) 에 붙는 공용 픽스처.

- Presto 가 없으면 세션 전체를 skip 한다 (`docker compose up -d --wait` 안내).
- 다른 클러스터로 돌리려면 LEARN_PRESTO_HOST/LEARN_PRESTO_PORT 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
- 자격 증명(S3, PostgreSQL)은 .env 에서 읽는다 (.env.example 참고). docker compose 도 같은 파일을 읽는다.
- 테이블/스키마 이름은 `learn_` 접두어 + uuid 로 만들고 테스트가 끝나면 지운다.
"""
import os
import time
import uuid
from pathlib import Path

import prestodb.dbapi
import pytest
import requests

HERE = Path(__file__).resolve().parent.parent
HOST = os.environ.get("LEARN_PRESTO_HOST", "127.0.0.1")
PORT = int(os.environ.get("LEARN_PRESTO_PORT", "18090"))
S3_ENDPOINT = os.environ.get("LEARN_S3_ENDPOINT", "http://127.0.0.1:19002")
PG_DSN_TEMPLATE = "host=127.0.0.1 port=15433 dbname=learn user=learn password={password}"


def load_dotenv() -> dict:
    """presto/.env 를 읽는다 (환경 변수가 있으면 환경 변수가 이긴다)."""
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
    """DB-API 연결. 기본 사용자는 learn (인증 없음: X-Presto-User 헤더의 사용자 이름을 그대로 믿는다)."""
    return prestodb.dbapi.connect(host=HOST, port=PORT, user=user, catalog=catalog, schema=schema, **kwargs)


def run(conn, sql, params=None):
    """한 문장을 실행하고 모든 행을 돌려준다 (execute 가 끝까지 폴링하므로 DDL/DML 도 여기서 완료된다)."""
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
def presto_conn():
    """세션 공용 연결. coordinator 가 없거나 아직 뜨는 중이면 skip."""
    try:
        info = requests.get(f"http://{HOST}:{PORT}/v1/info", timeout=5).json()
    except requests.RequestException as e:
        pytest.skip(f"Presto {HOST}:{PORT} 에 접근할 수 없음 ({e}). presto/ 에서 `docker compose up -d --wait`")
    if info.get("starting"):
        pytest.skip("Presto 가 아직 뜨는 중이다. 잠시 뒤 다시 실행")
    conn = connect()
    # worker 가 붙을 때까지 기다린다 (coordinator 만 있으면 쿼리가 실행되지 않는다)
    wait_for(lambda: run(conn, "SELECT count(*) FROM system.runtime.nodes WHERE state = 'active'")[0][0] >= 2,
             timeout=90, what="active 노드 2개")
    yield conn
    conn.close()


@pytest.fixture
def conn(presto_conn):
    """테스트마다 새 연결 (세션 속성/트랜잭션이 다른 테스트로 새지 않게)."""
    c = connect()
    yield c
    c.close()


NATIVE_PORT = int(os.environ.get("LEARN_PRESTO_NATIVE_PORT", "18091"))


@pytest.fixture(scope="session")
def native_conn(env):
    """11장: `docker compose --profile native` 로 띄운 Presto C++ 워커 클러스터(coordinator 18091). 없으면 skip."""
    try:
        info = requests.get(f"http://{HOST}:{NATIVE_PORT}/v1/info", headers={"X-Presto-User": "learn"}, timeout=3).json()
    except requests.RequestException:
        pytest.skip("native cluster not running (docker compose --profile native up -d)")
    if info.get("starting"):
        pytest.skip("native coordinator still starting")
    conn = prestodb.dbapi.connect(host=HOST, port=NATIVE_PORT, user="learn")
    wait_for(lambda: len(run(conn, "SELECT * FROM system.runtime.nodes WHERE state = 'active' AND NOT coordinator")) >= 1, 120, 2, "native worker")
    return conn


SECURE_PORT = int(os.environ.get("LEARN_PRESTO_SECURE_PORT", "18092"))
SECURE_DIR = Path(__file__).resolve().parent.parent / ".presto" / "secure"


def secure_connect(user, password, principal=None, **kwargs):
    """12장: HTTPS + 비밀번호 인증 클러스터에 붙는다. 자체 서명 인증서는 scripts/make-secure-files.sh 가 만든 presto.crt 로 검증한다."""
    from prestodb.auth import BasicAuthentication

    conn = prestodb.dbapi.connect(
        host=HOST, port=SECURE_PORT, user=user, http_scheme="https",
        auth=BasicAuthentication(principal or user, password), **kwargs,
    )
    conn._http_session.verify = str(SECURE_DIR / "presto.crt")
    return conn


@pytest.fixture(scope="session")
def secure_env(env):
    """secure 프로필 클러스터가 없으면 skip. (alice 비밀번호, bob 비밀번호) 를 준다."""
    if not (SECURE_DIR / "presto.crt").exists():
        pytest.skip("scripts/make-secure-files.sh not run")
    try:
        code = requests.get(f"https://{HOST}:{SECURE_PORT}/v1/info", verify=str(SECURE_DIR / "presto.crt"), timeout=3).status_code
    except requests.RequestException:
        pytest.skip("secure cluster not running (docker compose --profile secure up -d)")
    assert code == 401
    return env["LEARN_PRESTO_ALICE_PASSWORD"], env["LEARN_PRESTO_BOB_PASSWORD"]


TRINO_PORT = int(os.environ.get("LEARN_TRINO_COMPARE_PORT", "18093"))


@pytest.fixture(scope="session")
def trino_conn(env):
    """14장: `--profile compare` 의 Trino 484 단일 노드. 없으면 skip."""
    import trino

    try:
        info = requests.get(f"http://{HOST}:{TRINO_PORT}/v1/info", timeout=3).json()
    except (requests.RequestException, ValueError):
        pytest.skip("trino compare node not running (docker compose --profile compare up -d)")
    if info.get("starting"):
        pytest.skip("trino compare node still starting")
    return trino.dbapi.connect(host=HOST, port=TRINO_PORT, user="learn")
