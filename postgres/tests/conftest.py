"""docker-compose.yml 로 띄운 로컬 PostgreSQL 19 에 붙는 공용 픽스처.

- 서버가 없으면 세션 전체를 skip 한다 (`cp .env.example .env && docker compose up -d --wait` 안내).
- 다른 서버로 돌리려면 LEARN_PG_HOST/LEARN_PG_PORT 로 지정한다 (실제 운영 서버에 절대 돌리지 않는다).
- 비밀번호는 `.env`(LEARN_PG_PASSWORD, LEARN_PG_REPL_PASSWORD) 에서 읽는다. 커밋하지 않는다.
- 테스트 모듈마다 `db` 픽스처가 전용 데이터베이스 `learn_<장>_<uuid>` 를 만들고 끝나면 DROP ... WITH (FORCE) 한다.
  `conn` 은 그 DB 에 붙은 모듈 스코프 autocommit 연결이다. 한 모듈 안의 테스트는 파일 순서대로 실행되며 DB 를 공유한다.
  트랜잭션이 필요한 테스트는 `connect(db, autocommit=False)` 로 세션을 따로 연다 (psycopg 는 autocommit=False 면 첫 문장에서 암시적 BEGIN).
- `q()` 는 행 리스트(tuple), `rows()` 는 dict 행, `q1()` 은 첫 행 첫 열, `run()` 은 커서(rowcount/statusmessage).
- standby(11장)/subscriber(12장) 는 `STANDBY_PORT`/`SUB_PORT` 로 붙고 없으면 그 장만 skip.
"""
import os
import re
import subprocess
import time
import uuid
from pathlib import Path

import psycopg
import pytest
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parent.parent


def _load_env():
    """`.env` 의 KEY=VALUE 를 환경 변수에 넣는다 (이미 있는 값은 그대로)."""
    p = ROOT / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


_load_env()

HOST = os.environ.get("LEARN_PG_HOST", "127.0.0.1")
PORT = int(os.environ.get("LEARN_PG_PORT", "15440"))
STANDBY_PORT = int(os.environ.get("LEARN_PG_STANDBY_PORT", "15441"))
SUB_PORT = int(os.environ.get("LEARN_PG_SUB_PORT", "15442"))
USER = os.environ.get("LEARN_PG_USER", "postgres")
PASSWORD = os.environ.get("LEARN_PG_PASSWORD", "")
REPL_PASSWORD = os.environ.get("LEARN_PG_REPL_PASSWORD", "")
CONTAINER = os.environ.get("LEARN_PG_CONTAINER", "learn-postgres")
STANDBY_CONTAINER = os.environ.get("LEARN_PG_STANDBY_CONTAINER", "learn-postgres-standby")
SUB_CONTAINER = os.environ.get("LEARN_PG_SUB_CONTAINER", "learn-postgres-sub")


def dsn(dbname="postgres", port=PORT, user=USER, password=PASSWORD, host=HOST, **kw):
    parts = {"host": host, "port": port, "dbname": dbname, "user": user, "password": password, "connect_timeout": 5, **kw}
    return " ".join(f"{k}={v}" for k, v in parts.items())


def connect(dbname="postgres", autocommit=True, port=PORT, row_factory=None, **kw):
    """새 연결 (= 서버에 백엔드 프로세스 하나). 기본은 autocommit."""
    return psycopg.connect(dsn(dbname, port=port, **kw), autocommit=autocommit, row_factory=row_factory)


def q(conn, sql, params=None):
    """한 문장을 실행하고 행 리스트(tuple) 를 돌려준다. 결과 집합이 없으면 []."""
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall() if cur.description else []


def rows(conn, sql, params=None):
    """dict 행 리스트."""
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(sql, params)
        return cur.fetchall() if cur.description else []


def q1(conn, sql, params=None):
    """첫 행 첫 열 (없으면 None)."""
    r = q(conn, sql, params)
    return r[0][0] if r else None


def run(conn, sql, params=None):
    """실행하고 커서를 돌려준다 (`.rowcount`, `.statusmessage`)."""
    cur = conn.cursor()
    cur.execute(sql, params)
    return cur


def wait_for(pred, timeout=60, interval=0.5, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout}s waiting for {what} (last={last!r})")


def docker_exec(*args, container=CONTAINER, check=True):
    """컨테이너 안에서 명령을 실행한다 (데이터 디렉터리 확인, pg_waldump 등)."""
    return subprocess.run(["docker", "exec", container, *args], capture_output=True, text=True, check=check)


def psql(sql_text, dbname="postgres", container=CONTAINER, check=True):
    """컨테이너 안 psql 로 실행하고 stdout(-qtA: 조용히, 튜플만, 정렬 없음) 을 돌려준다."""
    return docker_exec("psql", "-U", "postgres", "-d", dbname, "-qtA", "-v", "ON_ERROR_STOP=1", "-c", sql_text,
                       container=container, check=check).stdout.strip()


def docker_logs(container=CONTAINER, since=None, tail=None):
    args = ["docker", "logs"]
    if since:
        args += ["--since", since]
    if tail:
        args += ["--tail", str(tail)]
    r = subprocess.run(args + [container], capture_output=True, text=True)
    return r.stdout + r.stderr


def server_available(port=PORT, dbname="postgres"):
    try:
        with connect(dbname, port=port) as c:
            return q1(c, "SELECT 1") == 1
    except Exception:
        return False


@pytest.fixture(scope="session")
def server():
    if not server_available():
        pytest.skip(f"PostgreSQL 이 {HOST}:{PORT} 에 없다: cd postgres && cp .env.example .env && docker compose up -d --wait")


@pytest.fixture
def admin(server):
    """postgres DB 에 붙은 autocommit 연결 (서버 전역 조회). 서버를 죽이는 장(04/11) 이 있어 함수 스코프로 매번 새로 연다."""
    c = connect("postgres")
    yield c
    c.close()


def wait_server(port=PORT, timeout=60):
    """서버 재기동을 기다린다 (04/11/14장)."""
    return wait_for(lambda: server_available(port), timeout=timeout, interval=1, what=f"server on :{port}")


@pytest.fixture(scope="module")
def db(server, request):
    """모듈 전용 데이터베이스 learn_<장>_<uuid>."""
    m = re.match(r"test_(\d+)_", request.module.__name__)
    num = m.group(1) if m else "xx"
    name = f"learn_{num}_{uuid.uuid4().hex[:8]}"
    with connect("postgres") as c:
        run(c, f"CREATE DATABASE {name}")
    yield name
    wait_server()
    with connect("postgres") as c:
        run(c, f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")


@pytest.fixture(scope="module")
def conn(db):
    """모듈 DB 에 붙은 autocommit 연결."""
    c = connect(db)
    yield c
    c.close()


@pytest.fixture(scope="function")
def tx(db):
    """autocommit=False 인 함수 스코프 연결 (끝나면 rollback 후 close)."""
    c = connect(db, autocommit=False)
    yield c
    try:
        c.rollback()
    finally:
        c.close()


HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def compose(*args, check=True):
    """postgres/ 디렉터리에서 docker compose 를 실행한다 (11장 standby 중지/재생성, 12장 구독자)."""
    return subprocess.run(["docker", "compose", *args], cwd=HERE, capture_output=True, text=True, check=check)


def recreate_standby(timeout=180):
    """승격 등으로 못 쓰게 된 standby 를 지우고 pg_basebackup 으로 다시 만든다."""
    compose("rm", "-sf", "postgres-standby")
    subprocess.run(["docker", "volume", "rm", "-f", "postgres_pg-standby-data"], capture_output=True, text=True, check=True)
    compose("up", "-d", "--wait", "postgres-standby")
    wait_server(STANDBY_PORT, timeout=timeout)
