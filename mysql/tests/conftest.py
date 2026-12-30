"""docker-compose.yml 로 띄운 로컬 MySQL 26.10 (소스 + 레플리카) 에 붙는 공용 픽스처.

- 서버가 없으면 세션 전체를 skip 한다 (`cp .env.example .env && docker compose up -d --build --wait` 안내).
- 다른 서버로 돌리려면 LEARN_MYSQL_HOST/LEARN_MYSQL_PORT 로 지정한다 (실제 운영 서버에 절대 돌리지 않는다:
  SET GLOBAL/PERSIST, KILL, FLUSH, PURGE BINARY LOGS, docker kill 을 쓴다).
- 비밀번호는 `.env`(LEARN_MYSQL_ROOT_PASSWORD, LEARN_MYSQL_REPL_PASSWORD) 에서 읽는다. 커밋하지 않는다.
- 테스트 모듈마다 `db` 픽스처가 전용 데이터베이스 `learn_<장>_<uuid>` 를 만들고 끝나면 DROP 한다.
  `conn` 은 그 DB 에 붙은 모듈 스코프 autocommit 연결이다. 한 모듈 안의 테스트는 파일 순서대로 실행되며 DB 를 공유한다.
  트랜잭션이 필요한 테스트는 `connect(db, autocommit=False)` 로 세션을 따로 연다.
- `q()` 는 행 리스트(tuple), `rows()` 는 dict 행, `q1()` 은 첫 행 첫 열, `run()` 은 커서(rowcount/lastrowid/warnings).
- 레플리카(11장) 는 `REPLICA_PORT` 로 붙고 없으면 그 장만 skip. `extra`(--profile extra) 도 마찬가지.
"""
import os
import re
import subprocess
import time
import uuid
from pathlib import Path

import mysql.connector
import pytest
from mysql.connector import errors as mysql_errors  # noqa: F401  (테스트에서 conftest 경유로 import)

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

HOST = os.environ.get("LEARN_MYSQL_HOST", "127.0.0.1")
PORT = int(os.environ.get("LEARN_MYSQL_PORT", "13316"))
REPLICA_PORT = int(os.environ.get("LEARN_MYSQL_REPLICA_PORT", "13317"))
EXTRA_PORT = int(os.environ.get("LEARN_MYSQL_EXTRA_PORT", "13318"))
USER = os.environ.get("LEARN_MYSQL_USER", "root")
PASSWORD = os.environ.get("LEARN_MYSQL_ROOT_PASSWORD", "")
REPL_PASSWORD = os.environ.get("LEARN_MYSQL_REPL_PASSWORD", "")
CONTAINER = os.environ.get("LEARN_MYSQL_CONTAINER", "learn-mysql")
REPLICA_CONTAINER = os.environ.get("LEARN_MYSQL_REPLICA_CONTAINER", "learn-mysql-replica")
EXTRA_CONTAINER = os.environ.get("LEARN_MYSQL_EXTRA_CONTAINER", "learn-mysql-extra")
DATADIR = "/var/lib/mysql"


def connect(database=None, autocommit=True, port=PORT, user=USER, password=PASSWORD, host=HOST, **kw):
    """새 연결 (= 서버에 스레드 하나). 기본은 autocommit (커넥터 기본값은 False 라 명시한다)."""
    params = {"host": host, "port": port, "user": user, "password": password, "autocommit": autocommit,
              "connection_timeout": 5, "allow_local_infile": True, **kw}
    if database:
        params["database"] = database
    return mysql.connector.connect(**params)


def q(conn, sql, params=None, **cursor_kw):
    """한 문장을 실행하고 행 리스트(tuple) 를 돌려준다. 결과 집합이 없으면 []."""
    with conn.cursor(**cursor_kw) as cur:
        cur.execute(sql, params)
        return cur.fetchall() if cur.description else []


def rows(conn, sql, params=None):
    """dict 행 리스트."""
    return q(conn, sql, params, dictionary=True)


def q1(conn, sql, params=None):
    """첫 행 첫 열 (없으면 None)."""
    r = q(conn, sql, params)
    return r[0][0] if r else None


def run(conn, sql, params=None, **cursor_kw):
    """실행하고 커서를 돌려준다 (`.rowcount`, `.lastrowid`, `.fetchwarnings()`). 결과 집합은 버린다."""
    cur = conn.cursor(**cursor_kw)
    cur.execute(sql, params)
    if cur.description:
        cur.fetchall()
    return cur


def var(conn, name, scope="SESSION"):
    """SELECT @@SESSION.name / @@GLOBAL.name"""
    return q1(conn, f"SELECT @@{scope}.{name}")


def status(conn, name, scope="GLOBAL"):
    """SHOW GLOBAL|SESSION STATUS LIKE name → 값(숫자면 int)."""
    r = q(conn, f"SHOW {scope} STATUS LIKE %s", (name,))
    if not r:
        return None
    v = r[0][1]
    return int(v) if isinstance(v, str) and re.fullmatch(r"-?\d+", v) else v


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


def docker_exec(*args, container=CONTAINER, check=True, binary=False):
    """컨테이너 안에서 명령을 실행한다 (데이터 디렉터리 확인, innochecksum, mysqlbinlog 등)."""
    return subprocess.run(["docker", "exec", container, *args], capture_output=True, text=not binary, check=check)


def read_file(path, container=CONTAINER):
    """컨테이너 안 파일을 bytes 로 읽는다 (.ibd/binlog/redo 를 직접 디코딩할 때)."""
    return docker_exec("cat", path, container=container, binary=True).stdout


def mysql_cli(sql_text, database=None, container=CONTAINER, check=True, extra=()):
    """컨테이너 안 mysql 클라이언트로 실행하고 stdout(-N: 헤더 없음, -B: 탭 구분, -r: raw) 을 돌려준다."""
    args = ["mysql", "-uroot", f"-p{PASSWORD}", "-NBr", *extra]
    if database:
        args += ["-D", database]
    return docker_exec(*args, "-e", sql_text, container=container, check=check).stdout.strip()


def docker_logs(container=CONTAINER, since=None, tail=None):
    args = ["docker", "logs"]
    if since:
        args += ["--since", since]
    if tail:
        args += ["--tail", str(tail)]
    r = subprocess.run(args + [container], capture_output=True, text=True)
    return r.stdout + r.stderr


def server_available(port=PORT):
    try:
        with connect(port=port) as c:
            return q1(c, "SELECT 1") == 1
    except Exception:
        return False


@pytest.fixture(scope="session")
def server():
    if not server_available():
        pytest.skip(f"MySQL 이 {HOST}:{PORT} 에 없다: cd mysql && cp .env.example .env && docker compose up -d --build --wait")


@pytest.fixture
def admin(server):
    """DB 를 지정하지 않은 autocommit 연결 (서버 전역 조회). 서버를 죽이는 장(04/11/14) 이 있어 함수 스코프로 매번 새로 연다."""
    c = connect()
    yield c
    c.close()


def wait_server(port=PORT, timeout=90):
    """서버 재기동을 기다린다 (04/11/14장)."""
    return wait_for(lambda: server_available(port), timeout=timeout, interval=1, what=f"server on :{port}")


@pytest.fixture(scope="module")
def db(server, request):
    """모듈 전용 데이터베이스 learn_<장>_<uuid>."""
    m = re.match(r"test_(\d+)_", request.module.__name__)
    num = m.group(1) if m else "xx"
    name = f"learn_{num}_{uuid.uuid4().hex[:8]}"
    with connect() as c:
        run(c, f"CREATE DATABASE {name}")
    yield name
    wait_server()
    with connect() as c:
        run(c, f"DROP DATABASE IF EXISTS {name}")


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
    """mysql/ 디렉터리에서 docker compose 를 실행한다 (11장 레플리카 중지/재시작, extra 프로필)."""
    return subprocess.run(["docker", "compose", *args], cwd=HERE, capture_output=True, text=True, check=check)
