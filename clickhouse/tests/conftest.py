"""docker-compose.yml 로 띄운 로컬 ClickHouse 에 붙는 공용 픽스처.

- 서버가 없으면 세션 전체를 skip 한다 (`cp .env.example .env && docker compose up -d --wait` 안내).
- 다른 서버로 돌리려면 LEARN_CH_HOST/LEARN_CH_HTTP_PORT 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
- 비밀번호/S3 자격 증명은 `.env`(LEARN_CH_PASSWORD, LEARN_S3_*) 에서 읽는다. 커밋하지 않는다.
- 테스트 모듈마다 `db` 픽스처가 전용 데이터베이스 `learn_<장>_<uuid>` 를 만들고 끝나면 DROP 한다.
  `ch` 는 그 DB 를 기본 DB 로 하는 모듈 스코프 clickhouse-connect 클라이언트다. 한 모듈 안의 테스트는 파일 순서대로 실행되며 DB 를 공유한다.
- `q()` 는 행 리스트(tuple), `rows()` 는 dict 행, `q1()` 은 첫 행 첫 열. 결과의 `summary`(read_rows 등) 는 `run()` 으로 받는다.
"""
import os
import re
import subprocess
import time
import uuid
from pathlib import Path

import clickhouse_connect
import pytest

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"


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

HOST = os.environ.get("LEARN_CH_HOST", "127.0.0.1")
HTTP_PORT = int(os.environ.get("LEARN_CH_HTTP_PORT", "18123"))
NATIVE_PORT = int(os.environ.get("LEARN_CH_NATIVE_PORT", "19009"))
USER = os.environ.get("LEARN_CH_USER", "default")
PASSWORD = os.environ.get("LEARN_CH_PASSWORD", "")
CONTAINER = os.environ.get("LEARN_CH_CONTAINER", "learn-clickhouse")
HTTP_URL = f"http://{HOST}:{HTTP_PORT}"
S3_ENDPOINT = os.environ.get("LEARN_S3_ENDPOINT", "http://127.0.0.1:19020")            # 호스트에서 보는 RustFS
S3_ENDPOINT_INTERNAL = os.environ.get("LEARN_S3_ENDPOINT_INTERNAL", "http://rustfs:9000")   # ClickHouse 컨테이너에서 보는 RustFS
S3_ACCESS_KEY = os.environ.get("LEARN_S3_ACCESS_KEY", "")
S3_SECRET_KEY = os.environ.get("LEARN_S3_SECRET_KEY", "")


def get_client(database=None, host=HOST, port=HTTP_PORT, username=USER, password=PASSWORD, **settings):
    return clickhouse_connect.get_client(host=host, port=port, username=username, password=password,
                                         database=database or "default", settings=settings or None,
                                         connect_timeout=5, send_receive_timeout=600)


def q(client, sql, params=None, **settings):
    """한 문장을 실행하고 행 리스트(tuple) 를 돌려준다."""
    return client.query(sql, parameters=params, settings=settings or None).result_rows


def rows(client, sql, params=None, **settings):
    """dict 행 리스트."""
    r = client.query(sql, parameters=params, settings=settings or None)
    return [dict(zip(r.column_names, row)) for row in r.result_rows]


def q1(client, sql, params=None, **settings):
    """첫 행 첫 열 (없으면 None)."""
    r = q(client, sql, params, **settings)
    return r[0][0] if r else None


def run(client, sql, params=None, **settings):
    """QueryResult 자체를 돌려준다 (`.result_rows`, `.summary['read_rows']`, `.query_id`)."""
    return client.query(sql, parameters=params, settings=settings or None)


def cmd(client, sql, params=None, data=None, **settings):
    """DDL/DML 등 결과 집합이 없는 문장."""
    return client.command(sql, parameters=params, data=data, settings=settings or None)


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


def flush_logs(client):
    cmd(client, "SYSTEM FLUSH LOGS")


def query_log(client, query_id, event_type="QueryFinish"):
    """system.query_log 에서 해당 query_id 의 행을 (flush 후) 돌려준다."""
    def fetch():
        flush_logs(client)
        r = rows(client, "SELECT * FROM system.query_log WHERE query_id = {qid:String} AND type = {t:String} ORDER BY event_time_microseconds DESC LIMIT 1",
                 {"qid": query_id, "t": event_type})
        return r[0] if r else None
    return wait_for(fetch, timeout=30, what=f"query_log row for {query_id}")


def parts(client, db, table, active=True):
    """system.parts 의 해당 테이블 파트 목록 (기본은 active 만)."""
    cond = "AND active" if active else ""
    return rows(client, f"""SELECT name, partition, partition_id, rows, level, active, bytes_on_disk, marks, min_block_number, max_block_number, path
                           FROM system.parts WHERE database = {{db:String}} AND table = {{t:String}} {cond} ORDER BY name""",
                {"db": db, "t": table})


def docker_exec(*args, check=True):
    """ClickHouse 컨테이너 안에서 명령을 실행한다 (파트 디렉터리 확인 등)."""
    return subprocess.run(["docker", "exec", CONTAINER, *args], capture_output=True, text=True, check=check)


def server_available():
    try:
        c = get_client()
        return q1(c, "SELECT 1") == 1
    except Exception:
        return False


@pytest.fixture(scope="session")
def server():
    if not server_available():
        pytest.skip(f"ClickHouse 가 {HTTP_URL} 에 없다: cd clickhouse && cp .env.example .env && docker compose up -d --wait")


@pytest.fixture(scope="session")
def client(server):
    """default DB 에 붙은 세션 클라이언트 (system 테이블 조회 등)."""
    c = get_client()
    yield c
    c.close()


@pytest.fixture(scope="module")
def db(client, request):
    """모듈 전용 데이터베이스 learn_<장>_<uuid>."""
    m = re.match(r"test_(\d+)_", request.module.__name__)
    num = m.group(1) if m else "xx"
    name = f"learn_{num}_{uuid.uuid4().hex[:8]}"
    cmd(client, f"CREATE DATABASE {name}")
    yield name
    cmd(client, f"DROP DATABASE IF EXISTS {name} SYNC")


@pytest.fixture(scope="module")
def ch(db):
    """모듈 DB 를 기본 DB 로 하는 클라이언트."""
    c = get_client(database=db)
    yield c
    c.close()
