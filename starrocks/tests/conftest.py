"""docker-compose.yml 로 띄운 로컬 StarRocks(allin1) 에 붙는 공용 픽스처.

- 서버가 없으면 세션 전체를 skip 한다 (`docker compose up -d --wait` 안내).
- 다른 서버로 돌리려면 LEARN_STARROCKS_HOST/PORT 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
- 테스트 모듈마다 `db` 픽스처가 전용 데이터베이스 `learn_<모듈>_<uuid>` 를 만들고 끝나면 DROP 한다.
  한 모듈 안의 테스트는 파일 순서대로 실행되며 그 DB 를 공유한다.
- `sql()` 은 pymysql 로 한 문장을 실행해 행 리스트(tuple)를 돌려준다. 결과가 없는 문장은 []. `rows()` 는 dict 행.
- `stream_load()` 는 feproxy(127.0.0.1:18030) 를 통해 Stream Load HTTP API 를 부른다.
"""
import io
import json
import os
import re
import time
import uuid
from pathlib import Path

import pymysql
import pytest
import requests

HOST = os.environ.get("LEARN_STARROCKS_HOST", "127.0.0.1")
PORT = int(os.environ.get("LEARN_STARROCKS_PORT", "19030"))
HTTP = os.environ.get("LEARN_STARROCKS_HTTP", "http://127.0.0.1:18030")   # feproxy (nginx) → FE 8030, BE redirect 흡수
USER = os.environ.get("LEARN_STARROCKS_USER", "root")
PASSWORD = os.environ.get("LEARN_STARROCKS_PASSWORD", "")
CONTAINER = os.environ.get("LEARN_STARROCKS_CONTAINER", "learn-starrocks")
S3_ENDPOINT = os.environ.get("LEARN_S3_ENDPOINT", "http://127.0.0.1:19000")        # 호스트에서 보는 RustFS
S3_ENDPOINT_INTERNAL = os.environ.get("LEARN_S3_ENDPOINT_INTERNAL", "http://rustfs:9000")   # StarRocks 컨테이너에서 보는 RustFS
DATA_DIR = Path(__file__).resolve().parent.parent / "data"


def connect(database=None, **kw):
    return pymysql.connect(host=HOST, port=PORT, user=USER, password=PASSWORD, database=database,
                           autocommit=True, connect_timeout=10, read_timeout=600, **kw)


def sql(conn, stmt, params=None):
    """한 문장을 실행하고 행 리스트를 돌려준다 (DDL/DML 은 [])."""
    with conn.cursor() as cur:
        cur.execute(stmt, params)
        return list(cur.fetchall()) if cur.description else []


def rows(conn, stmt, params=None):
    """dict 행 리스트."""
    with conn.cursor(pymysql.cursors.DictCursor) as cur:
        cur.execute(stmt, params)
        return list(cur.fetchall()) if cur.description else []


def scalar(conn, stmt, params=None):
    r = sql(conn, stmt, params)
    return r[0][0] if r else None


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


def env_file():
    """.env 를 읽는다 (없으면 {}). 값에 실제 키를 노트/테스트에 적지 않는다."""
    env = {}
    p = DATA_DIR.parent / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    return env


@pytest.fixture(scope="session")
def conn():
    """세션 공용 연결. 서버가 없으면 skip."""
    try:
        c = connect()
    except Exception as e:   # pymysql.err.OperationalError 등
        pytest.skip(f"StarRocks {HOST}:{PORT} 에 접근할 수 없음 ({e}). starrocks/ 에서 `docker compose up -d --wait`")
    yield c
    c.close()


@pytest.fixture(scope="module")
def db(conn, request):
    """모듈 전용 데이터베이스 이름. 만들고 USE 한 뒤, 모듈이 끝나면 DROP 한다."""
    mod = re.sub(r"^test_", "", request.module.__name__)[:20]
    name = f"learn_{mod}_{uuid.uuid4().hex[:6]}"
    sql(conn, f"CREATE DATABASE {name}")
    sql(conn, f"USE {name}")
    yield name
    sql(conn, f"DROP DATABASE IF EXISTS {name} FORCE")


def stream_load(db, table, data, label=None, fmt="csv", **headers):
    """Stream Load. data 는 str/bytes. 응답 JSON 을 돌려준다 (Status: Success / Fail / Label Already Exists ...)."""
    h = {"Expect": "100-continue", "format": fmt, **headers}
    if label:
        h["label"] = label
    if isinstance(data, str):
        data = data.encode()
    r = requests.put(f"{HTTP}/api/{db}/{table}/_stream_load", data=data, headers=h, auth=(USER, PASSWORD),
                     allow_redirects=False, timeout=120)
    r.raise_for_status()
    return r.json()


def wait_load_finished(conn, db, label, timeout=120):
    """SHOW LOAD 로 label 의 상태가 FINISHED/CANCELLED 가 될 때까지 기다려 그 행(dict)을 돌려준다."""
    def check():
        r = rows(conn, f"SHOW LOAD FROM {db} WHERE LABEL = %s", (label,))
        return r[0] if r and r[0]["State"] in ("FINISHED", "CANCELLED") else None
    return wait_for(check, timeout=timeout, what=f"load {label} 완료")


def s3_client():
    """RustFS 용 boto3 클라이언트. .env 가 없거나 서비스가 없으면 skip."""
    import boto3
    from botocore.config import Config
    env = env_file()
    if "LEARN_S3_ACCESS_KEY" not in env:
        pytest.skip(".env 에 LEARN_S3_ACCESS_KEY/SECRET_KEY 가 필요하다 (.env.example 참고)")
    c = boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id=env["LEARN_S3_ACCESS_KEY"],
                     aws_secret_access_key=env["LEARN_S3_SECRET_KEY"], region_name="us-east-1",
                     config=Config(connect_timeout=5, retries={"max_attempts": 1}))
    try:
        c.list_buckets()
    except Exception as e:
        pytest.skip(f"RustFS {S3_ENDPOINT} 에 접근할 수 없음 ({e}). starrocks/ 에서 `docker compose up -d --wait`")
    return c


def s3_props(prefix="aws.s3"):
    """StarRocks 쪽에서 RustFS 에 붙을 때 쓰는 속성 (FILES(), storage volume, 외부 카탈로그)."""
    env = env_file()
    return {f"{prefix}.endpoint": S3_ENDPOINT_INTERNAL, f"{prefix}.access_key": env["LEARN_S3_ACCESS_KEY"],
            f"{prefix}.secret_key": env["LEARN_S3_SECRET_KEY"], f"{prefix}.region": "us-east-1",
            f"{prefix}.enable_path_style_access": "true", f"{prefix}.enable_ssl": "false"}


def props_sql(props: dict) -> str:
    return ", ".join(f'"{k}" = "{v}"' for k, v in props.items())


def docker_exec(*cmd, container=CONTAINER, check=True, timeout=120) -> str:
    """컨테이너 안에서 명령을 실행한다 (로그/파일 관찰용)."""
    import shutil
    import subprocess
    if not shutil.which("docker"):
        pytest.skip("docker 가 없어 컨테이너 안을 볼 수 없음")
    r = subprocess.run(["docker", "exec", container, *cmd], capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ docker exec {container} {' '.join(cmd)}\n{r.stderr.strip()}")
    return r.stdout


def csv_bytes(records, sep=",") -> bytes:
    buf = io.StringIO()
    for rec in records:
        buf.write(sep.join("" if v is None else str(v) for v in rec) + "\n")
    return buf.getvalue().encode()


def json_lines(records) -> bytes:
    return "\n".join(json.dumps(r, ensure_ascii=False) for r in records).encode()
