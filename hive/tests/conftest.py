"""docker-compose.yml(또는 scripts/hive-local.sh) 로 띄운 로컬 HiveServer2(127.0.0.1:10000) 에 붙는 공용 픽스처.

- HiveServer2 가 없으면 세션 전체를 skip 한다.
- 다른 서버로 돌리려면 LEARN_HIVE_HOST/LEARN_HIVE_PORT 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
- 데이터베이스는 모듈마다 `learn_<NN>_<uuid>` 로 만들고 끝나면 CASCADE 로 지운다. 한 모듈 안의 테스트는 그 DB 를 공유한다.
- 웨어하우스는 로컬 파일시스템이다. Hive 가 알려 주는 Location(file:/opt/hive/data/... 또는 file:<repo>/hive/.hive/data/...)을
  `host_path()` 로 호스트 경로로 바꿔 파일을 직접 본다. `LOAD DATA LOCAL` 용 파일은 `staging` 디렉터리에 두고
  HS2 가 보는 경로는 `hs2_path()` 로 얻는다 (docker 모드와 로컬 모드가 다르다).
"""
import os
import socket
import uuid
from pathlib import Path

import pytest
from impala import dbapi

HERE = Path(__file__).resolve().parent.parent
HOST = os.environ.get("LEARN_HIVE_HOST", "127.0.0.1")
PORT = int(os.environ.get("LEARN_HIVE_PORT", "10000"))
HMS_PORT = int(os.environ.get("LEARN_HMS_PORT", "9083"))
WEBUI_PORT = int(os.environ.get("LEARN_HIVE_WEBUI_PORT", "10002"))
PG_DSN_TEMPLATE = "host=127.0.0.1 port=15434 dbname=metastore user=hive password={password}"
HOST_DATA = HERE / "data"                           # 호스트에서 본 /opt/hive/data (compose bind mount). .hive/data 로 가는 심링크: 경로에 .hive 가 끼면 ACID 가 0행
if not HOST_DATA.exists() and (HERE / ".hive" / "data").is_dir():
    HOST_DATA.symlink_to(Path(".hive") / "data")
CONTAINER_DATA = "/opt/hive/data"                   # docker 모드에서 HS2 가 보는 경로
STAGING = HOST_DATA / "staging"


def load_dotenv() -> dict:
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


def port_open(port, host=HOST, timeout=2) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def is_docker_mode() -> bool:
    """로컬 스크립트가 띄웠으면 pid 파일이 있다. 아니면 docker compose 로 본다."""
    return not (HERE / ".hive" / "hiveserver2.pid").exists()


def hs2_data_path(rel: str) -> str:
    """.hive/data/<rel> 을 HS2 가 보는 경로로 (LOCATION, LOAD DATA LOCAL 에 쓴다).
    docker 모드면 /opt/hive/data/<rel>, 로컬 모드면 호스트 경로 그대로."""
    if is_docker_mode():
        return f"{CONTAINER_DATA}/{rel}"
    return str(HOST_DATA / rel)


def hs2_path(name: str) -> str:
    """staging 파일(.hive/data/staging/<name>) 을 HS2 가 보는 경로로."""
    return hs2_data_path(f"staging/{name}")


def host_path(location: str) -> Path:
    """Hive 의 Location 문자열(file:/...) 을 호스트 경로로."""
    loc = location.strip()
    for prefix in ("file:", "pfile:"):
        if loc.startswith(prefix):
            loc = loc[len(prefix):]
    while loc.startswith("//"):
        loc = loc[1:]
    if loc.startswith(CONTAINER_DATA + "/"):
        return HOST_DATA / loc[len(CONTAINER_DATA) + 1:]
    return Path(loc)


def connect(database="default", user="learn", **kwargs):
    """HiveServer2 DB-API 연결 (impyla). 기본 인증 NONE = SASL PLAIN. 사용자 이름은 아무거나 믿지만 비밀번호는 비어 있으면 거부된다 (00장)."""
    return dbapi.connect(host=HOST, port=PORT, auth_mechanism="PLAIN", user=user, password="any", database=database, **kwargs)


def session_cursor(conn):
    """연결당 하나의 cursor. impyla 는 cursor() 마다 새 HS2 세션을 열기 때문에(03장) SET/USE 가 다른 cursor 에 보이지 않는다.
    그래서 '세션' 을 cursor 하나로 고정해 쓴다."""
    cur = getattr(conn, "_learn_cursor", None)
    if cur is None:
        cur = conn.cursor()
        conn._learn_cursor = cur
    return cur


def run(conn, sql, params=None):
    """한 문장을 연결의 세션 cursor 로 실행하고 결과가 있으면 모든 행을, 없으면 [] 을 돌려준다."""
    cur = session_cursor(conn)
    cur.execute(sql, params)
    return cur.fetchall() if cur.description else []


def describe_formatted(conn, table, partition=None) -> dict:
    """DESCRIBE FORMATTED 를 dict 로. columns/partition_columns 는 (이름, 타입) 목록, params/storage_params 는 dict,
    나머지 상세 항목은 'Location:' 처럼 콜론이 붙은 원래 키 그대로. partition="dt='2024-01-01'" 이면 그 파티션의 정보."""
    info = {"columns": [], "partition_columns": [], "params": {}, "storage_params": {}}
    section = "columns"
    spec = f" PARTITION ({partition})" if partition else ""
    for col, typ, comment in run(conn, f"DESCRIBE FORMATTED {table}{spec}"):
        col = (col or "").strip()
        typ = (typ or "").strip()
        comment = (comment or "").strip()
        if col.startswith("# Partition Information"):
            section = "partition_columns"
            continue
        if col.startswith("# Detailed Table Information") or col.startswith("# Detailed Partition Information"):
            section = "detail"
            continue
        if col.startswith("# Storage Information"):
            section = "storage"
            continue
        if col.startswith("#") or (not col and not typ):
            continue
        if section in ("columns", "partition_columns"):
            if col == "col_name":
                continue
            info[section].append((col, typ))
        elif section == "detail":
            if col in ("Table Parameters:", "Partition Parameters:"):
                section = "params"
            else:
                info[col] = typ
        elif section == "params":
            if col:
                section = "detail"
                info[col] = typ
            else:
                info["params"][typ] = comment
        elif section == "storage":
            if col == "Storage Desc Params:":
                section = "storage_params"
            else:
                info[col] = typ
        elif section == "storage_params":
            if col:
                section = "storage"
                info[col] = typ
            else:
                info["storage_params"][typ] = comment
    return info


def table_files(conn, table, suffix=None) -> list[Path]:
    """테이블 Location 아래의 데이터 파일(재귀, 숨김/메타 파일 제외)."""
    root = host_path(describe_formatted(conn, table)["Location:"])
    files = [p for p in root.rglob("*") if p.is_file() and not p.name.startswith((".", "_"))]
    if suffix:
        files = [p for p in files if p.name.endswith(suffix)]
    return sorted(files)


def unique(prefix="t"):
    return f"learn_{prefix}_{uuid.uuid4().hex[:8]}"


@pytest.fixture(scope="session")
def env():
    e = load_dotenv()
    if "LEARN_PG_PASSWORD" not in e:
        pytest.skip(".env 가 필요하다 (cp .env.example .env)")
    return e


@pytest.fixture(scope="session")
def hive():
    """세션 공용 연결. HiveServer2 가 없으면 skip."""
    if not port_open(PORT):
        pytest.skip(f"HiveServer2 {HOST}:{PORT} 에 접근할 수 없음. hive/ 에서 `docker compose up -d --wait` 또는 `scripts/hive-local.sh up`")
    conn = connect()
    assert run(conn, "SELECT 1")[0][0] == 1
    yield conn
    conn.close()


@pytest.fixture(scope="module")
def db(hive, request):
    """모듈 전용 데이터베이스. 모듈 이름의 번호(test_03_... → 03)를 접두어로 쓴다."""
    num = request.module.__name__.split("_")[1]
    name = unique(num)
    run(hive, f"CREATE DATABASE {name}")
    yield name
    run(hive, f"DROP DATABASE IF EXISTS {name} CASCADE")


@pytest.fixture
def conn(hive, db):
    """테스트마다 새 연결(= 새 HS2 세션). SET 으로 바꾼 설정이 다른 테스트로 새지 않게. 기본 DB 는 모듈 DB."""
    c = connect(database=db)
    yield c
    session_cursor(c).close()
    c.close()


@pytest.fixture
def cur(conn):
    """conn 의 세션 cursor (run() 과 같은 세션)."""
    return session_cursor(conn)


@pytest.fixture(scope="session")
def staging():
    STAGING.mkdir(parents=True, exist_ok=True)
    return STAGING
