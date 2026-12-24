"""공용 픽스처. 모든 장은 임시 디렉터리에 sqlite 카탈로그 + 로컬 warehouse 를 만든다 (11장 REST/S3, 12장 Spark 제외)."""
from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "warehouse"


@pytest.fixture
def catalog(warehouse: Path) -> SqlCatalog:
    """sqlite 한 파일이 카탈로그, 그 옆 디렉터리가 warehouse."""
    cat = SqlCatalog("learn", uri=f"sqlite:///{warehouse.parent}/catalog.db", warehouse=f"file://{warehouse}")
    cat.create_namespace("db")
    return cat


def rows(n: int, start: int = 0, **extra) -> pa.Table:
    """id/name 두 열짜리 테스트 데이터. extra 로 열을 더한다 (값은 길이 n 의 리스트)."""
    ids = list(range(start, start + n))
    data = {"id": ids, "name": [f"n{i}" for i in ids], **extra}
    fields = [pa.field("id", pa.int64(), nullable=False), pa.field("name", pa.string())]   # required 열은 nullable=False 여야 append 된다 (00장 함정)
    fields += [pa.field(k, pa.array(v).type) for k, v in extra.items()]
    return pa.table(data, schema=pa.schema(fields))


def files(root: Path, suffix: str) -> list[Path]:
    return sorted(p for p in root.rglob(f"*{suffix}") if p.is_file())


def table_dir(table) -> Path:
    return Path(table.location().removeprefix("file://"))


def sorted_rows(tbl: pa.Table, by: str = "id") -> list[dict]:
    return tbl.sort_by(by).to_pylist()


# ---- 11장: REST 카탈로그 + RustFS(S3). docker compose up -d 로 띄운다. 없으면 skip ----
import os
import uuid

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parent.parent
ENV = {**dotenv_values(ROOT / ".env.example"), **dotenv_values(ROOT / ".env"), **os.environ}
REST_URI = ENV.get("LEARN_ICEBERG_REST", "http://127.0.0.1:18181")
S3_ENDPOINT = ENV.get("LEARN_S3_ENDPOINT", "http://127.0.0.1:19100")
S3_PROPS = {"s3.endpoint": S3_ENDPOINT, "s3.access-key-id": ENV.get("LEARN_S3_ACCESS_KEY", ""),
            "s3.secret-access-key": ENV.get("LEARN_S3_SECRET_KEY", ""), "s3.region": "us-east-1"}


def rest_catalog_or_skip(**extra):
    import requests
    from pyiceberg.catalog import load_catalog

    try:
        requests.get(f"{REST_URI}/v1/config", timeout=3).raise_for_status()
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"REST catalog not reachable at {REST_URI}: {e}")
    return load_catalog("rest", **{"type": "rest", "uri": REST_URI, **S3_PROPS, **extra})


@pytest.fixture(scope="session")
def s3():
    import s3fs

    fs = s3fs.S3FileSystem(key=S3_PROPS["s3.access-key-id"], secret=S3_PROPS["s3.secret-access-key"], endpoint_url=S3_ENDPOINT)
    try:
        if not fs.exists("warehouse"):
            fs.mkdir("warehouse")
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"S3 (RustFS) not reachable at {S3_ENDPOINT}: {e}")
    return fs


@pytest.fixture(scope="session")
def rest(s3):
    return rest_catalog_or_skip()


@pytest.fixture
def ns(rest):
    """테스트마다 고유 네임스페이스. 끝나면 테이블을 purge 하고 네임스페이스를 지운다."""
    name = f"learn_{uuid.uuid4().hex[:8]}"
    rest.create_namespace(name)
    yield name
    for ident in rest.list_tables(name):
        try:
            rest.purge_table(ident)
        except Exception:  # noqa: BLE001
            rest.drop_table(ident)
    rest.drop_namespace(name)
