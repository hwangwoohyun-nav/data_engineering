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
