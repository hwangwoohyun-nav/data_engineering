"""00. 환경과 카탈로그 — 카탈로그는 'metadata.json 이 어디인가' 만 안다."""
import json
import sqlite3

import pyarrow as pa
import pyiceberg
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.types import LongType, NestedField, StringType

from conftest import files, rows, sorted_rows, table_dir

SCHEMA = Schema(NestedField(1, "id", LongType(), required=True), NestedField(2, "name", StringType()))


def test_versions():
    assert pyiceberg.__version__ == "0.12.0"
    assert pa.__version__ == "27.0.0"


def test_create_table_writes_only_metadata(catalog, warehouse):
    t = catalog.create_table("db.users", schema=SCHEMA)
    d = table_dir(t)
    assert d == warehouse / "db" / "users"                          # <warehouse>/<ns>/<table> (Spark 의 <ns>.db 가 아니다)
    metas = files(d, ".metadata.json")
    assert len(metas) == 1 and metas[0].parent.name == "metadata"
    assert files(d, ".parquet") == [] and files(d, ".avro") == []   # 데이터도 스냅샷도 아직 없다
    assert t.current_snapshot() is None and t.format_version == 2
    meta = json.loads(metas[0].read_text())
    assert meta["format-version"] == 2 and meta["snapshots"] == [] and meta.get("current-snapshot-id") is None   # 키 자체가 없다 (None 은 생략)


def test_catalog_stores_only_metadata_location(catalog, warehouse):
    t = catalog.create_table("db.users", schema=SCHEMA)
    con = sqlite3.connect(warehouse.parent / "catalog.db")
    cols = [c[1] for c in con.execute("pragma table_info(iceberg_tables)")]
    assert cols == ["catalog_name", "table_namespace", "table_name", "metadata_location", "previous_metadata_location", "iceberg_type"]
    (loc, prev) = con.execute("select metadata_location, previous_metadata_location from iceberg_tables").fetchone()
    assert loc == t.metadata_location and prev is None            # 스키마/스냅샷은 카탈로그에 없다. 포인터뿐
    t.append(rows(3))
    (loc2, prev2) = con.execute("select metadata_location, previous_metadata_location from iceberg_tables").fetchone()
    assert loc2 == t.metadata_location != loc and prev2 == loc      # 커밋 = 포인터를 새 metadata.json 으로 바꾸기
    assert len(files(table_dir(t), ".metadata.json")) == 2          # 옛 파일은 남는다


def test_load_from_fresh_catalog_instance(catalog, warehouse):
    catalog.create_table("db.users", schema=SCHEMA).append(rows(2))
    cat2 = SqlCatalog("learn", uri=f"sqlite:///{warehouse.parent}/catalog.db", warehouse=f"file://{warehouse}")
    t2 = cat2.load_table("db.users")
    assert sorted_rows(t2.scan().to_arrow()) == [{"id": 0, "name": "n0"}, {"id": 1, "name": "n1"}]
    assert cat2.list_tables("db") == [("db", "users")]
    with pytest.raises(NoSuchTableError):
        cat2.load_table("db.nope")


def test_static_table_opens_metadata_file_without_catalog(catalog):
    t = catalog.create_table("db.users", schema=SCHEMA)
    t.append(rows(2))
    s = StaticTable.from_metadata(t.metadata_location)             # 카탈로그 없이 metadata.json 경로만으로
    assert sorted_rows(s.scan().to_arrow()) == sorted_rows(t.scan().to_arrow())
    assert s.current_snapshot().snapshot_id == t.current_snapshot().snapshot_id
    with pytest.raises(Exception):                                  # 커밋할 카탈로그가 없으니 쓰기는 못 한다
        s.append(rows(1, start=2))
    t.append(rows(1, start=2))
    assert len(s.scan().to_arrow()) == 2 and len(t.scan().to_arrow()) == 3   # 고정된 metadata.json 이라 새 커밋이 안 보인다


def test_append_and_scan_roundtrip(catalog):
    t = catalog.create_table("db.users", schema=SCHEMA)
    t.append(rows(5))
    assert t.scan().count() == 5
    assert sorted_rows(t.scan(row_filter="id >= 3").to_arrow()) == [{"id": 3, "name": "n3"}, {"id": 4, "name": "n4"}]
    assert t.scan(selected_fields=("name",)).to_arrow().column_names == ["name"]
    assert len(files(table_dir(t), ".parquet")) == 1                # append 한 번 = parquet 한 개 (작은 데이터)
