"""notes/05-schema-evolution.md 의 증거."""
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import DeltaError, SchemaMismatchError
from deltalake.schema import Field, PrimitiveType

from conftest import read


def log_schema_fields(path, version):
    acts = [json.loads(l) for l in (path / "_delta_log" / f"{version:020d}.json").read_text().splitlines()]
    [md] = [a["metaData"] for a in acts if "metaData" in a]
    return [(f["name"], f["type"], f["nullable"]) for f in json.loads(md["schemaString"])["fields"]]


@pytest.fixture
def table(tmp_path):
    t = tmp_path / "t"
    write_deltalake(t, pa.table({"id": [1, 2], "name": ["a", "b"]}))
    return t


def test_new_column_needs_schema_mode_merge_and_old_files_are_not_rewritten(table):
    with pytest.raises(SchemaMismatchError, match="number of fields does not match: 3 vs 2"):
        write_deltalake(table, pa.table({"id": [3], "name": ["c"], "age": [30]}), mode="append")
    write_deltalake(table, pa.table({"id": [3], "name": ["c"], "age": [30]}), mode="append", schema_mode="merge")
    assert log_schema_fields(table, 1) == [("id", "long", True), ("name", "string", True), ("age", "long", True)]   # metaData 가 다시 기록된다
    got = read(table)
    assert got.column("age").to_pylist() == [None, None, 30]                 # 옛 행은 null
    old = sorted(table.glob("*.parquet"), key=lambda p: p.stat().st_mtime)[0]
    assert pq.read_schema(old).names == ["id", "name"]                      # 옛 parquet 은 그대로. 읽을 때 채운다
    write_deltalake(table, pa.table({"id": [4], "name": ["d"], "age": [1]}), mode="append")   # 이제 age 는 정식 열


def test_type_widening_is_cast_but_incompatible_types_fail(table):
    write_deltalake(table, pa.table({"id": pa.array([3], pa.int32()), "name": ["c"]}), mode="append")   # int32 → long 캐스트
    assert read(table).column("id").to_pylist() == [1, 2, 3]
    with pytest.raises(Exception, match="Cannot cast string 'x' to value of Int64"):
        write_deltalake(table, pa.table({"id": ["x"], "name": ["c"]}), mode="append", schema_mode="merge")   # merge 도 타입은 못 바꾼다


def test_schema_overwrite_replaces_the_schema_only_with_mode_overwrite(table):
    with pytest.raises(DeltaError, match="Schema overwrite not supported for Append"):
        write_deltalake(table, pa.table({"id": [9], "nick": ["z"]}), mode="append", schema_mode="overwrite")
    write_deltalake(table, pa.table({"id": [9], "nick": ["z"]}), mode="overwrite", schema_mode="overwrite")
    assert read(table).schema.names == ["id", "nick"]
    assert DeltaTable(table, version=0).to_pyarrow_table(engine="datafusion").schema.names == ["id", "name"]   # 옛 버전은 옛 스키마


def test_alter_add_columns_is_a_metadata_only_commit(table):
    DeltaTable(table).alter.add_columns([Field("score", PrimitiveType("double"), nullable=True)])
    dt = DeltaTable(table)
    assert [f.name for f in dt.schema().fields] == ["id", "name", "score"]
    assert next(iter(dt.history()))["operation"] == "ADD COLUMN"             # history() 는 generator
    assert len(list(table.glob("*.parquet"))) == 1                           # 파일을 다시 쓰지 않았다
    assert read(table).column("score").to_pylist() == [None, None]


def test_check_constraint_rejects_bad_rows_before_commit(table):
    DeltaTable(table).alter.add_constraint({"id_positive": "id > 0"})
    dt = DeltaTable(table)
    assert dt.metadata().configuration == {"delta.constraints.id_positive": "id > 0"}   # 테이블 속성으로 저장
    assert dt.protocol().min_writer_version == 3                              # writer 요구 수준이 올라간다
    with pytest.raises(DeltaError, match="check constraint `id_positive`"):
        write_deltalake(table, pa.table({"id": [-1], "name": ["bad"]}), mode="append")
    assert DeltaTable(table).version() == 1 and read(table).num_rows == 2     # 실패한 쓰기는 흔적이 없다
    with pytest.raises(DeltaError):
        DeltaTable(table).alter.add_constraint({"id_big": "id > 1"})          # 기존 행(id=1)이 어기면 추가 자체가 거부
    DeltaTable(table).alter.drop_constraint("id_positive")
    assert DeltaTable(table).metadata().configuration == {}


def test_not_null_comes_from_the_arrow_schema(tmp_path):
    t = tmp_path / "n"
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("v", pa.string())])
    write_deltalake(t, pa.table({"id": [1], "v": ["a"]}, schema=schema))
    assert log_schema_fields(t, 0) == [("id", "long", False), ("v", "string", True)]
    with pytest.raises(DeltaError, match="failed validation check"):
        write_deltalake(t, pa.table({"id": pa.array([None], pa.int64()), "v": ["b"]}), mode="append")
    write_deltalake(t, pa.table({"id": [2], "v": ["b"]}), mode="append")      # nullable 타입이어도 실제 null 이 없으면 된다
    assert read(t).column("id").to_pylist() == [1, 2]
