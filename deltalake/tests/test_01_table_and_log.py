"""notes/01-table-and-log.md 의 증거. 임시 디렉터리에 Delta 테이블을 만들고 _delta_log 를 직접 읽는다."""
import json
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import DeltaError, SchemaMismatchError

V0 = pa.table({"id": [1, 2, 3], "city": ["seoul", "busan", "seoul"]})


def actions(path: Path, version: int) -> list[dict]:
    """버전 하나의 로그 파일(JSON Lines)을 [{action: body}, ...] 로 읽는다."""
    lines = (path / "_delta_log" / f"{version:020d}.json").read_text().splitlines()
    return [json.loads(line) for line in lines]


def plain_strings(tbl: pa.Table) -> pa.Table:
    """datafusion 엔진은 문자열을 string_view 로 돌려주는데 pyarrow 27 의 sort_by/take 가 그 타입을 못 다룬다."""
    return tbl.cast(pa.schema([(f.name, pa.string() if pa.types.is_string_view(f.type) else f.type) for f in tbl.schema]))


def rows(dt: DeltaTable) -> dict:
    return plain_strings(dt.to_pyarrow_table(engine="datafusion")).sort_by("id").to_pydict()


@pytest.fixture
def table(tmp_path) -> Path:
    path = tmp_path / "t"
    write_deltalake(path, V0)
    return path


def test_a_delta_table_is_parquet_files_plus_a_json_log(table):
    files = sorted(p.relative_to(table).as_posix() for p in table.rglob("*") if p.is_file())
    assert files[0] == "_delta_log/00000000000000000000.json"            # 20자리 0 채움 버전 번호
    assert len(files) == 2 and files[1].endswith(".snappy.parquet")       # 데이터는 그냥 parquet
    assert DeltaTable.is_deltatable(str(table)) and not DeltaTable.is_deltatable(str(table.parent))   # 기준은 _delta_log 존재


def test_version_0_records_protocol_metadata_and_added_files(table):
    acts = {next(iter(a)): a[next(iter(a))] for a in actions(table, 0)}
    assert list(acts) == ["commitInfo", "protocol", "metaData", "add"]
    assert acts["protocol"] == {"minReaderVersion": 1, "minWriterVersion": 2}
    schema = json.loads(acts["metaData"]["schemaString"])
    assert [(f["name"], f["type"]) for f in schema["fields"]] == [("id", "long"), ("city", "string")]
    add = acts["add"]
    assert add["dataChange"] is True and add["partitionValues"] == {} and (table / add["path"]).exists()
    stats = json.loads(add["stats"])                                      # 파일별 통계 → 읽을 때 파일 건너뛰기(data skipping)
    assert (stats["numRecords"], stats["minValues"]["id"], stats["maxValues"]["id"], stats["nullCount"]) == (3, 1, 3, {"id": 0, "city": 0})
    assert acts["commitInfo"]["operation"] == "WRITE" and acts["commitInfo"]["operationParameters"]["mode"] == "ErrorIfExists"


def test_append_adds_a_file_and_overwrite_removes_old_ones_logically(table):
    write_deltalake(table, pa.table({"id": [4], "city": ["jeju"]}), mode="append")
    assert [next(iter(a)) for a in actions(table, 1)] == ["commitInfo", "add"]
    write_deltalake(table, pa.table({"id": [9], "city": ["x"]}), mode="overwrite")
    assert [next(iter(a)) for a in actions(table, 2)] == ["commitInfo", "remove", "remove", "add"]   # 이전 파일 2개 remove
    assert len(list(table.glob("*.parquet"))) == 3                       # 디스크의 parquet 은 아무것도 안 지워졌다
    dt = DeltaTable(table)
    assert dt.version() == 2 and len(dt.file_uris()) == 1 and rows(dt) == {"id": [9], "city": ["x"]}   # 읽기는 로그가 가리키는 1개만


def test_time_travel_reads_any_past_version(table):
    write_deltalake(table, pa.table({"id": [4], "city": ["jeju"]}), mode="append")
    write_deltalake(table, pa.table({"id": [9], "city": ["x"]}), mode="overwrite")
    assert rows(DeltaTable(table, version=0)) == V0.to_pydict()
    assert rows(DeltaTable(table, version=1))["id"] == [1, 2, 3, 4]
    dt = DeltaTable(table)
    dt.load_as_version(0)                                                 # 같은 객체를 과거로 되돌리기
    assert dt.version() == 0 and rows(dt)["id"] == [1, 2, 3]
    assert [(h["version"], h["operation"], h["operationParameters"]["mode"]) for h in DeltaTable(table).history()] == [
        (2, "WRITE", "Overwrite"), (1, "WRITE", "Append"), (0, "WRITE", "ErrorIfExists")]   # 최신이 먼저


def test_schema_is_enforced_on_write(table):
    with pytest.raises(SchemaMismatchError, match="number of fields does not match"):
        write_deltalake(table, pa.table({"id": [5]}), mode="append")      # 열이 모자라면 거부
    with pytest.raises(DeltaError, match="already exists"):
        write_deltalake(table, V0)                                        # 기본 mode="error": 있으면 거부
    assert DeltaTable(table).version() == 0                               # 실패한 쓰기는 로그에 흔적이 없다


def test_schema_object_converts_to_pyarrow(table):
    schema = pa.schema(DeltaTable(table).schema().to_arrow())             # delta-rs 1.x 는 arro3 스키마를 돌려준다
    assert schema == pa.schema([("id", pa.int64()), ("city", pa.string())])


def test_datafusion_engine_returns_string_view_which_pyarrow_sort_cannot_take(table):
    tbl = DeltaTable(table).to_pyarrow_table(engine="datafusion")
    assert pa.types.is_string_view(tbl.schema.field("city").type)         # 로그의 스키마는 string 이지만 읽은 결과는 string_view
    with pytest.raises(pa.ArrowNotImplementedError, match="array_take"):
        tbl.sort_by("id")
    assert plain_strings(tbl).sort_by("id").column("city").to_pylist() == ["seoul", "busan", "seoul"]
