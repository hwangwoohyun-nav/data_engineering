"""13. Delta Lake 와 비교 — 같은 데이터를 두 포맷으로 쓰고 메타데이터 구조·비용·기능을 나란히 본다 (delta-rs 1.7, 로컬 디스크)."""
import json
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.transforms import DayTransform, IdentityTransform

from conftest import files, rows, table_dir
from test_02_snapshots import SCHEMA
from test_04_partitioning import SCHEMA as EV_SCHEMA, events


@pytest.fixture
def delta_path(tmp_path: Path) -> Path:
    return tmp_path / "delta"


def delta_log(path: Path):
    log = path / "_delta_log"
    return {"json": len(list(log.glob("*.json"))), "checkpoint": len(list(log.glob("*.checkpoint.parquet"))), "parquet": len(list(path.glob("*.parquet")))}


def test_metadata_growth_after_many_commits(catalog, delta_path):
    t = catalog.create_table("db.t", schema=SCHEMA)
    for i in range(50):
        t.append(rows(1, start=i))
        write_deltalake(delta_path, rows(1, start=i), mode="append")
    d = table_dir(t)
    metas = files(d, ".metadata.json")
    avro = files(d, ".avro")
    assert len(metas) == 51 and len([a for a in avro if a.name.startswith("snap-")]) == 50 and len([a for a in avro if not a.name.startswith("snap-")]) == 50
    assert delta_log(delta_path) == {"json": 50, "checkpoint": 0, "parquet": 50}   # delta-rs 체크포인트 기본 간격 100
    # 현재 상태를 알기 위해 읽는 파일: Iceberg = metadata.json 1 + manifest list 1 (+ manifest 50) / Delta = json 50 전부 (체크포인트 전)
    assert metas[-1].stat().st_size > 20 * metas[1].stat().st_size          # Iceberg metadata.json 은 스냅샷마다 자란다 (expire 전까지)
    last_json = sorted((delta_path / "_delta_log").glob("*.json"))[-1]
    assert last_json.stat().st_size < 2 * sorted((delta_path / "_delta_log").glob("*.json"))[0].stat().st_size   # Delta 커밋 파일은 늘 작다 (증분)
    assert len(json.loads(metas[-1].read_text())["snapshots"]) == 50
    assert DeltaTable(delta_path).version() == 49 and t.scan().count() == 50


def test_column_identity_name_vs_id(catalog, delta_path):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(2))
    write_deltalake(delta_path, rows(2))
    with t.update_schema() as u:                                           # Iceberg: 열 ID 라 rename 이 metadata 변경뿐 (03장)
        u.rename_column("name", "nick")
    assert t.scan().to_arrow().column_names == ["id", "nick"]
    dt = DeltaTable(delta_path)
    assert not hasattr(dt.alter, "rename_column")                          # delta-rs 1.7: rename 없음 (column mapping protocol feature 필요)
    assert dt.schema().to_arrow().names == ["id", "name"]
    assert dt.protocol().min_reader_version == 1                           # 이름 기반 기본 protocol
    meta_lines = [json.loads(l) for l in (delta_path / "_delta_log" / "00000000000000000000.json").read_text().splitlines()]
    schema_str = next(m["metaData"]["schemaString"] for m in meta_lines if "metaData" in m)
    assert "field_id" not in schema_str and "delta.columnMapping.id" not in schema_str   # Delta 로그의 스키마에는 열 ID 가 없다 (column mapping 전)


def test_hidden_partition_vs_physical_partition_column(catalog, delta_path):
    t = catalog.create_table("db.ev", schema=EV_SCHEMA, partition_spec=PartitionSpec(PartitionField(2, 1000, DayTransform(), "ts_day")))
    t.append(events(n_per_day=2, days=(1, 2, 3)))
    assert sorted({p.parent.name for p in files(table_dir(t), ".parquet")}) == ["ts_day=2026-01-01", "ts_day=2026-01-02", "ts_day=2026-01-03"]
    ev = events(n_per_day=2, days=(1, 2, 3))
    write_deltalake(delta_path, ev, partition_by=["ts"])                    # Delta 는 열 값 그대로만 파티션 가능 → timestamp 6개 = 파티션 6개
    assert len({p.parent.name for p in delta_path.rglob("*.parquet")}) == 6
    day_col = pa.compute.strftime(ev.column("ts"), "%Y-%m-%d")
    write_deltalake(delta_path.parent / "delta_day", ev.append_column("day", day_col), partition_by=["day"])   # day(ts) 를 쓰려면 열을 물리적으로 추가
    dt = DeltaTable(delta_path.parent / "delta_day")
    assert "day" in dt.schema().to_arrow().names                            # 사용자가 day 열을 알고 필터해야 pruning 된다
    import pyarrow.parquet as pq
    delta_parquet = next((delta_path.parent / "delta_day").rglob("*.parquet"))
    assert "day" not in pq.read_schema(delta_parquet).names                 # parquet 안에 파티션 열이 없는 건 둘 다 같다
    assert "ts_day" not in pq.read_schema(files(table_dir(t), ".parquet")[0]).names


def test_delete_one_row_is_copy_on_write_in_both(catalog, delta_path):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(1000))
    write_deltalake(delta_path, rows(1000))
    t.delete("id = 500")
    dt = DeltaTable(delta_path)
    dt.delete("id = 500")
    s = {k: int(v) for k, v in t.current_snapshot().summary.additional_properties.items() if k in ("deleted-data-files", "added-data-files", "added-records")}
    assert s == {"deleted-data-files": 1, "added-data-files": 1, "added-records": 999}
    last = [json.loads(l) for l in sorted((delta_path / "_delta_log").glob("*.json"))[-1].read_text().splitlines()]
    assert sum("remove" in a for a in last) == 1 and sum("add" in a for a in last) == 1   # Delta 도 remove 1 + add 1
    assert len(files(table_dir(t), ".parquet")) == 2 and delta_log(delta_path)["parquet"] == 2   # 둘 다 옛 파일은 디스크에 남는다
    assert DeltaTable(delta_path).to_pyarrow_table().num_rows == 999 == t.scan().count()


def test_time_travel_identity_and_file_cleanup(catalog, delta_path):
    t = catalog.create_table("db.t", schema=SCHEMA)
    for i in range(3):
        t.append(rows(1, start=i))
        write_deltalake(delta_path, rows(1, start=i), mode="append")
    dt = DeltaTable(delta_path)
    assert [h["version"] for h in list(dt.history())] == [2, 1, 0]          # Delta: 0 부터 연속 정수
    ids = [s.snapshot_id for s in t.snapshots()]
    assert all(i > 2**40 for i in ids)                                     # Iceberg: 임의의 64비트 id (순서 정보는 sequence_number)
    assert [s.sequence_number for s in t.snapshots()] == [1, 2, 3]
    assert DeltaTable(delta_path, version=0).to_pyarrow_table().num_rows == 1 and t.scan(snapshot_id=ids[0]).count() == 1
    t.delete("id = 0")
    dt.delete("id = 0")
    n_ice, n_delta = len(files(table_dir(t), ".parquet")), delta_log(delta_path)["parquet"]
    t.maintenance.expire_snapshots().older_than(datetime.now()).commit()
    assert len(files(table_dir(t), ".parquet")) == n_ice                    # Iceberg(pyiceberg) expire: 파일 그대로 (09장)
    dt.vacuum(retention_hours=0, enforce_retention_duration=False, dry_run=False)
    assert delta_log(delta_path)["parquet"] == n_delta - 1                   # Delta vacuum: 참조 안 되는 파일 삭제
    assert len(t.snapshots()) == 1 and len(list(dt.history())) == 6         # Delta 는 로그(버전) 가 그대로 + VACUUM START/END 커밋 2개, 파일만 없어졌다


def test_where_statistics_live(catalog, delta_path):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(100))
    write_deltalake(delta_path, rows(100))
    [m] = t.inspect.files().to_pylist()
    assert (m["readable_metrics"]["id"]["lower_bound"], m["readable_metrics"]["id"]["upper_bound"]) == (0, 99)   # manifest(avro), 열 ID 키
    adds = pa.table(DeltaTable(delta_path).get_add_actions(flatten=True)).to_pylist()   # arro3 → pyarrow
    assert (adds[0]["min.id"], adds[0]["max.id"], adds[0]["null_count.id"]) == (0, 99, 0)   # _delta_log json 의 add.stats (JSON 문자열), 열 이름 키
    raw = json.loads([l for l in (delta_path / "_delta_log" / "00000000000000000000.json").read_text().splitlines() if '"add"' in l][0])
    assert json.loads(raw["add"]["stats"])["minValues"] == {"id": 0, "name": "n0"}
