"""05. 파티션 진화 — 스펙을 바꿔도 옛 파일은 옛 스펙 그대로, 새 파일만 새 스펙으로."""
import pytest
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.transforms import DayTransform, MonthTransform

from conftest import files, table_dir
from test_04_partitioning import SCHEMA, events, planned


@pytest.fixture
def t(catalog):
    t = catalog.create_table("db.ev", schema=SCHEMA)                    # 처음엔 파티션 없음
    t.append(events(days=(1, 2)))                                       # 옛 스펙(0) 으로 파일 하나
    return t


def test_add_partition_field_keeps_old_files(t):
    [old] = files(table_dir(t), ".parquet")
    with t.update_spec() as u:
        u.add_field("ts", DayTransform(), "ts_day")
    assert files(table_dir(t), ".parquet") == [old]                       # 다시 쓰지 않는다
    assert len(t.snapshots()) == 1                                        # 스냅샷도 없다
    assert sorted(t.specs()) == [0, 1] and t.spec().spec_id == 1 and t.spec().fields[0].name == "ts_day"
    t.append(events(days=(3, 4)))
    new = [p for p in files(table_dir(t), ".parquet") if p != old]
    assert [p.parent.name for p in new] == ["ts_day=2026-01-03", "ts_day=2026-01-04"] and old.parent.name == "data"
    specs = {f["file_path"].split("/data/")[1]: f["spec_id"] for f in t.inspect.files().to_pylist()}
    assert sorted(specs.values()) == [0, 1, 1]                             # 파일마다 자기 스펙 id 를 기억한다 (manifest 단위)


def test_scan_across_specs(t):
    with t.update_spec() as u:
        u.add_field("ts", DayTransform(), "ts_day")
    t.append(events(days=(3, 4)))
    assert t.scan().count() == 8
    assert len(planned(t, "city = 'seoul'")) == 3                          # 파티션과 무관: 전부
    assert len(planned(t, "ts >= '2026-01-02T00:00:00'")) == 3            # 옛 파일(1~2일 포함) + 새 파일 둘
    assert len(planned(t, "ts >= '2026-01-04T00:00:00'")) == 1            # 옛 파일도 빠진다: 파티션이 아니라 열 통계(upper bound) 로 걸렀다 (06장)
    assert t.scan("ts >= '2026-01-03T00:00:00'").count() == 4             # 결과는 어느 경우든 정확하다
    parts = t.inspect.partitions().to_pylist()
    assert sorted((p["spec_id"], p["record_count"]) for p in parts) == [(0, 4), (1, 2), (1, 2)]
    assert [p for p in parts if p["spec_id"] == 0][0]["partition"] == {"ts_day": None}   # 옛 파일은 새 필드가 null


def test_remove_and_rename_field(t):
    with t.update_spec() as u:
        u.add_field("ts", DayTransform(), "ts_day")
    with t.update_spec() as u:
        u.rename_field("ts_day", "day")
    assert t.spec().spec_id == 2 and t.spec().fields[0].name == "day" and t.spec().fields[0].field_id == 1000
    t.append(events(days=(5,)))
    assert files(table_dir(t), ".parquet")[-1].parent.name == "day=2026-01-05"
    with t.update_spec() as u:
        u.remove_field("day")
    assert t.spec().spec_id == 0 and t.spec().fields == ()                 # 결과가 기존 스펙과 같으면 그 id 를 재사용한다
    assert sorted(t.specs()) == [0, 1, 2]
    before = set(files(table_dir(t), ".parquet"))
    t.append(events(days=(6,)))
    [new] = set(files(table_dir(t), ".parquet")) - before
    assert new.parent.name == "data"                                      # 다시 파티션 없는 경로
    assert t.scan().count() == 8


def test_redundant_time_transform_commits_but_cannot_write(t):
    with t.update_spec() as u:
        u.add_field("ts", DayTransform(), "ts_day")
    with t.update_spec() as u:                                            # 같은 열의 day + month: 스펙 커밋은 된다
        u.add_field("ts", MonthTransform(), "ts_month")
    assert [f.name for f in t.spec().fields] == ["ts_day", "ts_month"]
    with pytest.raises(ValueError, match="Cannot have redundant partitions"):   # 쓰려고 하면 그제야 막힌다
        t.append(events(days=(7,)))
    with t.update_spec() as u:                                            # 같은 블록 안에서 제거+추가
        u.remove_field("ts_day")
        u.remove_field("ts_month")
        u.add_field("ts", MonthTransform(), "ts_month")
    assert [(f.name, f.field_id) for f in t.spec().fields] == [("ts_month", 1001)]   # 옛 스펙에 같은 (열, transform) 이 있으면 그 field_id 를 다시 쓴다
    t.append(events(days=(7,)))
    assert files(table_dir(t), ".parquet")[-1].parent.name == "ts_month=2026-01"


def test_create_with_spec_then_evolve_is_same_as_spec_in_metadata(catalog):
    t = catalog.create_table("db.p", schema=SCHEMA, partition_spec=PartitionSpec(PartitionField(2, 1000, DayTransform(), "ts_day")))
    with t.update_spec() as u:
        u.add_identity("city")
    assert [(f.name, f.field_id) for f in t.spec().fields] == [("ts_day", 1000), ("city", 1001)]
    assert t.last_partition_id() == 1001
