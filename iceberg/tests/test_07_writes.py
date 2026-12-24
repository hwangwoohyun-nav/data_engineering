"""07. 쓰기 — pyiceberg 는 copy-on-write: 행 하나를 바꿔도 그 행이 든 파일을 통째로 다시 쓴다."""
import warnings

import pyarrow as pa
import pyarrow.compute
import pytest
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import LongType, NestedField, StringType

from conftest import files, rows, sorted_rows, table_dir
from test_04_partitioning import SCHEMA as EV_SCHEMA, events

SCHEMA = Schema(NestedField(1, "id", LongType(), required=True), NestedField(2, "name", StringType()))


def ops(t):
    return [s.summary.operation.value for s in t.snapshots()]


def summary(t):
    return {k: int(v) for k, v in t.current_snapshot().summary.additional_properties.items() if k.endswith(("records", "files", "size"))}


def test_delete_one_row_rewrites_whole_file(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(1000))
    [f0] = files(table_dir(t), ".parquet")
    size0 = f0.stat().st_size
    t.delete("id = 500")
    s = summary(t)
    assert (s["deleted-data-files"], s["added-data-files"], s["deleted-records"], s["added-records"]) == (1, 1, 1000, 999)
    assert 0.9 * size0 < s["added-files-size"] <= size0 * 1.05            # 한 행 지우려고 파일 하나를 거의 그대로 다시 썼다
    assert len(files(table_dir(t), ".parquet")) == 2                       # 옛 파일은 디스크에 남는다 (09장 expire 전까지)
    assert t.scan().count() == 999 and t.scan("id = 500").count() == 0


def test_delete_touching_two_files_rewrites_both(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(100))
    t.append(rows(100, start=100))
    t.append(rows(100, start=200))
    t.delete("id >= 90 and id < 110")                                      # 파일 1 의 끝 + 파일 2 의 앞
    s = summary(t)
    assert (s["deleted-data-files"], s["added-data-files"], s["deleted-records"], s["added-records"]) == (2, 2, 200, 180)
    assert t.scan().count() == 280
    t.delete("id >= 200")                                                  # 파일 3 전체 → 다시 쓰지 않는다
    assert ops(t)[-1] == "delete" and "added-data-files" not in summary(t)   # 추가한 파일이 없으면 키 자체가 없다


def test_delete_nothing_makes_no_snapshot(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(10))
    n = len(t.snapshots())
    with pytest.warns(UserWarning, match="did not match any records"):
        t.delete("id > 100")
    assert len(t.snapshots()) == n
    t.delete()                                                             # 필터 없음 = 전부 삭제 (AlwaysTrue)
    assert t.scan().count() == 0 and ops(t)[-1] == "delete"


def test_overwrite_with_filter_replaces_only_matching_rows(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(100))
    t.append(rows(100, start=100))
    new = pa.table({"id": [5, 6], "name": ["five", "six"]}, schema=rows(0).schema)
    t.overwrite(new, overwrite_filter="id >= 5 and id < 10")               # 5..9 를 지우고 new 를 넣는다
    assert ops(t)[-2:] == ["overwrite", "append"]
    got = sorted_rows(t.scan("id < 12").to_arrow())
    assert [r["id"] for r in got] == [0, 1, 2, 3, 4, 5, 6, 10, 11]
    assert [r["name"] for r in got if r["id"] in (5, 6)] == ["five", "six"]
    assert t.scan().count() == 197
    t.overwrite(rows(1, start=50), overwrite_filter="id < 10")             # 필터 밖의 행(id=50)을 넣어도 검사하지 않는다
    assert t.scan().count() == 197 - 7 + 1 and t.scan("id = 50").count() == 2   # 0..6 삭제(7행: 0,1,2,3,4,5,6) + id 50 중복


def test_dynamic_partition_overwrite_touches_only_present_partitions(catalog):
    from pyiceberg.transforms import IdentityTransform
    t = catalog.create_table("db.ev", schema=EV_SCHEMA, partition_spec=PartitionSpec(PartitionField(3, 1000, IdentityTransform(), "city")))
    t.append(events(n_per_day=2, days=(1, 2, 3)))                           # seoul 3행, busan 3행
    before = {p.parent.name: p for p in files(table_dir(t), ".parquet")}
    one_busan = events(n_per_day=2, days=(9,)).filter(pa.compute.field("city") == "busan")
    t.dynamic_partition_overwrite(one_busan)                               # busan 파티션만 갈아끼움
    by_dir = {}
    for p in files(table_dir(t), ".parquet"):
        by_dir.setdefault(p.parent.name, []).append(p)
    assert by_dir["city=seoul"] == [before["city=seoul"]]                   # seoul 은 손대지 않았다
    assert len(by_dir["city=busan"]) == 2                                  # 옛 파일 + 새 파일 (옛 것은 스냅샷에서만 빠짐)
    assert t.scan("city = 'seoul'").count() == 3 and t.scan("city = 'busan'").count() == 1
    assert ops(t)[-2:] == ["delete", "append"]
    with pytest.raises(ValueError, match="unpartitioned"):
        catalog.create_table("db.plain", schema=SCHEMA).dynamic_partition_overwrite(rows(1))
    day = catalog.create_table("db.day", schema=EV_SCHEMA, partition_spec=PartitionSpec(PartitionField(2, 1000, DayTransform(), "ts_day")))
    with pytest.raises(ValueError, match="non-identity-transform"):          # day/bucket 파티션에는 아직 안 된다
        day.dynamic_partition_overwrite(events())


def test_upsert_counts_and_rewrites(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(100))
    df = pa.table({"id": [1, 2, 200], "name": ["one", "n2", "two hundred"]}, schema=rows(0).schema)   # 1 변경, 2 동일, 200 신규
    r = t.upsert(df, join_cols=["id"])
    assert (r.rows_updated, r.rows_inserted) == (1, 1)                     # 값이 같은 행은 update 로 세지 않는다
    assert sorted_rows(t.scan("id in (1, 2, 200)").to_arrow()) == [{"id": 1, "name": "one"}, {"id": 2, "name": "n2"}, {"id": 200, "name": "two hundred"}]
    assert t.scan().count() == 101
    assert ops(t)[-3:] == ["overwrite", "append", "append"]                # 바뀐 행 제거(파일 재작성) + 바뀐 행 append + 신규 행 append
    assert summary(t)["total-data-files"] == 3                             # 작은 파일이 둘 생겼다
    with pytest.raises(ValueError, match="Duplicate rows"):
        t.upsert(pa.table({"id": [7, 7], "name": ["a", "b"]}, schema=rows(0).schema), join_cols=["id"])
    with pytest.raises(ValueError, match="identifier"):                     # join_cols 없으면 identifier field 가 있어야 한다
        t.upsert(df)
    with t.update_schema() as u:
        u.set_identifier_fields("id")
    r2 = t.upsert(pa.table({"id": [300], "name": ["x"]}, schema=rows(0).schema))
    assert (r2.rows_updated, r2.rows_inserted) == (0, 1)


def test_append_empty_table_still_makes_snapshot(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(0))
    assert len(t.snapshots()) == 1 and t.current_snapshot().summary.additional_properties["total-data-files"] == "0"
    assert files(table_dir(t), ".parquet") == []                           # 빈 parquet 은 안 쓴다
