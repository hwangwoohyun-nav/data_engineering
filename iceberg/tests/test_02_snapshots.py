"""02. 스냅샷, 타임 트래블, 메타데이터 테이블."""
import time

import pytest
from pyiceberg.manifest import ManifestEntryStatus
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from conftest import rows, sorted_rows

SCHEMA = Schema(NestedField(1, "id", LongType(), required=True), NestedField(2, "name", StringType()))


@pytest.fixture
def t(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(3))                 # s1: id 0..2
    t.append(rows(3, start=3))        # s2: id 3..5
    return t


def ids(t, **scan_kw):
    return [r["id"] for r in sorted_rows(t.scan(**scan_kw).to_arrow())]


def test_time_travel_by_snapshot_id_and_timestamp(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    before = int(time.time() * 1000)
    time.sleep(0.01)
    t.append(rows(3))
    s1 = t.current_snapshot()
    time.sleep(0.01)
    between = int(time.time() * 1000)
    time.sleep(0.01)
    t.append(rows(3, start=3))
    s2 = t.current_snapshot()
    assert ids(t) == [0, 1, 2, 3, 4, 5] and ids(t, snapshot_id=s1.snapshot_id) == [0, 1, 2]
    assert t.snapshot_as_of_timestamp(between).snapshot_id == s1.snapshot_id
    assert t.snapshot_as_of_timestamp(before) is None                     # 첫 커밋 전에는 스냅샷이 없었다
    assert t.snapshot_as_of_timestamp(int(time.time() * 1000)).snapshot_id == s2.snapshot_id
    assert s1.timestamp_ms < between < s2.timestamp_ms
    assert [h.snapshot_id for h in t.history()] == [s1.snapshot_id, s2.snapshot_id]


def test_snapshot_summary_per_operation(t):
    t.delete("id < 3")                                                    # 파일 하나(id 0..2) 통째로 삭제
    t.overwrite(rows(2, start=10))                                        # 전체를 갈아끼움
    ops = [(s.summary.operation.value, dict(s.summary.additional_properties)) for s in t.snapshots()]
    assert [o for o, _ in ops] == ["append", "append", "delete", "delete", "append"]   # overwrite = delete + append 두 스냅샷
    a1, a2, d, d2, a3 = [p for _, p in ops]
    assert (a1["added-records"], a1["total-records"], a1["added-data-files"]) == ("3", "3", "1")
    assert (a2["added-records"], a2["total-records"], a2["total-data-files"]) == ("3", "6", "2")
    assert (d["deleted-records"], d["deleted-data-files"], d["total-records"], d["total-data-files"]) == ("3", "1", "3", "1")
    assert (d2["deleted-records"], d2["total-records"], d2["total-data-files"]) == ("3", "0", "0")
    assert (a3["added-records"], a3["total-records"], a3["total-data-files"]) == ("2", "2", "1")
    assert ids(t) == [10, 11]


def test_row_level_delete_is_an_overwrite_snapshot(t):
    t.delete("id = 4")                                                    # 파일(3,4,5) 의 일부만 → 파일을 다시 쓴다
    s = t.current_snapshot()
    p = dict(s.summary.additional_properties)
    assert s.summary.operation.value == "overwrite"                      # 파일 통째 삭제는 "delete", 부분 삭제는 "overwrite"
    assert (p["deleted-data-files"], p["added-data-files"], p["deleted-records"], p["added-records"]) == ("1", "1", "3", "2")
    assert ids(t) == [0, 1, 2, 3, 5]


def test_overwrite_on_empty_table_is_just_append(catalog):
    t = catalog.create_table("db.e", schema=SCHEMA)
    with pytest.warns(UserWarning, match="did not match any records"):
        t.overwrite(rows(2))
    assert [s.summary.operation.value for s in t.snapshots()] == ["append"]


def test_old_snapshot_still_readable_after_delete(t):
    s2 = t.current_snapshot()
    t.delete("id < 3")
    assert ids(t) == [3, 4, 5]
    assert ids(t, snapshot_id=s2.snapshot_id) == [0, 1, 2, 3, 4, 5]     # 파일은 지워지지 않았다 (expire 전까지)
    assert t.snapshot_by_id(s2.snapshot_id) is not None
    assert len(t.inspect.files()) == 1 and len(t.inspect.all_data_files()) == 2    # 현재 스냅샷 vs 모든 스냅샷


def test_delete_rewrites_manifest_with_deleted_entry(t):
    s2_manifests = {m.manifest_path for m in t.current_snapshot().manifests(t.io)}
    t.delete("id < 3")
    s3 = t.current_snapshot()
    mans = s3.manifests(t.io)
    assert len(mans) == 2
    kept = [m for m in mans if m.manifest_path in s2_manifests]
    new = [m for m in mans if m.manifest_path not in s2_manifests]
    assert len(kept) == 1 and len(new) == 1                              # 지운 파일이 없던 manifest 는 그대로, 있던 manifest 만 다시 썼다
    [entry] = new[0].fetch_manifest_entry(t.io, discard_deleted=False)
    assert entry.status == ManifestEntryStatus.DELETED and entry.data_file.record_count == 3
    assert (new[0].deleted_files_count, new[0].existing_files_count, new[0].added_files_count) == (1, 0, 0)
    statuses = sorted(e["status"] for e in t.inspect.entries().to_pylist())
    assert statuses == [ManifestEntryStatus.ADDED.value, ManifestEntryStatus.DELETED.value]


def test_refs_and_named_snapshot(t):
    assert list(t.refs()) == ["main"]
    assert t.refs()["main"].snapshot_id == t.current_snapshot().snapshot_id
    assert t.snapshot_by_name("main").snapshot_id == t.current_snapshot().snapshot_id
    assert ids(t.scan().use_ref("main") and t) == [0, 1, 2, 3, 4, 5]
    assert sorted_rows(t.scan().use_ref("main").to_arrow()) == sorted_rows(t.scan().to_arrow())
    assert t.inspect.refs().to_pylist()[0]["name"] == "main"


def test_scan_count_limit_and_partitions_table(t):
    assert t.scan().count() == 6 and t.scan("id >= 4").count() == 2
    assert len(t.scan(limit=4).to_arrow()) == 4
    [p] = t.inspect.partitions().to_pylist()                             # 파티션 없는 테이블은 행 하나
    assert (p["record_count"], p["file_count"]) == (6, 2)
