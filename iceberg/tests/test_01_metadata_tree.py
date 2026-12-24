"""01. 테이블 포맷 해부 — metadata.json → snapshot → manifest list → manifest → parquet."""
import json
import re

from pyiceberg.manifest import ManifestContent
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from conftest import files, rows, table_dir

SCHEMA = Schema(NestedField(1, "id", LongType(), required=True), NestedField(2, "name", StringType()))


def counts(t):
    d = table_dir(t)
    avro = files(d, ".avro")
    return {
        "metadata.json": len(files(d, ".metadata.json")),
        "manifest_list": len([p for p in avro if p.name.startswith("snap-")]),
        "manifest": len([p for p in avro if not p.name.startswith("snap-")]),
        "parquet": len(files(d, ".parquet")),
    }


def test_files_created_per_append(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    assert counts(t) == {"metadata.json": 1, "manifest_list": 0, "manifest": 0, "parquet": 0}
    t.append(rows(3))
    assert counts(t) == {"metadata.json": 2, "manifest_list": 1, "manifest": 1, "parquet": 1}
    t.append(rows(3, start=3))
    assert counts(t) == {"metadata.json": 3, "manifest_list": 2, "manifest": 2, "parquet": 2}   # 옛 manifest 는 다시 쓰지 않는다


def test_file_naming(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(3))
    d = table_dir(t)
    [meta0, meta1] = files(d, ".metadata.json")
    assert re.fullmatch(r"00000-[0-9a-f-]{36}\.metadata\.json", meta0.name) and meta1.name.startswith("00001-")
    [parquet] = files(d, ".parquet")
    assert parquet.parent == d / "data" and re.fullmatch(r"00000-0-[0-9a-f-]{36}\.parquet", parquet.name)
    snap = t.current_snapshot()
    [mlist] = [p for p in files(d, ".avro") if p.name.startswith("snap-")]
    assert re.fullmatch(rf"snap-{snap.snapshot_id}-0-[0-9a-f-]{{36}}\.avro", mlist.name)
    assert snap.manifest_list == f"file://{mlist}"
    [manifest] = [p for p in files(d, ".avro") if not p.name.startswith("snap-")]
    assert re.fullmatch(r"[0-9a-f-]{36}-m0\.avro", manifest.name) and manifest.parent == d / "metadata"


def test_metadata_json_holds_snapshots_and_logs(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(3))
    t.append(rows(3, start=3))
    meta = json.loads(open(t.metadata_location.removeprefix("file://")).read())
    assert len(meta["snapshots"]) == 2
    s1, s2 = meta["snapshots"]
    assert s2["parent-snapshot-id"] == s1["snapshot-id"] and meta["current-snapshot-id"] == s2["snapshot-id"]
    assert (s1["sequence-number"], s2["sequence-number"]) == (1, 2) and meta["last-sequence-number"] == 2
    assert s2["summary"]["operation"] == "append"
    assert s2["manifest-list"].startswith("file://") and s2["manifest-list"].endswith(".avro")
    assert [e["snapshot-id"] for e in meta["snapshot-log"]] == [s1["snapshot-id"], s2["snapshot-id"]]
    assert [e["metadata-file"].split("/")[-1][:5] for e in meta["metadata-log"]] == ["00000", "00001"]   # 지금 파일은 00002
    assert meta["refs"] == {"main": {"snapshot-id": s2["snapshot-id"], "type": "branch"}}


def test_manifest_list_points_to_both_manifests(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(3))
    t.append(rows(3, start=3))
    snap = t.current_snapshot()
    manifests = snap.manifests(t.io)                          # manifest list (avro) 의 행들
    assert len(manifests) == 2
    new, old = manifests                                      # 새 manifest 가 앞, 옛 것이 뒤
    assert (new.added_files_count, new.existing_files_count) == (1, 0)
    assert (old.added_files_count, old.existing_files_count) == (1, 0)   # 옛 manifest 파일을 그대로 가리킨다 (내용도 그대로)
    assert new.added_snapshot_id == snap.snapshot_id and old.added_snapshot_id == snap.parent_snapshot_id
    assert {m.content for m in manifests} == {ManifestContent.DATA}
    assert (new.sequence_number, old.sequence_number) == (2, 1)
    prev = t.snapshot_by_id(snap.parent_snapshot_id)
    assert [m.manifest_path for m in prev.manifests(t.io)] == [old.manifest_path]


def test_manifest_entries_describe_data_files(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(3))
    [manifest] = t.current_snapshot().manifests(t.io)
    [entry] = manifest.fetch_manifest_entry(t.io)
    df = entry.data_file
    assert entry.status.name == "ADDED" and entry.sequence_number == 1
    assert df.file_path.endswith(".parquet") and df.file_format.name == "PARQUET"
    assert df.record_count == 3 and df.file_size_in_bytes > 0
    assert df.value_counts == {1: 3, 2: 3} and df.null_value_counts == {1: 0, 2: 0}   # 열 ID 로 키를 단 통계
    assert int.from_bytes(df.lower_bounds[1], "little") == 0 and int.from_bytes(df.upper_bounds[1], "little") == 2
    assert df.lower_bounds[2] == b"n0" and df.upper_bounds[2] == b"n2"
    assert df.partition == {} or len(df.partition) == 0          # 파티션 없음


def test_inspect_tables_match_raw_files(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(3))
    t.append(rows(3, start=3))
    snaps = t.inspect.snapshots().to_pylist()
    assert [s["operation"] for s in snaps] == ["append", "append"]
    summaries = [dict(s["summary"]) for s in snaps]                 # map 열은 (key, value) 튜플 리스트로 온다
    assert [int(s["added-records"]) for s in summaries] == [3, 3]
    assert [int(s["total-records"]) for s in summaries] == [3, 6]
    mans = t.inspect.manifests().to_pylist()
    assert len(mans) == 2 and sum(m["added_data_files_count"] for m in mans) == 2
    fl = t.inspect.files().to_pylist()
    assert sorted(f["record_count"] for f in fl) == [3, 3]
    assert len(t.inspect.metadata_log_entries()) == 3 and len(t.inspect.history()) == 2
