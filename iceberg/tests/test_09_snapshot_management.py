"""09. 스냅샷 관리 — expire 는 metadata 에서 스냅샷을 빼는 것, 파일 삭제는 별개."""
from datetime import datetime

import pytest

from conftest import files, rows, sorted_rows, table_dir
from test_02_snapshots import SCHEMA


def ids(t, **kw):
    return [r["id"] for r in sorted_rows(t.scan(**kw).to_arrow())]


def ids_ref(t, ref: str):
    return [r["id"] for r in sorted_rows(t.scan().use_ref(ref).to_arrow())]


@pytest.fixture
def t(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(2))                 # s1: 0,1
    t.append(rows(2, start=2))        # s2: 0..3
    t.delete("id < 2")                # s3: 2,3   (파일 하나 제거)
    t.append(rows(2, start=4))        # s4: 2..5
    return t


def snap_ids(t):
    return [s.snapshot_id for s in t.snapshots()]


def disk(t):
    d = table_dir(t)
    return {"parquet": len(files(d, ".parquet")), "avro": len(files(d, ".avro")), "metadata.json": len(files(d, ".metadata.json"))}


def test_expire_removes_snapshots_from_metadata_only(t):
    s1, s2, s3, s4 = snap_ids(t)
    before = disk(t)
    t.maintenance.expire_snapshots().by_id(s1).commit()
    assert snap_ids(t) == [s2, s3, s4]
    assert disk(t) == {**before, "metadata.json": before["metadata.json"] + 1}   # parquet/avro 는 하나도 안 지웠다
    with pytest.raises(ValueError, match="Snapshot not found"):
        t.scan(snapshot_id=s1).to_arrow()
    t.maintenance.expire_snapshots().older_than(datetime.now()).commit()
    assert snap_ids(t) == [s4]                                            # 현재 스냅샷은 남긴다
    assert ids(t) == [2, 3, 4, 5]
    assert disk(t)["parquet"] == 3                                        # 이제 아무도 안 가리키는 첫 parquet 도 그대로 (고아)
    assert t.inspect.all_data_files().num_rows == 2 and len(t.inspect.metadata_log_entries()) == before["metadata.json"] + 2


def test_expire_refuses_current_and_keeps_tagged(t):
    s1, s2, s3, s4 = snap_ids(t)
    with pytest.raises(ValueError):                                      # 현재(main) 스냅샷은 못 지운다
        t.maintenance.expire_snapshots().by_id(s4).commit()
    with t.manage_snapshots() as m:
        m.create_tag(s2, "v2")
    t.maintenance.expire_snapshots().older_than(datetime.now()).commit()
    assert snap_ids(t) == [s2, s4]                                        # 태그가 가리키는 s2 는 살아남는다
    assert ids_ref(t, "v2") == [0, 1, 2, 3]
    with pytest.raises(ValueError):                                      # 태그가 가리키는 것도 by_id 로는 못 지운다
        t.maintenance.expire_snapshots().by_id(s2).commit()


def test_tag_is_a_named_snapshot(t):
    s1, s2, s3, s4 = snap_ids(t)
    with t.manage_snapshots() as m:
        m.create_tag(s1, "first").create_tag(s4, "latest")
    assert sorted(t.refs()) == ["first", "latest", "main"]
    assert t.refs()["first"].snapshot_ref_type.value == "tag" and t.snapshot_by_name("first").snapshot_id == s1
    assert sorted_rows(t.scan().use_ref("first").to_arrow()) == [{"id": 0, "name": "n0"}, {"id": 1, "name": "n1"}]
    t.append(rows(1, start=9))
    assert t.snapshot_by_name("latest").snapshot_id == s4               # 태그는 움직이지 않는다
    assert ids_ref(t, "latest") == [2, 3, 4, 5] and ids(t) == [2, 3, 4, 5, 9]
    with t.manage_snapshots() as m:
        m.remove_tag("first")
    assert sorted(t.refs()) == ["latest", "main"]
    assert t.inspect.refs().to_pylist()[0]["type"] in ("BRANCH", "TAG")


def test_branch_writes_do_not_touch_main(t):
    s4 = t.current_snapshot().snapshot_id
    with t.manage_snapshots() as m:
        m.create_branch(s4, "dev")
    t.append(rows(2, start=100), branch="dev")
    assert t.current_snapshot().snapshot_id == s4                        # main 은 그대로
    assert ids(t) == [2, 3, 4, 5]
    dev = t.refs()["dev"].snapshot_id
    assert t.snapshot_by_id(dev).parent_snapshot_id == s4
    assert sorted_rows(t.scan().use_ref("dev").to_arrow())[-2:] == [{"id": 100, "name": "n100"}, {"id": 101, "name": "n101"}]
    t.delete("id = 2", branch="dev")
    assert ids(t) == [2, 3, 4, 5] and ids_ref(t, "dev") == [3, 4, 5, 100, 101]
    t.append(rows(1, start=7))                                            # main 에 쓰면 두 갈래
    assert t.snapshot_by_id(t.current_snapshot().snapshot_id).parent_snapshot_id == s4
    assert len(t.snapshots()) == 7                                        # 4 + dev 2 + main 1
    with t.manage_snapshots() as m:
        m.remove_branch("dev")
    assert sorted(t.refs()) == ["main"]


def test_rollback_moves_main_without_new_snapshot(t):
    s1, s2, s3, s4 = snap_ids(t)
    with t.manage_snapshots() as m:
        m.rollback_to_snapshot(s2)
    assert t.current_snapshot().snapshot_id == s2 and ids(t) == [0, 1, 2, 3]
    assert snap_ids(t) == [s1, s2, s3, s4]                                # 스냅샷은 하나도 안 없어졌다
    assert [h.snapshot_id for h in t.history()][-1] == s2                 # snapshot-log 에 "다시 s2" 가 기록된다
    t.append(rows(1, start=50))
    assert t.current_snapshot().parent_snapshot_id == s2                 # s3, s4 는 이제 main 의 조상이 아니다
    with t.manage_snapshots() as m:
        m.set_current_snapshot(s4)                                       # 조상이 아닌 스냅샷으로도 옮길 수 있다 (rollback 은 조상만)
    assert ids(t) == [2, 3, 4, 5]
    forked = t.snapshots()[-1].snapshot_id                                 # 방금 쓴 50 짜리 스냅샷: s4 의 조상이 아니다
    with pytest.raises(ValueError, match="not an ancestor"):
        with t.manage_snapshots() as m:
            m.rollback_to_snapshot(forked)


def test_metadata_json_cleanup_properties(catalog):
    t = catalog.create_table("db.m", schema=SCHEMA, properties={"write.metadata.previous-versions-max": "2", "write.metadata.delete-after-commit.enabled": "true"})
    for i in range(6):
        t.append(rows(1, start=i))
    assert [p.name[:5] for p in files(table_dir(t), ".metadata.json")] == ["00004", "00005", "00006"]   # 현재 + 직전 2개
    assert len(t.metadata.metadata_log) == 2
    assert len(t.snapshots()) == 6                                        # 스냅샷/데이터는 무관
