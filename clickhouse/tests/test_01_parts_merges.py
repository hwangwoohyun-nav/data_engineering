"""notes/01-parts-merges.md 의 증거. INSERT 가 파트를 만들고 머지가 합치는 과정을 system.parts / 디스크 / part_log 로 본다."""
import time

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import cmd, docker_exec, flush_logs, parts, q, q1, rows, wait_for


def test_each_insert_makes_one_part(ch, db):
    cmd(ch, "CREATE TABLE t (id UInt32, v String) ENGINE = MergeTree ORDER BY id")
    cmd(ch, "SYSTEM STOP MERGES t")                                            # 관찰하는 동안 머지가 끼어들지 않게
    for i in range(5):
        ch.insert("t", [(i, "x" * 10)], column_names=["id", "v"])
    names = [p["name"] for p in parts(ch, db, "t")]
    assert names == ["all_1_1_0", "all_2_2_0", "all_3_3_0", "all_4_4_0", "all_5_5_0"]   # <파티션>_<최소블록>_<최대블록>_<레벨>
    assert all(p["rows"] == 1 and p["level"] == 0 and p["partition_id"] == "all" for p in parts(ch, db, "t"))   # 파티션 없는 테이블은 'all'


def test_small_part_is_compact_one_data_file(ch, db):
    p = rows(ch, "SELECT name, part_type, path, marks FROM system.parts WHERE database = {db:String} AND table = 't' AND active ORDER BY name LIMIT 1", {"db": db})[0]
    assert p["part_type"] == "Compact"                                          # 10MB(min_bytes_for_wide_part) 미만이면 Compact: 모든 열이 data.bin 하나에
    files = set(docker_exec("ls", p["path"]).stdout.split())
    assert {"data.bin", "data.cmrk4", "primary.cidx", "count.txt", "columns.txt", "checksums.txt", "serialization.json"} <= files
    assert "id.bin" not in files
    assert docker_exec("cat", p["path"] + "count.txt").stdout == "1"
    assert "`id` UInt32" in docker_exec("cat", p["path"] + "columns.txt").stdout
    assert p["path"].startswith("/var/lib/clickhouse/store/")                   # Atomic DB: 실제 경로는 store/<uuid 앞3>/<uuid>/, data/<db>/<table> 은 심링크
    link = docker_exec("readlink", f"/var/lib/clickhouse/data/{db}/t").stdout.strip()
    assert link.startswith("../../store/")
    assert q1(ch, "SELECT value FROM system.merge_tree_settings WHERE name = 'min_bytes_for_wide_part'") == "10485760"


def test_wide_part_has_file_per_column(ch, db):
    cmd(ch, "CREATE TABLE tw (id UInt32, v String) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0")
    ch.insert("tw", [(1, "a")], column_names=["id", "v"])
    p = rows(ch, "SELECT part_type, path FROM system.parts WHERE database = {db:String} AND table = 'tw' AND active", {"db": db})[0]
    assert p["part_type"] == "Wide"
    files = set(docker_exec("ls", p["path"]).stdout.split())
    assert {"id.bin", "id.cmrk2", "v.bin", "v.cmrk2", "v.size.bin", "v.size.cmrk2", "primary.cidx"} <= files   # 열마다 .bin(데이터) + .cmrk2(마크). String 은 길이 스트림도 따로
    assert "data.bin" not in files


def test_optimize_final_merges_into_one_part_old_parts_stay_inactive(ch, db):
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "OPTIMIZE TABLE t FINAL")                                       # 머지가 멈춰 있으면 OPTIMIZE 도 못 한다
    assert "Code: 236" in str(e.value) and "Cancelled merging parts" in str(e.value)
    cmd(ch, "SYSTEM START MERGES t")
    cmd(ch, "OPTIMIZE TABLE t FINAL")
    active = parts(ch, db, "t")
    assert [(p["name"], p["rows"], p["level"]) for p in active] == [("all_1_5_1", 5, 1)]        # 블록 1~5 를 덮는 레벨 1 파트
    inactive = [p["name"] for p in parts(ch, db, "t", active=False) if not p["active"]]
    assert inactive == ["all_1_1_0", "all_2_2_0", "all_3_3_0", "all_4_4_0", "all_5_5_0"]       # 원본은 active=0 으로 남아 있다 (old_parts_lifetime 480초 뒤 삭제)
    assert docker_exec("ls", active[0]["path"][: active[0]["path"].rindex("all_")]).stdout.split().count("all_1_1_0") == 1   # 디스크에도 아직 있다
    assert q1(ch, "SELECT value FROM system.merge_tree_settings WHERE name = 'old_parts_lifetime'") == "480"
    assert q(ch, "SELECT count(), sum(id) FROM t") == [(5, 10)]                 # 데이터는 그대로


def test_part_log_records_new_parts_and_merges(ch, db):
    flush_logs(ch)
    log = rows(ch, "SELECT event_type, part_name, merged_from, rows FROM system.part_log WHERE database = {db:String} AND table = 't' ORDER BY event_time_microseconds", {"db": db})
    assert [(r["event_type"], r["part_name"]) for r in log[:5]] == [("NewPart", f"all_{i}_{i}_0") for i in range(1, 6)]
    merge = [r for r in log if r["event_type"] == "MergeParts"][0]
    assert merge["part_name"] == "all_1_5_1" and merge["merged_from"] == [f"all_{i}_{i}_0" for i in range(1, 6)] and merge["rows"] == 5


def test_optimize_without_need_is_noop(ch):
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "OPTIMIZE TABLE tw", optimize_throw_if_noop=1)                   # 파트가 하나면 합칠 게 없다
    assert "Code: 388" in str(e.value) and "There is no need to merge parts" in str(e.value)


def test_too_many_parts_rejects_insert(ch, db):
    cmd(ch, "CREATE TABLE tm (id UInt32) ENGINE = MergeTree ORDER BY id SETTINGS parts_to_throw_insert = 3, parts_to_delay_insert = 100")
    cmd(ch, "SYSTEM STOP MERGES tm")
    for i in range(3):
        ch.insert("tm", [(i,)], column_names=["id"])
    with pytest.raises(DatabaseError) as e:
        ch.insert("tm", [(3,)], column_names=["id"])
    assert "Code: 252" in str(e.value) and "Too many parts (3" in str(e.value)   # 활성 파트 수가 한도에 닿으면 INSERT 가 거부된다
    cmd(ch, "SYSTEM START MERGES tm")
    assert dict(q(ch, "SELECT name, value FROM system.merge_tree_settings WHERE name IN ('parts_to_throw_insert', 'parts_to_delay_insert')")) == {"parts_to_throw_insert": "3000", "parts_to_delay_insert": "1000"}


def test_one_big_insert_is_split_into_blocks(ch, db):
    cmd(ch, "CREATE TABLE tb (n UInt64) ENGINE = MergeTree ORDER BY n")
    cmd(ch, "INSERT INTO tb SELECT number FROM numbers(3000000)", max_insert_threads=1)
    ps = parts(ch, db, "tb")
    assert [p["rows"] for p in ps] == [1111953, 1111953, 776094]                # INSERT 하나도 블록(≈ min_insert_block_size_rows 1048449) 단위로 파트가 나뉜다
    assert q1(ch, "SELECT value FROM system.settings WHERE name = 'min_insert_block_size_rows'") == "1048449"


def test_background_merges_happen_within_seconds(ch, db):
    cmd(ch, "CREATE TABLE tn (id UInt32) ENGINE = MergeTree ORDER BY id")
    for i in range(30):
        ch.insert("tn", [(i,)], column_names=["id"])
    wait_for(lambda: len(parts(ch, db, "tn")) < 30, timeout=30, what="background merge")
    ps = parts(ch, db, "tn")
    assert ps[0]["level"] >= 1 and ps[0]["rows"] > 1                           # 머지된 파트는 레벨이 오르고 여러 블록을 덮는다
    assert q1(ch, "SELECT count() FROM tn") == 30
    assert q1(ch, "SELECT value FROM system.merge_tree_settings WHERE name = 'max_parts_to_merge_at_once'") == "100"
