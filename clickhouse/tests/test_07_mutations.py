"""notes/07-mutations.md 의 증거. ALTER UPDATE/DELETE(mutation), 경량 DELETE(_row_exists 마스크), 경량 UPDATE(패치 파트), 실패한 mutation 과 KILL 을 본다."""
import time

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import cmd, flush_logs, parts, q, q1, rows, run, wait_for

S = {"async_insert": 0}


def mutations(ch, table):
    return rows(ch, "SELECT mutation_id, command, is_done, parts_to_do, latest_fail_reason FROM system.mutations WHERE database = currentDatabase() AND table = {t:String} ORDER BY mutation_id", {"t": table})


def test_alter_update_is_async_and_rewrites_parts(ch, db):
    cmd(ch, "CREATE TABLE m (k UInt32, v UInt32, s String) ENGINE = MergeTree ORDER BY k")
    cmd(ch, "INSERT INTO m SELECT number, 1, 'x' FROM numbers(1000000)", max_insert_threads=1, **S)
    cmd(ch, "INSERT INTO m SELECT number + 1000000, 1, 'y' FROM numbers(10)", **S)
    before = {p["name"]: p["bytes_on_disk"] for p in parts(ch, db, "m")}
    t0 = time.monotonic()
    cmd(ch, "ALTER TABLE m UPDATE v = 2 WHERE k < 10")
    assert time.monotonic() - t0 < 1                                                                  # 바로 돌아온다 (mutations_sync = 0)
    m = mutations(ch, "m")
    assert m[0]["command"] == "(UPDATE v = 2 WHERE k < 10)" and m[0]["parts_to_do"] in (0, 1, 2)
    wait_for(lambda: all(x["is_done"] for x in mutations(ch, "m")), timeout=30, what="mutation done")
    assert q1(ch, "SELECT sum(v) FROM m") == 1000020
    after = {p["name"]: p["bytes_on_disk"] for p in parts(ch, db, "m")}
    assert set(after) == {"all_1_1_0_3", "all_2_2_0_3"}                                               # 파트 이름 끝에 mutation 버전이 붙은 새 파트, 10행만 바꿔도 100만 행 파트를 다시 쓴다
    assert set(before) == {"all_1_1_0", "all_2_2_0"} and after["all_1_1_0_3"] > 1000000
    flush_logs(ch)
    log = q(ch, "SELECT part_name, rows FROM system.part_log WHERE database = {db:String} AND table = 'm' AND event_type = 'MutatePart' ORDER BY part_name", {"db": db})
    assert log == [("all_1_1_0_3", 1000000), ("all_2_2_0_3", 0)]                                      # 영향 없는 파트(all_2)는 행을 읽지 않고 하드링크로 끝낸다
    assert dict(q(ch, "SELECT name, value FROM system.settings WHERE name IN ('mutations_sync', 'lightweight_deletes_sync')")) == {"mutations_sync": "0", "lightweight_deletes_sync": "2"}


def test_alter_delete_and_key_column_restriction(ch, db):
    cmd(ch, "ALTER TABLE m DELETE WHERE k >= 1000000", mutations_sync=1)                               # mutations_sync = 1 이면 끝날 때까지 기다린다
    assert q1(ch, "SELECT count() FROM m") == 1000000
    assert [(p["name"], p["rows"]) for p in parts(ch, db, "m")] == [("all_1_1_0_4", 1000000), ("all_2_2_0_4", 0)]   # 빈 파트가 남는다 (머지 때 정리)
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "ALTER TABLE m UPDATE k = 0 WHERE k = 5")
    assert "Code: 420" in str(e.value) and "Cannot UPDATE key column" in str(e.value)               # 정렬 키 열은 못 바꾼다


def test_lightweight_delete_hides_rows_immediately_with_mask(ch, db):
    cmd(ch, "CREATE TABLE ld (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY k")
    cmd(ch, "INSERT INTO ld SELECT number, 1 FROM numbers(1000000)", max_insert_threads=1, **S)
    cmd(ch, "DELETE FROM ld WHERE k < 100")                                                            # 기본 lightweight_deletes_sync = 2: 마스크 쓰기가 끝나면 돌아온다
    assert q1(ch, "SELECT count() FROM ld") == 999900
    assert [(p["name"], p["rows"]) for p in parts(ch, db, "ld")] == [("all_1_1_0_2", 1000000)]        # 파트의 행 수는 그대로: _row_exists 열만 쓴 새 파트
    assert q1(ch, "SELECT count() FROM ld", apply_deleted_mask=0) == 1000000                          # 마스크를 끄면 보인다
    assert q(ch, "SELECT _row_exists, count() FROM ld GROUP BY 1") == [(1, 999900)]
    assert mutations(ch, "ld")[0]["command"] == "(UPDATE _row_exists = 0 WHERE k < 100)"               # 경량 DELETE 의 실체는 _row_exists 열만 바꾸는 mutation
    assert int(run(ch, "SELECT count() FROM ld").summary["read_rows"]) == 1000000                     # count 지름길은 못 쓴다
    cmd(ch, "OPTIMIZE TABLE ld FINAL")
    assert [(p["name"], p["rows"]) for p in parts(ch, db, "ld")] == [("all_1_1_1_2", 999900)]        # 머지가 실제로 지운다


def test_lightweight_delete_waits_for_mutation_pool(ch, db):
    cmd(ch, "CREATE TABLE ld2 (k UInt32) ENGINE = MergeTree ORDER BY k")
    cmd(ch, "INSERT INTO ld2 SELECT number FROM numbers(100)", **S)
    cmd(ch, "SYSTEM STOP MERGES ld2")                                                                  # mutation 도 머지 풀이 수행한다
    cmd(ch, "DELETE FROM ld2 WHERE k < 10", lightweight_deletes_sync=0)                                # 기본(2) 이면 여기서 영원히 기다린다
    assert q1(ch, "SELECT count() FROM ld2") == 100 and mutations(ch, "ld2")[0]["is_done"] == 0        # 아직 안 보인다
    cmd(ch, "SYSTEM START MERGES ld2")
    wait_for(lambda: q1(ch, "SELECT count() FROM ld2") == 90, timeout=30, what="lightweight delete applied")


def test_lightweight_update_writes_patch_parts(ch, db):
    cmd(ch, "CREATE TABLE lu0 (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY k")
    cmd(ch, "INSERT INTO lu0 VALUES (1, 1)", **S)
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "UPDATE lu0 SET v = 5 WHERE k = 1")
    assert "Code: 48" in str(e.value) and "Lightweight updates are not supported" in str(e.value)    # 테이블 설정이 있어야 한다
    cmd(ch, "CREATE TABLE lu (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY k SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1")
    cmd(ch, "INSERT INTO lu SELECT number, 1 FROM numbers(1000000)", max_insert_threads=1, **S)
    cmd(ch, "SYSTEM STOP MERGES lu")
    t0 = time.monotonic()
    cmd(ch, "UPDATE lu SET v = 5 WHERE k < 100")
    assert time.monotonic() - t0 < 2
    assert q(ch, "SELECT sum(v), count() FROM lu") == [(1000400, 1000000)]                             # 즉시 반영
    names = [(p["name"], p["rows"]) for p in parts(ch, db, "lu")]
    assert names[0] == ("all_1_1_0", 1000000) and names[1][0].startswith("patch-") and names[1][1] == 100   # 원본은 그대로, 바뀐 100행만 패치 파트로
    assert mutations(ch, "lu") == []                                                                   # mutation 이 아니다
    assert q1(ch, "SELECT sum(v) FROM lu", apply_patch_parts=0) == 1000000                             # 패치는 읽을 때 합쳐진다
    cmd(ch, "UPDATE lu SET v = v + 1 WHERE k < 50")
    assert q1(ch, "SELECT sum(v) FROM lu") == 1000450 and len(parts(ch, db, "lu")) == 3
    cmd(ch, "SYSTEM START MERGES lu")
    cmd(ch, "OPTIMIZE TABLE lu FINAL")
    assert parts(ch, db, "lu")[0]["name"].startswith("all_1_1_1") and q1(ch, "SELECT sum(v) FROM lu") == 1000450   # 머지가 패치를 본 파트에 적용한다
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "UPDATE lu SET k = 1 WHERE k = 2")
    assert "Code: 420" in str(e.value)


def test_failed_mutation_blocks_later_ones_until_killed(ch, db):
    cmd(ch, "CREATE TABLE f (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY k")
    cmd(ch, "INSERT INTO f SELECT number, 1 FROM numbers(10)", **S)
    cmd(ch, "ALTER TABLE f UPDATE v = throwIf(k = 5, 'boom') WHERE 1")
    bad = wait_for(lambda: next((m for m in mutations(ch, "f") if m["latest_fail_reason"]), None), timeout=30, what="failing mutation")
    assert bad["is_done"] == 0 and "Code: 395" in bad["latest_fail_reason"] and "boom" in bad["latest_fail_reason"]   # 계속 재시도하며 실패 사유를 남긴다
    cmd(ch, "ALTER TABLE f UPDATE v = 3 WHERE k = 1")
    time.sleep(2)
    assert [m["is_done"] for m in mutations(ch, "f")] == [0, 0] and q1(ch, "SELECT v FROM f WHERE k = 1") == 1       # 뒤 mutation 은 순서를 기다린다
    killed = q(ch, "KILL MUTATION WHERE database = currentDatabase() AND table = 'f' AND mutation_id = {id:String}", {"id": bad["mutation_id"]})
    assert killed[0][0] == "waiting"
    wait_for(lambda: all(m["is_done"] for m in mutations(ch, "f")), timeout=30, what="remaining mutation")
    assert q(ch, "SELECT k, v FROM f WHERE k IN (1, 5) ORDER BY k") == [(1, 3), (5, 1)]                # 죽인 mutation 은 사라지고 뒤 것이 진행된다
    assert [m["mutation_id"] for m in mutations(ch, "f")] != [bad["mutation_id"]]


def test_mutation_version_only_covers_earlier_blocks(ch, db):
    cmd(ch, "CREATE TABLE o (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY k")
    cmd(ch, "SYSTEM STOP MERGES o")
    cmd(ch, "INSERT INTO o VALUES (1, 1)", **S)
    cmd(ch, "ALTER TABLE o UPDATE v = 9 WHERE 1")                                                      # 머지가 멈춰 있으니 실행은 보류
    assert mutations(ch, "o")[0]["is_done"] == 0 and q1(ch, "SELECT v FROM o") == 1
    cmd(ch, "INSERT INTO o VALUES (2, 1)", **S)                                                        # mutation 뒤에 들어온 블록
    cmd(ch, "SYSTEM START MERGES o")
    wait_for(lambda: all(m["is_done"] for m in mutations(ch, "o")), timeout=30, what="mutation done")
    assert q(ch, "SELECT k, v, _part FROM o ORDER BY k") == [(1, 9, "all_1_1_0_2"), (2, 1, "all_3_3_0")]   # 버전 2 는 블록 1 만 덮는다. 블록 3 은 손대지 않는다
