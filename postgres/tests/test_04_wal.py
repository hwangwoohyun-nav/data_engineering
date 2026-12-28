"""notes/04-wal.md 의 증거. LSN/세그먼트/레코드(pg_walinspect), FPI 와 체크포인트, synchronous_commit, 크래시 복구(SIGKILL), UNLOGGED, 아카이브를 확인한다."""
import subprocess
import time

import psycopg
import pytest

from conftest import CONTAINER, connect, docker_exec, docker_logs, q, q1, rows, run, wait_for, wait_server

PGDATA = "/var/lib/postgresql/19/docker"


@pytest.fixture(scope="module", autouse=True)
def setup(conn):
    run(conn, "CREATE EXTENSION pg_walinspect")
    run(conn, "CREATE TABLE t04 (id int PRIMARY KEY, v text)")


def lsn(conn):
    return q1(conn, "SELECT pg_current_wal_lsn()::text")


def wal_bytes(conn, a, b):
    return q1(conn, "SELECT pg_wal_lsn_diff(%s::pg_lsn, %s::pg_lsn)", (b, a))


def records(conn, a, b):
    return rows(conn, """SELECT resource_manager AS rm, record_type AS rt, record_length AS len, main_data_length AS main, fpi_length AS fpi, block_ref
                         FROM pg_get_wal_records_info(%s::pg_lsn, %s::pg_lsn) ORDER BY start_lsn""", (a, b))


# ---- LSN, 세그먼트, 레코드 ----

def test_lsn_grows_with_writes_and_maps_to_segment_file(conn):
    a = lsn(conn)
    assert "/" in a                                                                       # pg_lsn: "상위32비트/하위32비트" 16진수
    run(conn, "INSERT INTO t04 VALUES (1, 'a')")
    b = lsn(conn)
    assert 0 < wal_bytes(conn, a, b) < 1000                                                # 한 행 INSERT(+PK 인덱스+COMMIT) 는 수백 바이트
    assert q1(conn, "SHOW wal_segment_size") == "16MB"
    fname = q1(conn, "SELECT pg_walfile_name(pg_current_wal_lsn())")
    assert len(fname) == 24                                                                # TTTTTTTTXXXXXXXXSSSSSSSS (timeline, 상위, 세그먼트 번호)
    assert fname.startswith("00000001")                                                    # timeline 1
    files = rows(conn, "SELECT name, size FROM pg_ls_waldir() WHERE name = %s", (fname,))
    assert files and files[0]["size"] == 16 * 1024 * 1024                                  # 세그먼트는 미리 16MB 로 만들어진다
    assert q1(conn, "SHOW wal_level") == "logical" and q1(conn, "SHOW wal_buffers") == "4MB"   # wal_buffers -1 = shared_buffers/32


def test_wal_records_for_insert_and_commit(conn):
    run(conn, "CHECKPOINT")
    run(conn, "INSERT INTO t04 VALUES (2, 'b')")                                            # 체크포인트 뒤 첫 수정: 페이지 전체 이미지(FPI)
    a = lsn(conn)
    run(conn, "INSERT INTO t04 VALUES (3, 'c')")                                            # 같은 페이지 두 번째 수정: 작은 레코드
    b = lsn(conn)
    rs = records(conn, a, b)
    assert [(r["rm"], r["rt"]) for r in rs] == [("Heap", "INSERT"), ("Btree", "INSERT_LEAF"), ("Transaction", "COMMIT")]
    assert all(r["fpi"] == 0 for r in rs) and rs[0]["len"] < 100 and rs[2]["main"] < 100
    first = records(conn, q1(conn, "SELECT redo_lsn::text FROM pg_control_checkpoint()"), a)
    heap = [r for r in first if r["rm"] == "Heap" and r["rt"] == "INSERT"]
    assert heap and heap[0]["fpi"] > 0 and heap[0]["len"] > 100                            # 첫 수정은 FPI 를 품는다
    assert "(FPW)" in heap[0]["block_ref"] and "hole: offset: 32, length: 8" in heap[0]["block_ref"]   # 빈 가운데(hole) 는 빼고 쓴다: 행 몇 개뿐인 페이지는 FPI 가 100B 남짓
    stats = rows(conn, 'SELECT "resource_manager/record_type" AS rm, count FROM pg_get_wal_stats(%s::pg_lsn, %s::pg_lsn) WHERE count > 0', (a, b))
    assert {s["rm"] for s in stats} == {"Btree", "Heap", "Transaction"} and all(s["count"] == 1 for s in stats)


def test_full_page_writes_and_wal_compression(conn):
    assert q1(conn, "SHOW data_checksums") == "on"                                          # 18+ initdb 기본: 체크섬 → 힌트 비트 변경도 FPI(XLOG/FPI_FOR_HINT) 를 남긴다
    run(conn, "CREATE TABLE t04_full (id int, v text)")
    run(conn, "INSERT INTO t04_full SELECT i, repeat('x', 30) FROM generate_series(1, 120) i")   # 페이지 0 을 거의 채운다 (hole 이 작게)
    rf = q1(conn, "SELECT relfilenode::text FROM pg_class WHERE relname = 't04_full'")
    def first_update_after_checkpoint(**settings):
        for k, v in settings.items():
            run(conn, f"SET {k} = {v}")
        q(conn, "SELECT count(*) FROM t04_full")                                              # 힌트 비트를 미리 써 두어 (FPI_FOR_HINT 가 여기서 나가고) 아래 구간엔 UPDATE 레코드만 남게
        run(conn, "CHECKPOINT")
        a = lsn(conn)
        run(conn, "UPDATE t04_full SET id = id WHERE id = 1")
        b = lsn(conn)
        for k in settings:
            run(conn, f"RESET {k}")
        return [r for r in records(conn, a, b) if r["block_ref"] is None or f"/{rf} " in r["block_ref"]]   # 이 테이블 블록만
    rs = first_update_after_checkpoint(wal_compression="off")
    fpi = max(rs, key=lambda r: r["fpi"])
    assert fpi["rm"] == "Heap" and 7000 < fpi["fpi"] <= 8192 and "(FPW)" in fpi["block_ref"], rs   # 체크포인트 뒤 첫 수정이 페이지 전체를 기록
    assert sum(1 for r in rs if r["fpi"] > 0) <= 2, rs                                        # 같은 페이지의 이어지는 레코드는 FPI 없음
    rs = first_update_after_checkpoint(wal_compression="lz4")
    fpi = max(rs, key=lambda r: r["fpi"])
    assert 0 < fpi["fpi"] < 2000 and "method: lz4" in fpi["block_ref"] and "compression saved" in fpi["block_ref"], rs   # 압축된 FPI
    run(conn, "ALTER SYSTEM SET full_page_writes = off"); run(conn, "SELECT pg_reload_conf()")   # sighup 항목 (세션 SET 불가)
    wait_for(lambda: q1(conn, "SHOW full_page_writes") == "off", timeout=10)
    try:
        rs = first_update_after_checkpoint()
        assert max(r["fpi"] for r in rs) == 0 and all(r["len"] < 200 for r in rs), rs         # 끄면 작은 레코드만 (torn page 위험)
    finally:
        run(conn, "ALTER SYSTEM RESET full_page_writes"); run(conn, "SELECT pg_reload_conf()")
        wait_for(lambda: q1(conn, "SHOW full_page_writes") == "on", timeout=10)


def test_pg_stat_wal_and_commit_timestamp(conn):
    before = rows(conn, "SELECT wal_records, wal_fpi, wal_bytes FROM pg_stat_wal")[0]
    run(conn, "INSERT INTO t04 SELECT i, 'z' FROM generate_series(100, 199) i")
    xid = q1(conn, "SELECT xmin::text FROM t04 WHERE id = 100")
    after = wait_for(lambda: (r := rows(conn, "SELECT wal_records, wal_fpi, wal_bytes FROM pg_stat_wal")[0]) if rows(conn, "SELECT wal_records FROM pg_stat_wal")[0]["wal_records"] > before["wal_records"] + 100 else None, timeout=15)
    assert after["wal_bytes"] > before["wal_bytes"] and after["wal_records"] >= before["wal_records"] + 200   # 100 행 = Heap INSERT 100 + Btree 100 + COMMIT
    ts = q1(conn, "SELECT pg_xact_commit_timestamp(%s::xid)", (xid,))
    assert ts is not None and (time.time() - ts.timestamp()) < 10                          # track_commit_timestamp = on


# ---- 체크포인트 ----

def test_checkpoint_moves_redo_point(conn):
    before = rows(conn, "SELECT num_requested, num_timed FROM pg_stat_checkpointer")[0]
    redo0 = q1(conn, "SELECT redo_lsn::text FROM pg_control_checkpoint()")
    run(conn, "INSERT INTO t04 VALUES (4, 'd')")
    run(conn, "CHECKPOINT")
    redo1 = q1(conn, "SELECT redo_lsn::text FROM pg_control_checkpoint()")
    assert wal_bytes(conn, redo0, redo1) > 0 and wal_bytes(conn, redo1, lsn(conn)) < 500   # redo 지점이 현재 LSN 근처로 전진 (복구는 여기서 시작)
    after = wait_for(lambda: (r := rows(conn, "SELECT num_requested, num_timed FROM pg_stat_checkpointer")[0]) if rows(conn, "SELECT num_requested FROM pg_stat_checkpointer")[0]["num_requested"] > before["num_requested"] else None, timeout=15)
    assert after["num_requested"] == before["num_requested"] + 1
    ctl = docker_exec("pg_controldata", PGDATA).stdout
    assert f"Latest checkpoint's REDO location:    {redo1}" in ctl                         # pg_control 파일에 기록
    assert q1(conn, "SHOW checkpoint_timeout") == "5min" and q1(conn, "SHOW max_wal_size") == "1GB"


# ---- synchronous_commit ----

def test_async_commit_returns_before_flush(db):
    c = connect(db)
    run(c, "SET synchronous_commit = off")
    for i in range(200):
        run(c, "INSERT INTO t04 VALUES (%s, 'async')", (1000 + i,))                        # 커밋 응답이 WAL flush 를 기다리지 않는다
    ins, fl = q(c, "SELECT pg_current_wal_insert_lsn()::text, pg_current_wal_flush_lsn()::text")[0]
    assert wal_bytes(c, fl, ins) > 0                                                        # 아직 안 flush 된 WAL 이 있다 (walwriter 가 wal_writer_delay 200ms 마다 쓴다)
    wait_for(lambda: wal_bytes(c, q1(c, "SELECT pg_current_wal_flush_lsn()::text"), ins) <= 0, timeout=5)
    run(c, "SET synchronous_commit = on")
    run(c, "INSERT INTO t04 VALUES (1999, 'sync')")
    ins, fl = q(c, "SELECT pg_current_wal_insert_lsn()::text, pg_current_wal_flush_lsn()::text")[0]
    assert ins == fl                                                                        # 동기 커밋은 응답 전에 flush
    c.close()


# ---- UNLOGGED ----

def test_unlogged_table_writes_almost_no_wal(conn):
    run(conn, "CREATE UNLOGGED TABLE t04_unlogged (id int, v text)")
    run(conn, "CREATE TABLE t04_logged (id int, v text)")
    a = lsn(conn); run(conn, "INSERT INTO t04_logged SELECT i, repeat('x', 100) FROM generate_series(1, 5000) i"); logged = wal_bytes(conn, a, lsn(conn))
    a = lsn(conn); run(conn, "INSERT INTO t04_unlogged SELECT i, repeat('x', 100) FROM generate_series(1, 5000) i"); unlogged = wal_bytes(conn, a, lsn(conn))
    assert logged > 500_000 and unlogged < 5_000                                           # UNLOGGED 는 데이터 WAL 없음 (카탈로그/확장 기록만)
    assert q1(conn, "SELECT relpersistence FROM pg_class WHERE relname = 't04_unlogged'") == "u"
    init = q1(conn, "SELECT pg_relation_size('t04_unlogged', 'init')")
    assert init == 0                                                                        # init 포크(빈 테이블 템플릿) 는 크기 0 파일로 존재


# ---- 크래시 복구 (마지막: 서버를 죽인다) ----

def test_crash_recovery_keeps_committed_loses_uncommitted_and_truncates_unlogged(db):
    c = connect(db)
    run(c, "INSERT INTO t04 VALUES (5000, 'committed-before-crash')")
    pending = connect(db, autocommit=False)
    run(pending, "INSERT INTO t04 VALUES (5001, 'uncommitted')")                            # 커밋 안 한 채로
    xid = q1(pending, "SELECT pg_current_xact_id()::text")
    redo = q1(c, "SELECT redo_lsn::text FROM pg_control_checkpoint()")
    assert wal_bytes(c, redo, lsn(c)) > 0                                                   # 체크포인트 이후의 WAL 이 있다 → 복구가 이걸 재생
    subprocess.run(["docker", "kill", "-s", "KILL", CONTAINER], check=True, capture_output=True)   # postmaster 를 SIGKILL (fsync 된 WAL 만 남는다)
    time.sleep(1)
    subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
    wait_server()
    logs = docker_logs(CONTAINER, since="30s")
    assert "database system was interrupted" in logs and "redo starts at" in logs and "redo done at" in logs
    c = connect(db)
    assert q1(c, "SELECT v FROM t04 WHERE id = 5000") == "committed-before-crash"
    assert q1(c, "SELECT count(*) FROM t04 WHERE id = 5001") == 0                           # COMMIT 레코드가 없으니 복구 뒤 없음
    with pytest.raises(psycopg.errors.InvalidParameterValue, match="is in the future"):
        q1(c, "SELECT pg_xact_status(%s::xid8)", (xid,))                                      # 그 xid 의 WAL 은 flush 된 적이 없어 복구 뒤 "아직 배정 안 된 미래의 xid" 가 된다
    assert q1(c, "SELECT count(*) FROM t04_unlogged") == 0                                   # UNLOGGED 는 init 포크로 초기화 (비워진다)
    assert q1(c, "SELECT count(*) FROM t04_logged") == 5000
    assert q1(c, "SELECT count(*) FROM t04 WHERE v = 'async'") == 200                       # 비동기 커밋도 flush 가 끝난 뒤의 크래시라 남아 있다
    assert q1(c, "SELECT timeline_id FROM pg_control_checkpoint()") == 1                     # 크래시 복구는 timeline 을 안 바꾼다 (승격이 바꾼다, 11장)
    c.close()
    wait_for(lambda: q1(connect("postgres"), "SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming'") == 1, timeout=60, what="standby reconnect")


def test_archive_on_switch(db):
    c = connect(db)
    before = q1(c, "SELECT archived_count FROM pg_stat_archiver")
    seg = q1(c, "SELECT pg_walfile_name(pg_switch_wal())")                                   # 현재 세그먼트를 닫고 다음으로
    wait_for(lambda: q1(c, "SELECT archived_count FROM pg_stat_archiver") > before, timeout=30, what="archiver")
    assert q1(c, "SELECT last_archived_wal FROM pg_stat_archiver") >= seg
    assert seg in docker_exec("ls", "/var/lib/postgresql/archive").stdout.split()           # archive_command 가 archive/ 로 복사
    assert docker_exec("sh", "-c", f"ls {PGDATA}/pg_wal/archive_status/ | grep {seg}").stdout.strip() == f"{seg}.done"
    dump = docker_exec("pg_waldump", f"/var/lib/postgresql/archive/{seg}", "--limit", "5").stdout
    assert "rmgr:" in dump and "lsn:" in dump                                                # pg_waldump 으로 세그먼트 파일을 직접 읽을 수 있다
    c.close()
