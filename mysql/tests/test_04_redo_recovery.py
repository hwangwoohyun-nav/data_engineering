"""notes/04-redo-recovery.md 의 증거. redo 로그 파일/LSN/체크포인트, innodb_flush_log_at_trx_commit 와 fsync, redo 용량 온라인 변경,
doublewrite 파일, innochecksum, binlog 그룹 커밋, kill -9 뒤 크래시 복구(커밋 유지·미커밋 롤백·XA prepared 커밋), 로그 writer 스레드 없는
flush=0 의 유실과 레플리카 분기, 정상 종료 vs fast_shutdown=2, innodb_force_recovery.
서버를 여러 번 죽였다 살리므로 모듈 conn 대신 테스트마다 connect(db) 로 붙는다."""
import re
import subprocess
import threading
import time
import uuid

import pytest
from mysql.connector import errors

from conftest import (CONTAINER, REPLICA_PORT, connect, docker_exec, docker_logs, q, q1, read_file, run, status,
                      var, wait_for, wait_server)

DATADIR = "/var/lib/mysql"


def now_ts():
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + "Z"


def logs_since(ts):
    return docker_logs(since=ts)


def crash():
    """mysqld 를 SIGKILL 로 죽이고(OS 는 살아 있다) 다시 띄운다."""
    subprocess.run(["docker", "kill", "-s", "KILL", CONTAINER], check=True, capture_output=True)
    subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
    wait_server()


def stop_start(grace=120):
    """SIGTERM 정상 종료 (compose 기본 유예 10초는 모자라 SIGKILL 이 되므로 넉넉히) 뒤 재기동."""
    t0 = time.perf_counter()
    subprocess.run(["docker", "stop", "-t", str(grace), CONTAINER], check=True, capture_output=True)
    took = time.perf_counter() - t0
    subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
    wait_server()
    return took


def metric(c, name):
    return int(q1(c, "SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME = %s", (name,)))


def lsns(c):
    return {k: int(v) for k, v in q(c, "SHOW GLOBAL STATUS LIKE 'Innodb_redo_log_%lsn'")}


def binlog_syncs(c):
    return q1(c, "SELECT COUNT_MISC FROM performance_schema.file_summary_by_event_name WHERE EVENT_NAME = 'wait/io/file/sql/binlog'")


def start_writer(db, tag):
    """autocommit INSERT 를 서버가 죽을 때까지 반복하는 스레드. 돌려받은 dict 의 ok 가 OK 응답을 받은 커밋 수."""
    out = {"ok": 0}

    def loop():
        c = connect(db)
        try:
            while True:
                run(c, "INSERT INTO t (s) VALUES (%s)", (tag,))
                out["ok"] += 1
        except Exception as e:  # noqa: BLE001
            out["error"] = e
    th = threading.Thread(target=loop, daemon=True)
    th.start()
    return th, out


def replica_count(db, tag, at_least, timeout=30):
    r = connect(db, port=REPLICA_PORT)
    try:
        return wait_for(lambda: (n := q1(r, "SELECT count(*) FROM t WHERE s = %s", (tag,))) >= at_least and (n, True), timeout=timeout, what="replica catch-up")[0]
    finally:
        r.close()


@pytest.fixture(scope="module", autouse=True)
def tables(db):
    c = connect(db)
    run(c, "CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT, s VARCHAR(100))")
    run(c, "CREATE TABLE big (id INT PRIMARY KEY, v INT, pad CHAR(200))")
    c.close()


@pytest.fixture
def c(db):
    conn = connect(db)
    yield conn
    try:
        conn.close()
    except Exception:  # noqa: BLE001
        pass


def test_defaults_and_redo_files(c):
    assert var(c, "innodb_redo_log_capacity", "GLOBAL") == 128 * 2**20
    assert var(c, "innodb_flush_log_at_trx_commit", "GLOBAL") == 1 and var(c, "sync_binlog", "GLOBAL") == 1
    assert var(c, "innodb_doublewrite", "GLOBAL") == "ON" and var(c, "innodb_log_writer_threads", "GLOBAL") == "ON"
    assert var(c, "innodb_fast_shutdown", "GLOBAL") == 1 and var(c, "innodb_force_recovery", "GLOBAL") == 0
    names = docker_exec("ls", f"{DATADIR}/#innodb_redo").stdout.split()
    assert len(names) == 32                                                            # 용량 / 32 크기의 파일 32개 (일부는 _tmp 예비 파일)
    active = [n for n in names if not n.endswith("_tmp")]
    files = q(c, "SELECT FILE_ID, START_LSN, END_LSN, SIZE_IN_BYTES, IS_FULL FROM performance_schema.innodb_redo_log_files ORDER BY FILE_ID")
    assert len(files) == len(active) and {f"#ib_redo{f[0]}" for f in files} == set(active)
    assert all(f[3] in (2 * 2**20, 4 * 2**20) for f in files)                          # 용량/32 (용량을 바꿨다 되돌리면 쓰던 파일은 옛 크기로 남는다)
    assert all(files[i][2] == files[i + 1][1] for i in range(len(files) - 1))           # LSN 범위가 이어진다
    assert files[-1][4] == 0 and all(f[4] == 1 for f in files[:-1])                     # 마지막 파일만 쓰는 중
    l = lsns(c)
    assert l["Innodb_redo_log_current_lsn"] >= l["Innodb_redo_log_flushed_to_disk_lsn"] >= l["Innodb_redo_log_checkpoint_lsn"]
    st = q(c, "SHOW ENGINE INNODB STATUS")[0][2]
    log = re.search(r"\nLOG\n---\n(.*?)\n-{5,}", st, re.S).group(1)
    nums = {m.group(1).strip(): int(m.group(2)) for m in re.finditer(r"^(Log sequence number|Log flushed up to|Last checkpoint at)\s+(\d+)", log, re.M)}
    assert nums["Log sequence number"] >= nums["Log flushed up to"] >= nums["Last checkpoint at"]
    assert f"Log capacity                 {128 * 2**20}" in log
    assert q(c, "XA RECOVER") == []


def test_writes_advance_lsn_and_idle_flushing_brings_checkpoint_up(c):
    run(c, "SET SESSION cte_max_recursion_depth = 100000")
    before = lsns(c)
    run(c, "INSERT INTO big SELECT seq, 0, repeat('x', 200) FROM (WITH RECURSIVE s(seq) AS (SELECT 1 UNION ALL SELECT seq + 1 FROM s WHERE seq < 50000) SELECT seq FROM s) x")
    after = lsns(c)
    written = after["Innodb_redo_log_current_lsn"] - before["Innodb_redo_log_current_lsn"]
    assert written > 10 * 2**20                                                        # 50000 행 × 200 바이트 → redo 10MB 이상
    assert after["Innodb_redo_log_flushed_to_disk_lsn"] >= after["Innodb_redo_log_current_lsn"] - 2**20   # 커밋 때 flush (거의 따라와 있다)
    age = metric(c, "log_lsn_checkpoint_age")
    assert age > 2**20 and status(c, "Innodb_buffer_pool_pages_dirty") > 100           # 체크포인트는 더티 페이지가 flush 돼야 전진한다
    t0 = time.perf_counter()
    wait_for(lambda: status(c, "Innodb_buffer_pool_pages_dirty") == 0, timeout=60, what="idle flushing")
    assert time.perf_counter() - t0 < 30                                               # 유휴 상태에서 page cleaner 가 몇 초 안에 다 비운다
    wait_for(lambda: metric(c, "log_lsn_checkpoint_age") == 0, timeout=30, what="checkpoint")
    ls = q(c, "SELECT STORAGE_ENGINES->>'$.InnoDB.LSN', STORAGE_ENGINES->>'$.InnoDB.LSN_checkpoint', LOCAL->>'$.binary_log_file' FROM performance_schema.log_status")[0]
    assert ls[0] == ls[1] and ls[2].startswith("binlog.")                              # log_status: LSN·binlog 위치의 일관된 스냅샷


def test_flush_log_at_trx_commit_controls_fsync_per_commit(c):
    try:
        per_mode = {}
        for mode in (1, 2, 0):
            run(c, f"SET GLOBAL innodb_flush_log_at_trx_commit = {mode}")
            f0 = status(c, "Innodb_os_log_fsyncs")
            for _ in range(20):
                run(c, "INSERT INTO t (s) VALUES ('fsync')")
            per_mode[mode] = status(c, "Innodb_os_log_fsyncs") - f0
        assert per_mode[1] >= 20                                                       # 커밋마다 fsync (+ 백그라운드 flusher 몫)
        assert per_mode[2] < 5 and per_mode[0] < 5                                     # 2/0 은 커밋이 fsync 를 안 한다 (1초마다 flusher)
    finally:
        run(c, "SET GLOBAL innodb_flush_log_at_trx_commit = 1")


def test_redo_log_capacity_resizes_online(c):
    try:
        run(c, "SET GLOBAL innodb_redo_log_capacity = 67108864")
        wait_for(lambda: dict(q(c, "SHOW GLOBAL STATUS LIKE 'Innodb_redo_log_%'"))["Innodb_redo_log_resize_status"] == "OK"
                 and status(c, "Innodb_redo_log_capacity_resized") == 67108864, timeout=30, what="resize")
        files = q(c, "SELECT SIZE_IN_BYTES FROM performance_schema.innodb_redo_log_files")
        assert all(f[0] == 2 * 2**20 for f in files)                                   # 파일 크기 = 용량/32 로 바뀐다 (재시작 없이)
    finally:
        run(c, "SET GLOBAL innodb_redo_log_capacity = 134217728")
        wait_for(lambda: status(c, "Innodb_redo_log_capacity_resized") == 134217728, timeout=30)


def test_doublewrite_file_holds_recently_flushed_page_and_innochecksum_detects_corruption(c, db):
    dblwr = [n for n in docker_exec("ls", DATADIR).stdout.split() if n.endswith(".dblwr")]
    assert dblwr == ["#ib_16384_0.dblwr", "#ib_16384_1.dblwr"]                          # 페이지 크기별 파일 2개 (배치 flush 용 / 단일 페이지 flush 용)
    run(c, "CREATE TABLE dw (id INT PRIMARY KEY AUTO_INCREMENT, s VARCHAR(100))")
    found = False
    for _ in range(3):                                                                 # page cleaner 의 배치 flush 가 먼저 가져가 슬롯이 덮이면 한 번 더
        wait_for(lambda: status(c, "Innodb_buffer_pool_pages_dirty") == 0, timeout=60)
        marker = "DBLWR-" + uuid.uuid4().hex
        run(c, "INSERT INTO dw (s) VALUES (%s)", (marker,))
        run(c, "FLUSH TABLES dw FOR EXPORT")                                           # 더티 페이지를 디스크로: doublewrite 영역 → .ibd 순서
        try:
            assert marker.encode() in read_file(f"{DATADIR}/{db}/dw.ibd")
            found = any(marker.encode() in read_file(f"{DATADIR}/{n}") for n in dblwr)  # 방금 쓴 페이지 사본이 doublewrite 파일에 남아 있다
            if found:
                out = docker_exec("sh", "-c", f"cp {DATADIR}/{db}/dw.ibd /tmp/chk.ibd && innochecksum /tmp/chk.ibd", check=False)
                assert out.returncode == 0
                out = docker_exec("sh", "-c", "printf 'ZZZZ' | dd of=/tmp/chk.ibd bs=1 seek=$((16384*4+100)) conv=notrunc 2>/dev/null && innochecksum /tmp/chk.ibd", check=False)
                assert out.returncode == 1 and "Fail: page 4 invalid" in out.stderr      # 페이지 본문 4바이트만 바꿔도 체크섬 불일치
                break
        finally:
            run(c, "UNLOCK TABLES")
    assert found
    assert status(c, "Innodb_dblwr_pages_written") > 0


def test_group_commit_syncs_binlog_once_per_group(c, db):
    try:
        run(c, "SET GLOBAL binlog_group_commit_sync_delay = 50000")                   # 50ms 기다려 그룹을 키운다
        s0 = binlog_syncs(c)

        def w():
            cc = connect(db)
            for _ in range(10):
                run(cc, "INSERT INTO t (s) VALUES ('group')")
            cc.close()
        ths = [threading.Thread(target=w) for _ in range(8)]
        for th in ths:
            th.start()
        for th in ths:
            th.join()
        grouped = binlog_syncs(c) - s0                                                 # 80 커밋이 fsync 몇 번으로 끝났나
        run(c, "SET GLOBAL binlog_group_commit_sync_delay = 0")
        s0 = binlog_syncs(c)
        for _ in range(20):
            run(c, "INSERT INTO t (s) VALUES ('single')")
        sequential = binlog_syncs(c) - s0
        assert sequential == 20                                                        # 혼자 커밋하면 커밋마다 fsync
        assert grouped <= 20                                                           # 8 스레드 × 10 커밋이 20 번 이하 (관찰 10)
    finally:
        run(c, "SET GLOBAL binlog_group_commit_sync_delay = 0")


def test_kill9_keeps_committed_rolls_back_uncommitted_and_commits_prepared_from_binlog(c, db):
    run(c, "UPDATE big SET v = 0")
    u = connect(db, autocommit=False)
    run(u, "UPDATE big SET v = 1")                                                     # 커밋 안 한 50000 행
    assert q1(u, "SELECT count(*) FROM big WHERE v = 1") == 50000
    th, w = start_writer(db, "k1")
    time.sleep(1.5)
    ts = now_ts()
    crash()
    th.join(10)
    ok = w["ok"]
    assert ok > 100 and isinstance(w.get("error"), errors.Error)
    c = connect(db)
    n = q1(c, "SELECT count(*) FROM t WHERE s = 'k1'")
    assert n in (ok, ok + 1)                                                           # OK 받은 커밋은 전부 있고, 응답 못 받은 마지막 하나는 binlog 에 있으면 커밋
    assert q1(c, "SELECT count(*) FROM big WHERE v = 1") == 0                          # 미커밋 트랜잭션은 undo 로 되돌아갔다
    log = logs_since(ts)
    assert "Starting crash recovery" in log and re.search(r"Applying a batch of \d+ redo log records", log)
    assert re.search(r"does not match the log sequence number \d+ in the redo log files", log)   # ibdata1 의 LSN ≠ 체크포인트 → 비정상 종료 판정
    assert re.search(r"Rolling back trx with id \d+, 50000 rows to undo", log)
    assert "Recovering after a crash using binlog" in log and "XA crash recovery finished" in log
    if n == ok + 1:
        assert "Successfully committed 1 internal transaction(s)" in log               # prepared 상태로 남은 내부 XA 를 binlog 기준으로 커밋
        assert re.search(r"Transaction \d+ was in the XA prepared state", log)
    assert replica_count(db, "k1", n) == n
    u.close()


@pytest.mark.parametrize("mode", [2, 0])
def test_kill9_with_flush_2_or_0_loses_nothing_when_os_survives(c, db, mode):
    run(c, f"SET GLOBAL innodb_flush_log_at_trx_commit = {mode}")
    try:
        th, w = start_writer(db, f"m{mode}")
        time.sleep(1.5)
        crash()
        th.join(10)
        ok = w["ok"]
        c = connect(db)
        n = q1(c, "SELECT count(*) FROM t WHERE s = %s", (f"m{mode}",))
        assert ok > 100 and n >= ok - 3                                                # log writer 스레드가 OS 페이지 캐시에 바로 써 두므로 프로세스 crash 로는 거의 안 잃는다 (관찰 0~1건)
        assert q1(c, "SELECT @@global.innodb_flush_log_at_trx_commit") == 1            # SET GLOBAL 은 재시작으로 사라진다
    finally:
        connect().cmd_query("SET GLOBAL innodb_flush_log_at_trx_commit = 1")


def test_flush_0_without_log_writer_threads_loses_commits_while_binlog_and_replica_keep_them(c, db):
    run(c, "SET GLOBAL innodb_flush_log_at_trx_commit = 0")
    run(c, "SET GLOBAL innodb_log_writer_threads = OFF")                               # 사용자 스레드가 직접 쓰는 모드 → 0 이면 1초에 한 번만 디스크로
    th, w = start_writer(db, "lost")
    time.sleep(1.5)
    crash()
    th.join(10)
    ok = w["ok"]
    c = connect(db)
    n = q1(c, "SELECT count(*) FROM t WHERE s = 'lost'")
    assert ok > 100 and n < ok                                                         # InnoDB 는 마지막 1초 분을 잃었다
    assert q1(c, "SELECT @@innodb_log_writer_threads") == "ON"                        # SET GLOBAL 은 재시작으로 사라진다
    on_replica = replica_count(db, "lost", ok)
    assert on_replica >= ok > n                                                        # binlog 는 sync_binlog=1 로 다 남았고 레플리카는 그걸 적용했다 → 조용한 분기
    primary_gtids = q1(c, "SELECT @@gtid_executed")
    rc = connect(port=REPLICA_PORT)
    assert q1(rc, "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, 30)", (primary_gtids,)) == 0   # 레플리카가 primary 의 GTID 를 다 적용할 때까지 (재접속 2초)
    assert q1(rc, "SELECT GTID_SUBSET(%s, @@gtid_executed)", (primary_gtids,)) == 1     # GTID 집합은 같아 보인다
    rc.close()
    assert q1(c, "SELECT GTID_SUBSET(@@gtid_executed, %s)", (primary_gtids,)) == 1
    # 후유증: primary 의 AUTO_INCREMENT 카운터(redo 로 영속) 도 되감길 수 있어(세 번 중 두 번 관찰) 레플리카에 이미 있는 id 를 다시 쓰면
    # 다음 INSERT 가 레플리카에서 1062 로 applier 를 멈춘다. 카운터가 앞서 있어도 행은 이미 갈라져 있다.
    run(c, "TRUNCATE TABLE t")                                                         # 양쪽을 비우고 카운터를 맞춰 분기를 끝낸다 (TRUNCATE 는 복제된다)
    r = connect(db, port=REPLICA_PORT)
    wait_for(lambda: q1(r, "SELECT count(*) FROM t") == 0, timeout=30, what="truncate replicated")
    r.close()


def test_clean_shutdown_vs_fast_shutdown_2(c, db):
    run(c, "INSERT INTO t (s) VALUES ('clean')")
    ts = now_ts()
    took = stop_start()                                                                # 버퍼 풀 덤프 + 더티 페이지 flush: 4~12초 (compose 기본 유예 10초를 넘기면 SIGKILL)
    log = logs_since(ts)
    done = int(re.search(r"Shutdown completed; log sequence number (\d+)", log).group(1))
    started = int(re.search(r"started; log sequence number (\d+)", log).group(1))
    assert started - done < 1000 and "Starting crash recovery" not in log               # 정상 종료면 redo 적용 없이 LSN 이 이어진다
    assert "Dumping buffer pool(s)" in log and "Loading buffer pool(s)" in log
    assert "No attempts to commit, rollback or prepare any transactions" in log
    c = connect(db)
    run(c, "SET GLOBAL innodb_fast_shutdown = 2")                                      # redo 만 flush, 버퍼 풀은 안 쓴다 (crash 와 같되 안전)
    run(c, "INSERT INTO t (s) VALUES ('fs2')")
    ts = now_ts()
    stop_start()
    log = logs_since(ts)
    assert "very fast shutdown without flushing the InnoDB buffer pool" in log
    assert "Starting crash recovery" in log and re.search(r"Applying a batch of [1-9]\d* redo log records", log)
    c = connect(db)
    assert q1(c, "SELECT count(*) FROM t WHERE s IN ('clean', 'fs2')") == 2
    assert q1(c, "SELECT @@innodb_fast_shutdown") == 1


def test_force_recovery_blocks_dml_but_not_ddl(c, db):
    run(c, "SET PERSIST_ONLY innodb_force_recovery = 1")
    try:
        ts = now_ts()
        stop_start()
        c = connect(db)
        assert q1(c, "SELECT @@innodb_force_recovery") == 1
        assert "!!! innodb_force_recovery is set to 1 !!!" in logs_since(ts)
        with pytest.raises(errors.DatabaseError, match="1881.*Operation not allowed when innodb_force_recovery > 0"):
            run(c, "INSERT INTO t (s) VALUES ('fr')")
        assert q1(c, "SELECT count(*) FROM t WHERE s = 'clean'") == 1                   # 읽기는 된다
        run(c, "CREATE TABLE salvage (a INT)")                                         # DDL 은 막지 않는다 (DROP TABLE 로 손상 테이블을 치우는 용도)
        run(c, "DROP TABLE salvage")
    finally:
        connect().cmd_query("RESET PERSIST IF EXISTS innodb_force_recovery")
        stop_start()
    assert q1(connect(), "SELECT @@innodb_force_recovery") == 0
