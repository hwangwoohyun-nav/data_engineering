"""notes/03-locking.md 의 증거. 격리 수준별 현상, performance_schema.data_locks 로 보는 InnoDB 잠금(record/gap/next-key/insert intention),
RC 의 gap lock 없음, 인덱스 없는 UPDATE 의 전체 잠금, 데드락 검출, lock wait timeout 은 문장만 롤백, NOWAIT/SKIP LOCKED, 메타데이터 락, AUTO-INC 락."""
import re
import threading
import time

import pytest
from mysql.connector import errors

from conftest import connect, q, q1, rows, run, status, var, wait_for


def locks(conn, thread_conn, table=None):
    """그 연결(스레드) 이 쥔 InnoDB 잠금: (index, lock_type, lock_mode, status, data) 목록."""
    sql = """SELECT INDEX_NAME, LOCK_TYPE, LOCK_MODE, LOCK_STATUS, LOCK_DATA FROM performance_schema.data_locks
             WHERE THREAD_ID = (SELECT THREAD_ID FROM performance_schema.threads WHERE PROCESSLIST_ID = %s)"""
    params = [thread_conn.connection_id]
    if table:
        sql += " AND OBJECT_NAME = %s"
        params.append(table)
    return sorted(((r[0], r[1], r[2], r[3], r[4]) for r in q(conn, sql, params)), key=lambda l: tuple(str(x) for x in l))


def rec_locks(conn, c, table=None):
    return [l for l in locks(conn, c, table) if l[1] == "RECORD"]


def in_thread(fn):
    """다른 스레드에서 fn 을 실행하고 (결과 또는 예외, 걸린 시간) 을 돌려주는 핸들."""
    out = {}
    def target():
        t0 = time.perf_counter()
        try:
            out["result"] = fn()
        except Exception as e:  # noqa: BLE001
            out["error"] = e
        out["elapsed"] = time.perf_counter() - t0
    th = threading.Thread(target=target, daemon=True)
    th.start()
    return th, out




@pytest.fixture(scope="module", autouse=True)
def table(conn):
    run(conn, "CREATE TABLE t (id INT PRIMARY KEY, k INT NOT NULL, v INT NOT NULL, INDEX (k))")
    run(conn, "INSERT INTO t VALUES (10, 10, 0), (20, 20, 0), (30, 30, 0), (40, 40, 0)")
    run(conn, "CREATE TABLE ph (id INT PRIMARY KEY, v INT NOT NULL)")
    run(conn, "INSERT INTO ph VALUES (10, 0), (20, 0), (30, 0), (40, 0)")
    run(conn, "CREATE TABLE noidx (a INT NOT NULL, b INT NOT NULL)")
    run(conn, "INSERT INTO noidx VALUES (1, 0), (2, 0), (3, 0), (4, 0)")


def test_defaults(conn):
    assert var(conn, "innodb_lock_wait_timeout") == 50 and var(conn, "lock_wait_timeout") == 31536000
    assert var(conn, "innodb_deadlock_detect", "GLOBAL") == 1 and var(conn, "innodb_autoinc_lock_mode", "GLOBAL") == 2
    assert var(conn, "innodb_print_all_deadlocks", "GLOBAL") == 1


# ---- 격리 수준별 현상 ----

def test_read_committed_non_repeatable_read_and_rr_phantom_only_for_locking_reads(db):
    a, b = connect(db, autocommit=False), connect(db)
    try:
        run(a, "SET SESSION transaction_isolation = 'READ-COMMITTED'")
        assert q1(a, "SELECT v FROM ph WHERE id = 10") == 0
        run(b, "UPDATE ph SET v = 1 WHERE id = 10")
        assert q1(a, "SELECT v FROM ph WHERE id = 10") == 1                         # RC: non-repeatable read
        a.commit()
        run(a, "SET SESSION transaction_isolation = 'REPEATABLE-READ'")
        assert q1(a, "SELECT count(*) FROM ph WHERE id BETWEEN 10 AND 40") == 4
        run(b, "INSERT INTO ph VALUES (25, 0)")
        assert q1(a, "SELECT count(*) FROM ph WHERE id BETWEEN 10 AND 40") == 4     # RR consistent read: 팬텀 없음
        assert q1(a, "SELECT count(*) FROM ph WHERE id BETWEEN 10 AND 40 FOR SHARE") == 5   # 잠금 읽기는 최신 → "반쯤 팬텀"
        assert q1(a, "SELECT count(*) FROM ph WHERE id BETWEEN 10 AND 40") == 4     # 그래도 consistent read 는 여전히 옛 뷰
        cur = run(a, "UPDATE ph SET v = v + 1 WHERE id BETWEEN 10 AND 40")
        assert cur.rowcount == 5                                                    # UPDATE 는 최신 행(25 포함) 을 건드린다
        assert q1(a, "SELECT count(*) FROM ph WHERE id BETWEEN 10 AND 40 AND v > 0") == 5   # 자기가 고친 행은 보인다 (25 가 나타남)
        a.rollback()
    finally:
        a.close(); b.close()


def test_deleted_rows_stay_lockable_until_purged(conn, db):
    a = connect(db, autocommit=False)
    try:
        run(conn, "INSERT INTO ph VALUES (35, 0)")
        run(conn, "DELETE FROM ph WHERE id = 35")                                   # delete-mark 만 됐고 purge 전
        q(a, "SELECT * FROM ph WHERE id > 30 FOR UPDATE")
        data = [l[4] for l in rec_locks(conn, a, "ph")]
        assert "35" in data                                                         # 지운 행의 레코드에도 next-key 잠금이 걸린다
        a.rollback()
        wait_for(lambda: (q(a, "SELECT * FROM ph WHERE id > 30 FOR UPDATE"), "35" not in [l[4] for l in rec_locks(conn, a, "ph")], a.rollback())[1], timeout=30, what="purge")
    finally:
        a.close()


def test_serializable_turns_plain_select_into_locking_read(conn, db):
    a = connect(db, autocommit=False)
    try:
        run(a, "SET SESSION transaction_isolation = 'SERIALIZABLE'")
        q(a, "SELECT * FROM t WHERE id = 10")
        assert [l[2] for l in rec_locks(conn, a, "t")] == ["S,REC_NOT_GAP"]          # SELECT 가 FOR SHARE 처럼 S 잠금
        a.rollback()
        run(a, "SET SESSION transaction_isolation = 'REPEATABLE-READ'")
        q(a, "SELECT * FROM t WHERE id = 10")
        assert rec_locks(conn, a, "t") == []                                         # RR 의 consistent read 는 잠금 없음
        a.rollback()
    finally:
        a.close()


# ---- data_locks 로 보는 잠금 종류 ----

def test_unique_equality_takes_record_lock_only(conn, db):
    a = connect(db, autocommit=False)
    try:
        q(a, "SELECT * FROM t WHERE id = 20 FOR UPDATE")
        ls = locks(conn, a, "t")
        assert ("PRIMARY", "RECORD", "X,REC_NOT_GAP", "GRANTED", "20") in ls          # 유니크 인덱스 등가 → gap 없는 레코드 잠금
        assert [l for l in ls if l[1] == "TABLE"] == [(None, "TABLE", "IX", "GRANTED", None)]   # 테이블엔 intention lock
        assert all(l[2] == "X,REC_NOT_GAP" for l in ls if l[1] == "RECORD")        # gap 잠금 없음 (다른 세션이 19/21 을 넣을 수 있다)
        a.rollback()
    finally:
        a.close()


def test_range_takes_next_key_locks_including_supremum(conn, db):
    a = connect(db, autocommit=False)
    try:
        q(a, "SELECT * FROM t WHERE id > 20 FOR UPDATE")
        ls = rec_locks(conn, a, "t")
        assert [(l[2], l[4]) for l in ls] == [("X", "30"), ("X", "40"), ("X", "supremum pseudo-record")]   # next-key(레코드+앞 gap) + 끝 gap
        b = connect(db)
        try:
            with pytest.raises(errors.DatabaseError, match="1205.*Lock wait timeout"):
                run(b, "SET SESSION innodb_lock_wait_timeout = 1"); run(b, "INSERT INTO t VALUES (35, 35, 0)")    # gap 안 삽입 차단
            with pytest.raises(errors.DatabaseError, match="1205"):
                run(b, "INSERT INTO t VALUES (99, 99, 0)")                            # supremum gap (40 뒤 무한대) 도 차단
            with pytest.raises(errors.DatabaseError, match="1205"):
                run(b, "INSERT INTO t VALUES (25, 25, 0)")                            # (20, 30) gap 은 30 의 next-key 에 포함
            run(b, "INSERT INTO t VALUES (15, 15, 0)")                                # (10, 20) gap 은 자유
            run(b, "DELETE FROM t WHERE id = 15")
            waiting = locks(conn, b, "t")
            assert waiting == []
        finally:
            b.close()
        a.rollback()
    finally:
        a.close()


def test_non_unique_equality_takes_next_key_plus_gap_after(conn, db):
    a = connect(db, autocommit=False)
    try:
        q(a, "SELECT * FROM t WHERE k = 20 FOR UPDATE")
        ls = rec_locks(conn, a, "t")
        by_idx = {}
        for l in ls:
            by_idx.setdefault(l[0], []).append((l[2], l[4]))
        assert by_idx["k"] == [("X", "20, 20"), ("X,GAP", "30, 30")]                  # k=20 next-key + 다음 레코드 앞 gap
        assert by_idx["PRIMARY"] == [("X,REC_NOT_GAP", "20")]                        # 찾은 행의 클러스터드 인덱스는 레코드 잠금
        a.rollback()
    finally:
        a.close()


def test_read_committed_has_no_gap_locks(conn, db):
    a = connect(db, autocommit=False)
    try:
        run(a, "SET SESSION transaction_isolation = 'READ-COMMITTED'")
        q(a, "SELECT * FROM t WHERE id > 20 FOR UPDATE")
        assert [(l[2], l[4]) for l in rec_locks(conn, a, "t")] == [("X,REC_NOT_GAP", "30"), ("X,REC_NOT_GAP", "40")]
        b = connect(db)
        try:
            run(b, "INSERT INTO t VALUES (35, 35, 0)")                                # gap 이 안 잠겨 끼어든다 (팬텀 가능)
            run(b, "DELETE FROM t WHERE id = 35")
        finally:
            b.close()
        a.rollback()
    finally:
        a.close()


def test_update_without_index_locks_every_row(conn, db):
    a = connect(db, autocommit=False)
    try:
        run(a, "UPDATE noidx SET b = 1 WHERE a = 2")                                # 인덱스가 없어 풀스캔 → 훑은 모든 행(+gap) 을 잠근다
        ls = rec_locks(conn, a, "noidx")
        assert len(ls) == 5 and all(l[2] == "X" for l in ls) and ls[0][0] == "GEN_CLUST_INDEX"   # 4 행 + supremum
        b = connect(db)
        try:
            run(b, "SET SESSION innodb_lock_wait_timeout = 1")
            with pytest.raises(errors.DatabaseError, match="1205"):
                run(b, "UPDATE noidx SET b = 2 WHERE a = 4")                          # 다른 행인데도 막힌다
        finally:
            b.close()
        a.rollback()
        # RC 에선 조건에 안 맞는 행의 잠금을 바로 푼다 (semi-consistent read)
        run(a, "SET SESSION transaction_isolation = 'READ-COMMITTED'")
        run(a, "UPDATE noidx SET b = 1 WHERE a = 2")
        ls = rec_locks(conn, a, "noidx")
        assert len(ls) == 1 and ls[0][2] == "X,REC_NOT_GAP"
        a.rollback()
    finally:
        a.close()


def test_insert_intention_lock_waits_on_gap(conn, db):
    a, b = connect(db, autocommit=False), connect(db, autocommit=False)
    try:
        q(a, "SELECT * FROM t WHERE id > 20 FOR UPDATE")
        run(b, "SET SESSION innodb_lock_wait_timeout = 5")
        th, out = in_thread(lambda: run(b, "INSERT INTO t VALUES (35, 35, 0)"))
        wait_for(lambda: any(l[3] == "WAITING" for l in locks(conn, b, "t")), timeout=5)
        w = [l for l in locks(conn, b, "t") if l[3] == "WAITING"]
        assert [(l[2], l[4]) for l in w] == [("X,GAP,INSERT_INTENTION", "40")]       # 40 앞 gap 에 삽입 의도 잠금을 기다린다
        lw = rows(conn, "SELECT * FROM sys.innodb_lock_waits")[0]
        assert lw["waiting_pid"] == b.connection_id and lw["blocking_pid"] == a.connection_id
        assert lw["locked_type"] == "RECORD" and "INSERT" in lw["waiting_query"]
        a.rollback()                                                                 # 놓아주면 INSERT 가 진행
        th.join(10)
        assert "error" not in out and out["elapsed"] < 5
        b.rollback()
    finally:
        a.rollback(); th.join(10)                                                    # 스레드가 쓰는 연결을 먼저 끝내고 닫는다 (C 확장은 동시 사용에 segfault)
        a.close(); b.close()


# ---- 데드락, 타임아웃 ----

def test_deadlock_is_detected_and_smaller_transaction_rolled_back(conn, db):
    a, b = connect(db, autocommit=False), connect(db, autocommit=False)
    th = None
    try:
        before = q1(conn, "SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME = 'lock_deadlocks'")
        run(a, "UPDATE t SET v = 1 WHERE id = 10")                                   # a: 1 행
        run(b, "UPDATE t SET v = 1 WHERE id = 20")
        run(b, "UPDATE t SET v = 1 WHERE id = 30")                                   # b: 2 행 (undo 가 더 많다)
        th, out = in_thread(lambda: run(a, "UPDATE t SET v = 1 WHERE id = 20"))      # a 가 b 를 기다린다
        wait_for(lambda: any(l[3] == "WAITING" for l in locks(conn, a, "t")), timeout=5)
        run(b, "UPDATE t SET v = 1 WHERE id = 10")                                   # b 가 a 를 기다림 → 사이클 → 즉시 검출, 작은 쪽(a) 이 희생자
        th.join(10)
        assert isinstance(out.get("error"), errors.DatabaseError) and out["error"].errno == 1213
        assert "Deadlock found when trying to get lock" in str(out["error"])
        assert out["elapsed"] < 5                                                    # 타임아웃(50초) 이 아니라 검출기가 바로 끊었다
        # 희생자는 트랜잭션 전체가 롤백된다: a 가 먼저 고친 10 도 원복 → b 의 UPDATE 10 이 진행했다
        assert rec_locks(conn, a, "t") == []
        assert sorted(l[4] for l in rec_locks(conn, b, "t")) == ["10", "20", "30"]
        b.commit()
        assert sorted(r[0] for r in q(conn, "SELECT id FROM t WHERE v = 1")) == [10, 20, 30]
        assert q1(conn, "SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME = 'lock_deadlocks'") == before + 1   # (SHOW STATUS 엔 데드락 카운터가 없다)
        st = q(conn, "SHOW ENGINE INNODB STATUS")[0][2]
        section = st.split("LATEST DETECTED DEADLOCK")[1].split("TRANSACTIONS")[0]
        assert "WE ROLL BACK TRANSACTION (1)" in section or "WE ROLL BACK TRANSACTION (2)" in section
        assert re.search(r"undo log entries 1", section) and re.search(r"undo log entries 2", section)   # 두 트랜잭션의 크기가 적혀 있다
        run(conn, "UPDATE t SET v = 0")
    finally:
        if th:
            th.join(10)
        a.close(); b.close()


def test_lock_wait_timeout_rolls_back_only_the_statement(conn, db):
    a, b = connect(db, autocommit=False), connect(db, autocommit=False)
    try:
        run(a, "UPDATE t SET v = 1 WHERE id = 10")
        run(b, "SET SESSION innodb_lock_wait_timeout = 1")
        run(b, "UPDATE t SET v = 2 WHERE id = 20")                                   # b 의 첫 작업
        t0 = time.perf_counter()
        with pytest.raises(errors.DatabaseError, match="1205.*Lock wait timeout exceeded; try restarting transaction"):
            run(b, "UPDATE t SET v = 2 WHERE id = 10")
        assert 0.9 < time.perf_counter() - t0 < 3
        assert q1(b, "SELECT v FROM t WHERE id = 20") == 2                          # b 의 트랜잭션은 살아 있고 첫 작업도 남아 있다 (문장만 롤백)
        assert [l[4] for l in rec_locks(conn, b, "t")] == ["20"]                     # 20 의 잠금도 그대로
        b.commit()
        assert q1(conn, "SELECT v FROM t WHERE id = 20") == 2
        a.rollback()
        run(conn, "UPDATE t SET v = 0")
        # innodb_rollback_on_timeout=ON 이면 트랜잭션 전체 롤백 (읽기 전용 전역 변수)
        assert var(conn, "innodb_rollback_on_timeout", "GLOBAL") == 0
    finally:
        a.close(); b.close()


def test_nowait_and_skip_locked(conn, db):
    a, b = connect(db, autocommit=False), connect(db, autocommit=False)
    try:
        q(a, "SELECT * FROM t WHERE id IN (10, 20) FOR UPDATE")
        with pytest.raises(errors.DatabaseError, match="3572.*NOWAIT is set"):
            q(b, "SELECT * FROM t WHERE id = 10 FOR UPDATE NOWAIT")                   # 기다리지 않고 바로 실패
        assert [r[0] for r in q(b, "SELECT id FROM t ORDER BY id LIMIT 2 FOR UPDATE SKIP LOCKED")] == [30, 40]   # 잠긴 행은 건너뛴다 (큐 패턴)
        assert [l[4] for l in rec_locks(conn, b, "t") if l[0] == "PRIMARY"] == ["30", "40"]
        b.rollback(); a.rollback()
    finally:
        a.close(); b.close()


# ---- 메타데이터 락 ----

def test_open_transaction_blocks_ddl_which_blocks_later_selects(conn, db):
    reader, ddl, later = connect(db, autocommit=False), connect(db), connect(db)
    try:
        q(reader, "SELECT count(*) FROM t")                                          # 트랜잭션이 끝날 때까지 SHARED_READ MDL 을 쥔다
        mdl = rows(conn, "SELECT LOCK_TYPE, LOCK_STATUS FROM performance_schema.metadata_locks WHERE OBJECT_TYPE = 'TABLE' AND OBJECT_SCHEMA = %s AND OBJECT_NAME = 't' AND OWNER_THREAD_ID = (SELECT THREAD_ID FROM performance_schema.threads WHERE PROCESSLIST_ID = %s)", (db, reader.connection_id))
        assert mdl == [{"LOCK_TYPE": "SHARED_READ", "LOCK_STATUS": "GRANTED"}]
        run(ddl, "SET SESSION lock_wait_timeout = 5")
        th, out = in_thread(lambda: run(ddl, "ALTER TABLE t ADD COLUMN extra INT"))   # 온라인 DDL 이어도 시작/끝에 EXCLUSIVE MDL 이 필요
        wait_for(lambda: q1(conn, "SELECT count(*) FROM performance_schema.metadata_locks WHERE OBJECT_NAME = 't' AND LOCK_STATUS = 'PENDING'") >= 1, timeout=5)
        pending = {r[0] for r in q(conn, "SELECT LOCK_TYPE FROM performance_schema.metadata_locks WHERE OBJECT_NAME = 't' AND LOCK_STATUS = 'PENDING'")}
        assert "EXCLUSIVE" in pending
        assert q1(conn, "SELECT STATE FROM performance_schema.processlist WHERE ID = %s", (ddl.connection_id,)) == "Waiting for table metadata lock"
        run(later, "SET SESSION lock_wait_timeout = 1")
        with pytest.raises(errors.DatabaseError, match="1205.*Lock wait timeout"):
            q(later, "SELECT count(*) FROM t")                                        # 뒤에 온 평범한 SELECT 도 DDL 뒤에 줄을 선다 (서비스 정지의 원인)
        reader.commit()                                                              # reader 가 끝나면 DDL 이 진행하고 줄이 풀린다
        th.join(15)
        assert "error" not in out, out.get("error")
        assert q1(later, "SELECT count(*) FROM t") == 4
    finally:
        reader.rollback(); th.join(15)
        reader.close(); ddl.close(); later.close()
        run(conn, "ALTER TABLE t DROP COLUMN extra")


def test_lock_tables_and_autoinc(conn, db):
    run(conn, "CREATE TABLE ai (id INT PRIMARY KEY AUTO_INCREMENT, v INT)")
    a, b = connect(db, autocommit=False), connect(db, autocommit=False)
    try:
        run(a, "INSERT INTO ai (v) VALUES (1)")                                      # 단순 INSERT: AUTO-INC 뮤텍스만 잠깐 (lock_mode=2 interleaved)
        run(b, "INSERT INTO ai (v) VALUES (2)")                                      # a 가 커밋 전이어도 안 막힌다
        assert [l[2] for l in locks(conn, a, "ai") if l[1] == "TABLE"] == ["IX"]     # AUTO-INC 테이블 잠금이 남아 있지 않다
        a.rollback(); b.commit()
        assert q(conn, "SELECT id, v FROM ai") == [(2, 2)]                           # 롤백한 1 은 소비됐다 (틈)
        assert q1(conn, "SELECT AUTO_INCREMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'ai'", (db,)) in (3, None)
        # LOCK TABLES 는 MDL + 테이블 잠금: 다른 세션의 쓰기가 막힌다
        run(a, "LOCK TABLES ai READ")
        run(b, "SET SESSION lock_wait_timeout = 1")
        with pytest.raises(errors.DatabaseError, match="1205"):
            run(b, "INSERT INTO ai (v) VALUES (3)")
        run(a, "UNLOCK TABLES")
    finally:
        a.close(); b.close()
