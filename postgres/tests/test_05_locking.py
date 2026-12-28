"""notes/05-locking.md 의 증거. 격리 수준별 이상 현상, 행/테이블 잠금과 큐, 데드락, 타임아웃, advisory lock, 2PC 를 두 세션으로 재현한다."""
import threading
import time

import psycopg
import pytest

from conftest import connect, q, q1, rows, run, wait_for


@pytest.fixture(scope="module", autouse=True)
def setup(conn):
    run(conn, "CREATE EXTENSION pgrowlocks")
    run(conn, "CREATE TABLE acct (id int PRIMARY KEY, bal int)")
    run(conn, "INSERT INTO acct VALUES (1, 100), (2, 100), (3, 100)")


def tx(db, level=None):
    c = connect(db, autocommit=False)
    if level:
        run(c, f"SET TRANSACTION ISOLATION LEVEL {level}")
    return c


def in_thread(fn):
    """fn() 을 스레드로 돌리고 (thread, result dict) 를 돌려준다. 예외는 result['error']."""
    res = {}
    def go():
        try:
            res["value"] = fn()
        except Exception as e:                                                            # noqa: BLE001
            res["error"] = e
    t = threading.Thread(target=go); t.start()
    return t, res


def wait_blocked(watch, pid):
    """pid 가 잠금 대기에 들어갈 때까지 기다린다."""
    return wait_for(lambda: q1(watch, "SELECT wait_event_type = 'Lock' FROM pg_stat_activity WHERE pid = %s", (pid,)), timeout=10, what="lock wait")


def pid(c):
    return q1(c, "SELECT pg_backend_pid()")


# ---- 격리 수준별 이상 현상 ----

def test_read_committed_lost_update_vs_reevaluation(db, conn):
    a, b = tx(db), tx(db)
    try:
        va = q1(a, "SELECT bal FROM acct WHERE id = 1"); vb = q1(b, "SELECT bal FROM acct WHERE id = 1")
        run(a, "UPDATE acct SET bal = %s WHERE id = 1", (va + 10,)); a.commit()
        run(b, "UPDATE acct SET bal = %s WHERE id = 1", (vb + 10,)); b.commit()             # 읽은 값 기준 → a 의 +10 이 사라진다
        assert q1(conn, "SELECT bal FROM acct WHERE id = 1") == 110                          # lost update
        run(a, "UPDATE acct SET bal = bal + 10 WHERE id = 1")
        pb = pid(b)                                                                            # 스레드가 쓰는 연결의 pid 는 미리 (psycopg 연결은 동시에 못 쓴다)
        t, res = in_thread(lambda: (run(b, "UPDATE acct SET bal = bal + 10 WHERE id = 1"), b.commit()))
        wait_blocked(conn, pb)                                                                 # b 는 a 의 행 잠금을 기다린다
        a.commit(); t.join()
        assert q1(conn, "SELECT bal FROM acct WHERE id = 1") == 130                          # RC 는 잠금이 풀린 뒤 최신 버전으로 WHERE/SET 을 다시 평가
    finally:
        a.close(); b.close()


def test_repeatable_read_update_conflict_is_serialization_failure(db, conn):
    a, b = tx(db, "REPEATABLE READ"), tx(db, "REPEATABLE READ")
    try:
        assert q1(a, "SELECT bal FROM acct WHERE id = 2") == 100 and q1(b, "SELECT bal FROM acct WHERE id = 2") == 100   # 스냅샷 확보
        run(a, "UPDATE acct SET bal = bal + 1 WHERE id = 2")
        pb = pid(b)
        t, res = in_thread(lambda: run(b, "UPDATE acct SET bal = bal + 1 WHERE id = 2"))
        wait_blocked(conn, pb)
        a.commit(); t.join()
        assert isinstance(res["error"], psycopg.errors.SerializationFailure)                  # 40001: 스냅샷 이후 남이 바꾼 행은 못 고친다
        assert res["error"].sqlstate == "40001" and "could not serialize access due to concurrent update" in str(res["error"])
        b.rollback()
        run(b, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        run(b, "UPDATE acct SET bal = bal + 1 WHERE id = 2"); b.commit()                      # 재시도(새 스냅샷) 는 성공
        assert q1(conn, "SELECT bal FROM acct WHERE id = 2") == 102
        a2, b2 = tx(db, "REPEATABLE READ"), tx(db, "REPEATABLE READ")
        q(a2, "SELECT 1"); q(b2, "SELECT 1")
        run(a2, "UPDATE acct SET bal = bal + 1 WHERE id = 2")
        pb2 = pid(b2)
        t, res = in_thread(lambda: run(b2, "UPDATE acct SET bal = bal + 1 WHERE id = 2"))
        wait_blocked(conn, pb2)
        a2.rollback(); t.join()
        assert "error" not in res                                                              # 먼저 간 쪽이 롤백하면 그냥 진행
        b2.commit(); a2.close(); b2.close()
        assert q1(conn, "SELECT bal FROM acct WHERE id = 2") == 103
    finally:
        a.close(); b.close()


def test_serializable_prevents_write_skew(db, conn):
    run(conn, "CREATE TABLE oncall (doc text, on_duty bool)")
    run(conn, "INSERT INTO oncall VALUES ('alice', true), ('bob', true)")                     # 규칙: 최소 1명은 당직
    for level, expect_fail in (("REPEATABLE READ", False), ("SERIALIZABLE", True)):
        run(conn, "UPDATE oncall SET on_duty = true")
        a, b = tx(db, level), tx(db, level)
        assert q1(a, "SELECT count(*) FROM oncall WHERE on_duty") == 2 and q1(b, "SELECT count(*) FROM oncall WHERE on_duty") == 2
        run(a, "UPDATE oncall SET on_duty = false WHERE doc = 'alice'")                        # 둘 다 "2명이니 나는 빠져도 된다"
        run(b, "UPDATE oncall SET on_duty = false WHERE doc = 'bob'")                          # 서로 다른 행이라 잠금 충돌은 없다
        a.commit()
        if expect_fail:
            with pytest.raises(psycopg.errors.SerializationFailure, match="could not serialize access due to read/write dependencies"):
                b.commit()                                                                     # SSI: 읽은 것(predicate) 이 a 의 쓰기와 충돌 → 커밋 때 40001
            b.rollback()
            assert q1(conn, "SELECT count(*) FROM oncall WHERE on_duty") == 1
        else:
            b.commit()
            assert q1(conn, "SELECT count(*) FROM oncall WHERE on_duty") == 0                  # RR 은 write skew 를 못 막는다
        a.close(); b.close()


# ---- 행 잠금 ----

def test_row_lock_modes_and_foreign_key_key_share(db, conn):
    run(conn, "CREATE TABLE parent (id int PRIMARY KEY, name text)")
    run(conn, "CREATE TABLE child (id serial PRIMARY KEY, parent_id int REFERENCES parent)")
    run(conn, "INSERT INTO parent VALUES (1, 'p')")
    a, b = tx(db), tx(db)
    try:
        run(a, "INSERT INTO child (parent_id) VALUES (1)")                                      # FK 검사는 부모 행에 FOR KEY SHARE
        assert q1(a, "SELECT modes FROM pgrowlocks('parent')") == ["For Key Share"]
        run(b, "UPDATE parent SET name = 'p2' WHERE id = 1")                                   # 비키 열 UPDATE = FOR NO KEY UPDATE: KEY SHARE 와 공존
        r = rows(conn, "SELECT locked_row::text, multi, modes FROM pgrowlocks('parent')")[0]
        assert r == {"locked_row": "(0,1)", "multi": True, "modes": ["For Key Share", "No Key Update"]}   # 잠금 주체가 둘이면 multixact (xmax 에 multixact id)
        assert rows(b, "SELECT locked_row::text, modes FROM pgrowlocks('parent')") == [{"locked_row": "(0,2)", "modes": ["For Key Share"]}]   # b 가 만든 새 버전에도 a 의 KEY SHARE 가 옮겨 간다
        pb = pid(b)
        t, res = in_thread(lambda: run(b, "DELETE FROM parent WHERE id = 1"))                   # DELETE 는 키를 없애므로 KEY SHARE 와 충돌 → 대기
        assert wait_blocked(conn, pb)
        a.commit(); t.join()
        assert isinstance(res["error"], psycopg.errors.ForeignKeyViolation)                    # 기다렸다가 자식이 생긴 걸 보고 FK 위반
        b.rollback()
        run(a, "SELECT * FROM acct WHERE id = 3 FOR SHARE"); run(b, "SELECT * FROM acct WHERE id = 3 FOR SHARE")   # SHARE 끼리는 공존
        assert q1(conn, "SELECT count(*) FROM pgrowlocks('acct') WHERE locked_row = '(0,3)'::tid OR 'Share' = ANY(modes)") >= 1
        t, res = in_thread(lambda: run(b, "SELECT * FROM acct WHERE id = 3 FOR UPDATE"))
        assert wait_blocked(conn, pb)                                                         # FOR UPDATE 는 남의 SHARE 를 기다린다
        a.rollback(); t.join(); b.rollback()
    finally:
        a.close(); b.close()


def test_nowait_and_skip_locked_queue_pattern(db, conn):
    run(conn, "CREATE TABLE jobs (id int PRIMARY KEY, state text DEFAULT 'todo')")
    run(conn, "INSERT INTO jobs SELECT i FROM generate_series(1, 5) i")
    w1, w2 = tx(db), tx(db)
    try:
        assert q(w1, "SELECT id FROM jobs WHERE state = 'todo' ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 2") == [(1,), (2,)]
        assert q(w2, "SELECT id FROM jobs WHERE state = 'todo' ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 2") == [(3,), (4,)]   # 잠긴 1,2 를 건너뛴다
        with pytest.raises(psycopg.errors.LockNotAvailable) as e:
            q(w2, "SELECT id FROM jobs WHERE id = 1 FOR UPDATE NOWAIT")                            # 기다리지 않고 55P03
        assert e.value.sqlstate == "55P03"
        w2.rollback()
        run(w2, "SET lock_timeout = '300ms'")
        t0 = time.monotonic()
        with pytest.raises(psycopg.errors.LockNotAvailable, match="canceling statement due to lock timeout"):
            q(w2, "SELECT id FROM jobs WHERE id = 1 FOR UPDATE")
        assert 0.25 < time.monotonic() - t0 < 2
    finally:
        w1.close(); w2.close()


# ---- 테이블 잠금과 큐 ----

def test_table_lock_modes_and_ddl_queue(db, conn):
    reader = tx(db)
    q(reader, "SELECT count(*) FROM acct")                                                      # ACCESS SHARE 를 트랜잭션 끝까지 쥔다
    assert q(conn, "SELECT mode, granted FROM pg_locks WHERE relation = 'acct'::regclass AND pid = %s", (pid(reader),)) == [("AccessShareLock", True)]
    ddl = connect(db); p_ddl, p_reader = pid(ddl), pid(reader)
    t_ddl, res_ddl = in_thread(lambda: run(ddl, "ALTER TABLE acct ADD COLUMN note text"))          # ACCESS EXCLUSIVE 는 ACCESS SHARE 와도 충돌 → 대기
    wait_blocked(conn, p_ddl)
    assert q1(conn, "SELECT granted FROM pg_locks WHERE relation = 'acct'::regclass AND pid = %s AND mode = 'AccessExclusiveLock'", (p_ddl,)) is False
    assert q1(conn, "SELECT pg_blocking_pids(%s)", (p_ddl,)) == [p_reader]
    late = connect(db); p_late = pid(late)
    t_late, res_late = in_thread(lambda: q1(late, "SELECT count(*) FROM acct"))                   # 새 SELECT 는 큐에 선 DDL 뒤에 선다 (잠금 큐)
    wait_blocked(conn, p_late)
    assert q1(conn, "SELECT pg_blocking_pids(%s)", (p_late,)) == [p_ddl]
    reader.commit()
    t_ddl.join(); t_late.join()
    assert "error" not in res_ddl and res_late["value"] == 3
    reader.close(); ddl.close(); late.close()
    modes = {r[0] for r in q(conn, "SELECT DISTINCT mode FROM pg_locks WHERE locktype = 'relation'")}
    assert modes <= {"AccessShareLock", "RowShareLock", "RowExclusiveLock", "ShareUpdateExclusiveLock", "ShareLock", "ShareRowExclusiveLock", "ExclusiveLock", "AccessExclusiveLock"}


def test_deadlock_detection(db, conn):
    a, b = tx(db), tx(db)
    try:
        run(a, "UPDATE acct SET bal = bal WHERE id = 1")
        run(b, "UPDATE acct SET bal = bal WHERE id = 2")
        pa = pid(a)
        t, res = in_thread(lambda: run(a, "UPDATE acct SET bal = bal WHERE id = 2"))              # a 는 b 를 기다리고
        wait_blocked(conn, pa)
        t0 = time.monotonic()
        try:
            run(b, "UPDATE acct SET bal = bal WHERE id = 1")                                         # b 는 a 를 기다리면 사이클
            err_b = None
        except psycopg.Error as e:
            err_b = e
        t.join()
        err_a = res.get("error")
        errs = [e for e in (err_a, err_b) if e is not None]
        assert len(errs) == 1 and isinstance(errs[0], psycopg.errors.DeadlockDetected) and errs[0].sqlstate == "40P01"   # 한쪽만 희생
        assert 0.9 < time.monotonic() - t0 < 5                                                      # deadlock_timeout 1s 뒤 검사
        assert "Process" in errs[0].diag.message_detail and "waits for ShareLock on transaction" in errs[0].diag.message_detail
    finally:
        a.close(); b.close()


def test_statement_and_idle_in_transaction_timeouts(db):
    c = tx(db)
    run(c, "SET statement_timeout = '200ms'")
    with pytest.raises(psycopg.errors.QueryCanceled) as e:
        q(c, "SELECT pg_sleep(2)")
    assert e.value.sqlstate == "57014"
    c.rollback()
    run(c, "SET idle_in_transaction_session_timeout = '300ms'")
    q(c, "SELECT 1")
    time.sleep(1)
    with pytest.raises(psycopg.errors.IdleInTransactionSessionTimeout) as e:
        q(c, "SELECT 1")                                                                           # 서버가 세션을 끊었다 (25P03)
    assert e.value.sqlstate == "25P03"
    assert c.closed or c.broken


# ---- advisory lock, 2PC ----

def test_advisory_locks(db):
    a, b = connect(db), tx(db)
    try:
        assert q1(a, "SELECT pg_try_advisory_lock(42)") is True
        assert q1(b, "SELECT pg_try_advisory_lock(42)") is False                                  # 세션 수준: 앱이 정의한 키로 상호 배제
        assert q1(b, "SELECT pg_try_advisory_lock(43)") is True
        assert q1(a, "SELECT pg_advisory_unlock(42)") is True
        assert q1(b, "SELECT pg_try_advisory_xact_lock(42)") is True                               # 트랜잭션 수준: 커밋/롤백 때 자동 해제
        assert q1(a, "SELECT pg_try_advisory_lock(42)") is False
        b.commit()
        assert q1(a, "SELECT pg_try_advisory_lock(42)") is True
        assert q1(a, "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()") == 1
        run(a, "SELECT pg_advisory_unlock_all()")
    finally:
        a.close(); b.close()


def test_two_phase_commit_survives_session(db, conn):
    c = tx(db)
    run(c, "INSERT INTO acct VALUES (99, 0)")
    run(c, "PREPARE TRANSACTION 'learn-2pc'")                                                       # 1단계: WAL 에 영구 기록, 잠금 유지
    c.close()                                                                                       # 세션이 끊겨도 남는다
    assert q(conn, "SELECT gid, database = current_database() FROM pg_prepared_xacts") == [("learn-2pc", True)]
    assert q1(conn, "SELECT count(*) FROM acct WHERE id = 99") == 0
    assert q1(conn, "SELECT count(*) FROM pg_locks WHERE relation = 'acct'::regclass AND pid IS NULL") >= 1   # pid 없는(소유자 없는) 잠금
    run(conn, "COMMIT PREPARED 'learn-2pc'")                                                        # 2단계: 다른 세션이 완료
    assert q1(conn, "SELECT count(*) FROM acct WHERE id = 99") == 1 and q(conn, "SELECT gid FROM pg_prepared_xacts") == []
