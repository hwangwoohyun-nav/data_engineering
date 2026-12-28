"""notes/02-mvcc.md 의 증거. xmin/xmax/ctid 와 스냅샷으로 "UPDATE 는 새 버전, 가시성은 스냅샷이 정한다" 를 확인한다."""
import threading
import time

import psycopg
import pytest

from conftest import connect, q, q1, rows, run, wait_for


@pytest.fixture(scope="module", autouse=True)
def setup(conn):
    run(conn, "CREATE EXTENSION pageinspect")
    run(conn, "CREATE TABLE t02 (id int PRIMARY KEY, v int)")
    run(conn, "INSERT INTO t02 SELECT i, 0 FROM generate_series(1, 5) i")


def items(conn, table="t02"):
    return rows(conn, f"SELECT lp, t_xmin::text, t_xmax::text, t_ctid::text, raw_flags FROM heap_page_items(get_raw_page('{table}', 0)), LATERAL heap_tuple_infomask_flags(t_infomask, t_infomask2) ORDER BY lp")


def xid(c):
    return q1(c, "SELECT pg_current_xact_id()::text")


# ---- UPDATE = 새 버전 ----

def test_update_creates_new_tuple_version(conn):
    before = rows(conn, "SELECT ctid::text, xmin::text, xmax::text FROM t02 WHERE id = 1")[0]
    run(conn, "UPDATE t02 SET v = 1 WHERE id = 1")
    after = rows(conn, "SELECT ctid::text, xmin::text, xmax::text FROM t02 WHERE id = 1")[0]
    assert before["ctid"] == "(0,1)" and after["ctid"] == "(0,6)"                   # 새 위치: 옛 버전은 제자리에 남는다
    assert after["xmin"] != before["xmin"] and after["xmax"] == "0"
    it = {i["lp"]: i for i in items(conn)}
    assert it[1]["t_xmax"] == after["xmin"] and it[1]["t_ctid"] == "(0,6)"             # 옛 튜플: xmax = UPDATE 의 xid, t_ctid 는 새 버전을 가리킴
    assert it[6]["t_xmin"] == after["xmin"] and it[6]["t_ctid"] == "(0,6)"
    assert q1(conn, "SELECT count(*) FROM t02") == 5                                   # 보이는 건 여전히 5행, 페이지엔 6튜플


def test_readonly_transaction_gets_no_xid(db):
    c = connect(db, autocommit=False)
    try:
        q(c, "SELECT count(*) FROM t02")
        assert q1(c, "SELECT pg_current_xact_id_if_assigned()") is None               # 읽기만 하면 xid 를 배정하지 않는다 (virtual xid 만)
        vxid = q1(c, "SELECT virtualxid FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'virtualxid'")
        assert vxid and "/" in vxid                                                     # backendId/localXid
        run(c, "UPDATE t02 SET v = v WHERE id = 2")
        x = q1(c, "SELECT pg_current_xact_id_if_assigned()::text")
        assert x is not None and x == q1(c, "SELECT xmin::text FROM t02 WHERE id = 2")  # 첫 쓰기에서 배정, 그 xid 가 새 버전의 xmin
        assert q1(c, "SELECT pg_xact_status(%s::xid8)", (x,)) == "in progress"
        c.rollback()
        assert q1(c, "SELECT pg_xact_status(%s::xid8)", (x,)) == "aborted"
        c.commit()
        x2 = q1(c, "SELECT pg_current_xact_id()::text")                               # 강제로 배정도 가능 (읽기 전용이라도)
        assert int(x2) > int(x)                                                         # xid 는 단조 증가하는 32비트 카운터 (+ epoch 로 xid8)
    finally:
        c.close()


# ---- 스냅샷과 격리 수준 ----

def test_snapshot_shows_in_progress_xids(db):
    a, b = connect(db, autocommit=False), connect(db, autocommit=False)
    try:
        run(a, "UPDATE t02 SET v = v WHERE id = 3")
        xa = xid(a)
        snap = q1(b, "SELECT pg_current_snapshot()::text")                             # xmin:xmax:xip_list
        xmin, xmax, xip = snap.split(":")
        assert xmax == xa and xip == ""                                                 # xmax = "아직 끝나지 않은 가장 오래된 것 다음" 이 a 자신이라 xip 는 비어 있다 (≥ xmax 는 전부 안 보임)
        later = connect(db); run(later, "UPDATE t02 SET v = v WHERE id = 5"); later.close()   # a 보다 뒤의 xid 가 커밋되면
        b.rollback()
        xmin, xmax, xip = q1(b, "SELECT pg_current_snapshot()::text").split(":")
        assert xa in xip.split(",") and int(xmin) == int(xa) < int(xmax)               # 진행 중인 a 의 xid 는 xip("보이지 않는 것" 목록) 에, xmin 은 그 중 가장 오래된 것
        assert q1(b, "SELECT pg_visible_in_snapshot(%s::xid8, pg_current_snapshot())", (xa,)) is False
        a.commit()
        b.rollback()
        assert q1(b, "SELECT pg_visible_in_snapshot(%s::xid8, pg_current_snapshot())", (xa,)) is True
    finally:
        a.close(); b.close()


def test_read_committed_vs_repeatable_read(db):
    rc, rr, w = connect(db, autocommit=False), connect(db, autocommit=False), connect(db)
    try:
        run(rr, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        assert q1(rc, "SELECT v FROM t02 WHERE id = 4") == 0 and q1(rr, "SELECT v FROM t02 WHERE id = 4") == 0
        run(w, "UPDATE t02 SET v = 40 WHERE id = 4")                                    # 다른 세션이 커밋
        assert q1(rc, "SELECT v FROM t02 WHERE id = 4") == 40                           # RC: 문장마다 새 스냅샷 → 보인다 (non-repeatable read)
        assert q1(rr, "SELECT v FROM t02 WHERE id = 4") == 0                            # RR: 트랜잭션 첫 문장의 스냅샷 유지
        run(w, "INSERT INTO t02 VALUES (100, 0)")
        assert q1(rc, "SELECT count(*) FROM t02") == 6 and q1(rr, "SELECT count(*) FROM t02") == 5   # phantom 도 RR 에선 없음
        rr.commit()
        assert q1(rr, "SELECT v FROM t02 WHERE id = 4") == 40                           # 새 트랜잭션 = 새 스냅샷
    finally:
        run(w, "DELETE FROM t02 WHERE id = 100")
        rc.close(); rr.close(); w.close()


def test_rr_snapshot_is_taken_at_first_statement_not_begin(db):
    rr, w = connect(db, autocommit=False), connect(db)
    try:
        run(rr, "BEGIN ISOLATION LEVEL REPEATABLE READ")                                # psycopg 의 암시적 BEGIN 대신 직접 (경고 없이 쓰려고 autocommit 연결이 아님)
        time.sleep(0.1)
        run(w, "UPDATE t02 SET v = 41 WHERE id = 4")                                    # BEGIN 뒤, 첫 SELECT 전 커밋
        assert q1(rr, "SELECT v FROM t02 WHERE id = 4") == 41                           # 보인다: 스냅샷은 첫 문장에서
        run(w, "UPDATE t02 SET v = 42 WHERE id = 4")
        assert q1(rr, "SELECT v FROM t02 WHERE id = 4") == 41
    finally:
        rr.rollback(); rr.close(); w.close()


def test_statement_snapshot_excludes_rows_committed_during_the_statement(db):
    w = connect(db)
    run(w, "CREATE TABLE t02_stmt (i int)")
    run(w, "INSERT INTO t02_stmt VALUES (1)")
    reader = connect(db)
    result = {}

    def read():
        result["n"] = q1(reader, "SELECT count(*) FROM t02_stmt, pg_sleep(1.5)")        # 문장이 1.5초 동안 돈다
    t = threading.Thread(target=read); t.start()
    time.sleep(0.4)
    run(w, "INSERT INTO t02_stmt VALUES (2)")                                           # 그 사이 커밋
    t.join()
    assert result["n"] == 1                                                             # RC 라도 "문장 시작 시점" 스냅샷
    assert q1(reader, "SELECT count(*) FROM t02_stmt") == 2
    reader.close(); w.close()


# ---- 힌트 비트, 커밋 로그, 서브트랜잭션 ----

def test_hint_bits_set_by_first_reader(conn, db):
    run(conn, "CREATE TABLE t02_hint (i int)")
    w = connect(db, autocommit=False)
    run(w, "INSERT INTO t02_hint VALUES (1)")
    w.commit(); w.close()
    flags = items(conn, "t02_hint")[0]["raw_flags"]
    assert "HEAP_XMIN_COMMITTED" not in flags                                           # 커밋은 pg_xact 에만 기록됐고 튜플은 모른다
    q(conn, "SELECT * FROM t02_hint")                                                   # 첫 읽기가 pg_xact 를 조회해 힌트 비트를 쓴다 (페이지가 더럽혀짐)
    assert "HEAP_XMIN_COMMITTED" in items(conn, "t02_hint")[0]["raw_flags"]
    w = connect(db, autocommit=False)
    run(w, "INSERT INTO t02_hint VALUES (2)")
    w.rollback(); w.close()
    assert "HEAP_XMIN_INVALID" not in items(conn, "t02_hint")[1]["raw_flags"]
    assert q(conn, "SELECT i FROM t02_hint") == [(1,)]                                  # 롤백된 행은 페이지에 있지만 안 보인다
    assert "HEAP_XMIN_INVALID" in items(conn, "t02_hint")[1]["raw_flags"]               # 읽으면서 "xmin 이 abort 됨" 을 새겨 둔다


def test_pg_xact_commit_log_and_age(conn, db):
    w = connect(db, autocommit=False)
    run(w, "INSERT INTO t02_hint VALUES (3)")
    x = xid(w); w.commit(); w.close()
    assert q1(conn, "SELECT pg_xact_status(%s::xid8)", (x,)) == "committed"              # pg_xact (clog): xid 당 2비트
    assert q1(conn, "SELECT xmin::text FROM t02_hint WHERE i = 3") == x
    age0 = q1(conn, "SELECT age(relfrozenxid) FROM pg_class WHERE relname = 't02_hint'")
    for _ in range(3):
        c = connect(db, autocommit=False); run(c, "INSERT INTO t02_hint VALUES (0)"); c.commit(); c.close()
    age1 = q1(conn, "SELECT age(relfrozenxid) FROM pg_class WHERE relname = 't02_hint'")
    assert age1 >= age0 + 3                                                             # 쓰기 트랜잭션마다 xid 를 소비 → "나이" 가 는다 (wraparound 는 3장)
    assert q1(conn, "SELECT datfrozenxid::text::int > 0 FROM pg_database WHERE datname = current_database()")


def test_savepoint_subtransaction_xid(conn, db):
    w = connect(db, autocommit=False)
    try:
        run(w, "INSERT INTO t02_hint VALUES (10)")
        top = xid(w)
        run(w, "SAVEPOINT sp")
        run(w, "INSERT INTO t02_hint VALUES (11)")
        sub = q1(w, "SELECT xmin::text FROM t02_hint WHERE i = 11")
        assert int(sub) == int(top) + 1                                                 # 서브트랜잭션은 자기 xid 를 받는다 (pg_subtrans 가 부모를 기억)
        run(w, "ROLLBACK TO SAVEPOINT sp")
        assert q(w, "SELECT i FROM t02_hint WHERE i IN (10, 11)") == [(10,)]
        w.commit()
        assert q1(conn, "SELECT pg_xact_status(%s::xid8)", (top,)) == "committed"
        assert q1(conn, "SELECT pg_xact_status(%s::xid8)", (sub,)) == "aborted"          # 부모는 커밋, 서브만 abort
        assert q(conn, "SELECT i FROM t02_hint WHERE i IN (10, 11)") == [(10,)]
        assert q1(conn, "SELECT count(*) FROM heap_page_items(get_raw_page('t02_hint', 0)) WHERE t_xmin::text = %s", (sub,)) == 1   # 페이지엔 남아 있다
    finally:
        w.close()


def test_cmin_cmax_within_transaction(db):
    w = connect(db, autocommit=False)
    try:
        run(w, "CREATE TABLE t02_cmd (i int)")
        run(w, "INSERT INTO t02_cmd VALUES (1)")
        run(w, "INSERT INTO t02_cmd VALUES (2)")
        assert q(w, "SELECT i, cmin::text FROM t02_cmd ORDER BY i") == [(1, "1"), (2, "2")]   # 트랜잭션 안의 명령 번호 (CREATE 가 0)
        run(w, "INSERT INTO t02_cmd SELECT i + 10 FROM t02_cmd")                        # 자기 문장이 넣는 행은 같은 문장에 안 보인다 → 무한 루프 없음
        assert q1(w, "SELECT count(*) FROM t02_cmd") == 4
        w.commit()
    finally:
        w.close()
