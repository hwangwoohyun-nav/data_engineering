"""notes/02-mvcc.md 의 증거. UPDATE 는 제자리 수정 + undo, read view 생성 시점(RR/RC), 잠금 읽기는 최신 버전, history list length 와 purge,
undo 테이블스페이스 증가/truncate, 보조 인덱스의 delete-mark, INNODB_TRX, 롤백 비용."""
import re
import time

import pytest
from mysql.connector import errors

from conftest import DATADIR, connect, docker_exec, q, q1, rows, run, status, var, wait_for


def metric(conn, name):
    return q1(conn, "SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME = %s", (name,))


def history_len(conn):
    return metric(conn, "trx_rseg_history_len")


def innodb_status(conn):
    return q(conn, "SHOW ENGINE INNODB STATUS")[0][2]


def trx_counter(conn):
    return int(re.search(r"Trx id counter (\d+)", innodb_status(conn)).group(1))


def purge_done(conn):
    """SHOW ENGINE INNODB STATUS 의 "Purge done for trx's n:o < N": purge 가 여기까지의 커밋을 처리했다."""
    return int(re.search(r"Purge done for trx's n:o < (\d+)", innodb_status(conn)).group(1))


def buffer_records(conn, db, table, index):
    """버퍼 풀에 올라온 그 인덱스의 리프 페이지 레코드 수 합 (delete-mark 된 레코드도 purge 전엔 센다).
    높이 2 까지: 루트(INNODB_INDEXES.PAGE_NO) 가 아닌 페이지가 있으면 그것들의 합, 없으면(루트 = 리프) 루트의 수."""
    root = q1(conn, "SELECT i.PAGE_NO FROM information_schema.INNODB_INDEXES i JOIN information_schema.INNODB_TABLES t ON t.TABLE_ID = i.TABLE_ID WHERE t.NAME = %s AND i.NAME = %s", (f"{db}/{table}", index))
    pages = q(conn, "SELECT PAGE_NUMBER, NUMBER_RECORDS FROM information_schema.INNODB_BUFFER_PAGE WHERE TABLE_NAME = %s AND INDEX_NAME = %s AND PAGE_TYPE = 'INDEX'",
              (f"`{db}`.`{table}`", index))
    leaves = [n for pno, n in pages if pno != root]
    return int(sum(leaves) if leaves else sum(n for pno, n in pages if pno == root))


def trx_row(conn, other):
    """INNODB_TRX 는 0.1초 캐시라 최신 행이 나올 때까지 기다린다."""
    time.sleep(0.15)
    r = rows(conn, "SELECT * FROM information_schema.INNODB_TRX WHERE trx_mysql_thread_id = %s", (other.connection_id,))
    return r[0] if r else None


@pytest.fixture(scope="module", autouse=True)
def table(conn):
    run(conn, "CREATE TABLE acct (id INT PRIMARY KEY, bal INT NOT NULL, k INT NOT NULL, INDEX (k))")
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO acct VALUES (%s, %s, %s)", [(i, 100, i) for i in range(1, 1001)])


def test_default_isolation_is_repeatable_read(conn):
    assert var(conn, "transaction_isolation", "GLOBAL") == "REPEATABLE-READ"
    assert var(conn, "transaction_isolation") == "REPEATABLE-READ"
    assert var(conn, "innodb_undo_log_truncate", "GLOBAL") == 1 and var(conn, "innodb_rollback_segments", "GLOBAL") == 128


# ---- read view ----

def test_repeatable_read_view_is_created_at_first_read_not_at_begin(db):
    a, b = connect(db, autocommit=False), connect(db)
    try:
        run(a, "START TRANSACTION")                                                  # BEGIN 만으로는 스냅샷이 안 생긴다
        run(b, "UPDATE acct SET bal = 101 WHERE id = 1")
        assert q1(a, "SELECT bal FROM acct WHERE id = 1") == 101                     # 첫 읽기 때 read view → 그 전 커밋은 보인다
        run(b, "UPDATE acct SET bal = 102 WHERE id = 1")
        assert q1(a, "SELECT bal FROM acct WHERE id = 1") == 101                     # read view 이후 커밋은 안 보인다 (다른 테이블/행도 같은 뷰)
        assert q1(a, "SELECT count(*) FROM acct WHERE bal = 102") == 0
        a.commit()
        assert q1(a, "SELECT bal FROM acct WHERE id = 1") == 102
        # WITH CONSISTENT SNAPSHOT 이면 START TRANSACTION 시점에 read view 를 만든다
        run(a, "START TRANSACTION WITH CONSISTENT SNAPSHOT")
        run(b, "UPDATE acct SET bal = 103 WHERE id = 1")
        assert q1(a, "SELECT bal FROM acct WHERE id = 1") == 102
        a.commit()
    finally:
        run(b, "UPDATE acct SET bal = 100 WHERE id = 1")
        a.close(); b.close()


def test_read_committed_makes_a_read_view_per_statement(db):
    a, b = connect(db, autocommit=False), connect(db)
    try:
        run(a, "SET SESSION transaction_isolation = 'READ-COMMITTED'")
        assert q1(a, "SELECT bal FROM acct WHERE id = 2") == 100
        run(b, "UPDATE acct SET bal = 150 WHERE id = 2")
        assert q1(a, "SELECT bal FROM acct WHERE id = 2") == 150                     # 문장마다 새 read view (non-repeatable read)
        a.rollback()
    finally:
        run(b, "UPDATE acct SET bal = 100 WHERE id = 2")
        a.close(); b.close()


def test_locking_read_and_update_see_latest_committed_version(db):
    a, b = connect(db, autocommit=False), connect(db)
    try:
        assert q1(a, "SELECT bal FROM acct WHERE id = 3") == 100                     # read view 고정
        run(b, "UPDATE acct SET bal = 200 WHERE id = 3")
        assert q1(a, "SELECT bal FROM acct WHERE id = 3") == 100                     # consistent read: 옛 버전
        assert q1(a, "SELECT bal FROM acct WHERE id = 3 FOR SHARE") == 200           # 잠금 읽기: 최신 커밋 버전
        assert q1(a, "SELECT bal FROM acct WHERE id = 3 FOR UPDATE") == 200
        run(a, "UPDATE acct SET bal = bal + 1 WHERE id = 3")                         # UPDATE 도 최신 버전 위에서 (200 + 1)
        assert q1(a, "SELECT bal FROM acct WHERE id = 3") == 201                     # 자기 변경은 read view 와 무관하게 보인다
        a.rollback()
        assert q1(a, "SELECT bal FROM acct WHERE id = 3") == 200
    finally:
        run(b, "UPDATE acct SET bal = 100 WHERE id = 3")
        a.close(); b.close()


# ---- UPDATE 는 제자리 + undo, purge ----

def test_update_is_in_place_and_old_versions_live_in_undo(conn, db):
    run(conn, "CREATE TABLE IF NOT EXISTS tick (id INT PRIMARY KEY AUTO_INCREMENT, v INT)")

    def poke():
        run(conn, "INSERT INTO tick (v) VALUES (1)")                                 # 작은 커밋으로 purge 코디네이터를 깨운다 (이 undo 도 history 에 하나씩 쌓인다)

    h0 = history_len(conn)
    reader = connect(db, autocommit=False)
    try:
        assert q1(reader, "SELECT sum(bal) FROM acct") == 1000 * 100                 # read view 생성 → 이 뒤의 옛 버전은 purge 못 한다
        view_limit = trx_counter(conn)                                               # read view 의 상한: 이 번호 이상의 커밋은 reader 에게 안 보인다
        run(conn, "SELECT count(*) FROM acct")                                       # 페이지를 버퍼 풀에 올린다
        assert buffer_records(conn, db, "acct", "PRIMARY") == 1000
        purged0 = metric(conn, "purge_upd_exist_or_extern_records")
        for i in range(5):
            run(conn, "UPDATE acct SET bal = bal + 1")                               # 커밋마다 undo 로그 하나(1000 레코드) 가 history list 에 쌓인다
        last_no = trx_counter(conn)
        assert history_len(conn) >= h0 + 5                                           # 트랜잭션(undo log) 단위로 센다
        assert buffer_records(conn, db, "acct", "PRIMARY") == 1000                   # 클러스터드 인덱스엔 새 행 버전이 생기지 않는다 (제자리 수정)
        assert q1(reader, "SELECT sum(bal) FROM acct") == 1000 * 100                 # reader 는 undo 로 재구성한 옛 버전을 본다
        assert q1(conn, "SELECT sum(bal) FROM acct") == 1000 * 105
        poke(); time.sleep(0.5)
        stuck = purge_done(conn)
        assert view_limit - 5 <= stuck <= last_no                                    # purge 는 reader 의 read view 근처에서 멈춘다 (우리 5개 커밋 앞)
        for _ in range(5):                                                           # 커밋이 계속 들어와도 reader 가 있는 동안은 한 발짝도 못 나간다
            poke(); time.sleep(0.5)
            assert purge_done(conn) == stuck
        assert q1(reader, "SELECT sum(bal) FROM acct") == 1000 * 100
        reader.commit()                                                              # read view 가 닫히면 purge 가 우리 5개 커밋을 지나간다
        wait_for(lambda: (poke(), purge_done(conn) > last_no)[1], timeout=60, interval=0.5, what="purge to pass our commits")
        # 보조 인덱스/외부 열이 안 바뀐 UPDATE 의 undo 는 purge 가 레코드 단위 작업 없이 건너뛴다 (5000 이 아니라 통계 갱신 같은 잡음 몇 개만 오른다)
        assert metric(conn, "purge_upd_exist_or_extern_records") - purged0 < 100
        # history list length 는 purge 가 undo 로그를 실제로 떼어낼 때(128 배치마다) 만 줄어 분 단위로 늦을 수 있다 → 여기선 단정하지 않는다
    finally:
        reader.close()
        run(conn, "UPDATE acct SET bal = 100")


def test_secondary_index_update_delete_marks_old_entry_until_purge(conn, db):
    reader = connect(db, autocommit=False)
    try:
        assert q1(reader, "SELECT count(*) FROM acct WHERE k > 0") == 1000
        run(conn, "SELECT count(*) FROM acct FORCE INDEX (k) WHERE k > 0")
        assert buffer_records(conn, db, "acct", "k") == 1000
        run(conn, "UPDATE acct SET k = k + 10000")                                   # 보조 인덱스는 제자리가 아니다: 옛 항목 delete-mark + 새 항목 삽입
        assert buffer_records(conn, db, "acct", "k") == 2000
        assert buffer_records(conn, db, "acct", "PRIMARY") == 1000
        assert q1(reader, "SELECT count(*) FROM acct WHERE k <= 1000") == 1000       # reader 의 read view 로는 옛 항목이 보이고 (PK 로 버전 확인)
        assert q1(reader, "SELECT count(*) FROM acct WHERE k > 10000") == 0
        reader.commit()
        # purge 가 delete-mark 된 옛 항목을 지운다 (수 초 안). 비워져 트리에서 떼어낸 페이지가 버퍼 풀에 옛 내용(레코드 1개) 으로 남을 수 있어 1001 까지 허용
        wait_for(lambda: buffer_records(conn, db, "acct", "k") <= 1001, timeout=30, what="purge of delete-marked index entries")
        assert q1(conn, "SELECT count(*) FROM acct FORCE INDEX (k) WHERE k > 0") == 1000
        # 루트 페이지 번호는 분할돼도 그대로다 (루트 내용을 새 자식 페이지로 옮긴다)
        assert q1(conn, "SELECT i.PAGE_NO FROM information_schema.INNODB_INDEXES i JOIN information_schema.INNODB_TABLES t ON t.TABLE_ID = i.TABLE_ID WHERE t.NAME = %s AND i.NAME = 'k'", (f"{db}/acct",)) == 5
    finally:
        reader.close()
        run(conn, "UPDATE acct SET k = id")


def test_long_transaction_grows_undo_tablespace(conn, db):
    run(conn, "CREATE TABLE big (id INT PRIMARY KEY, pad VARCHAR(500) NOT NULL)")
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO big VALUES (%s, %s)", [(i, "x" * 500) for i in range(30000)])
    sizes0 = {r["NAME"]: r["FILE_SIZE"] for r in rows(conn, "SELECT NAME, FILE_SIZE FROM information_schema.INNODB_TABLESPACES WHERE SPACE_TYPE = 'Undo'")}
    assert set(sizes0) == {"innodb_undo_001", "innodb_undo_002"} and all(s >= 16 * 1024 * 1024 for s in sizes0.values())
    w = connect(db, autocommit=False)
    try:
        run(w, "UPDATE big SET pad = REPEAT('y', 500)")                               # 30000 × 500 바이트 옛 버전이 undo 에 쌓인다 (커밋 전)
        t = trx_row(conn, w)
        assert t["trx_state"] == "RUNNING" and t["trx_rows_modified"] == 30000 and t["trx_rows_locked"] >= 30000 and t["trx_isolation_level"] == "REPEATABLE READ"
        assert t["trx_id"] < 2 ** 40                                                 # 쓰기 트랜잭션은 진짜(작은) trx id
        sizes1 = {r["NAME"]: r["FILE_SIZE"] for r in rows(conn, "SELECT NAME, FILE_SIZE FROM information_schema.INNODB_TABLESPACES WHERE SPACE_TYPE = 'Undo'")}
        assert sum(sizes1.values()) > sum(sizes0.values())                           # undo 파일이 커졌다
        w.rollback()
    finally:
        w.close()
    # 커밋/롤백 뒤에도 파일은 저절로 줄지 않는다. SET INACTIVE 로 truncate 한다 (활성 undo 가 2개 이상 남아야 하므로 하나 더 만든다)
    run(conn, "CREATE UNDO TABLESPACE undo_learn ADD DATAFILE 'undo_learn.ibu'")
    assert q1(conn, "SELECT STATE FROM information_schema.INNODB_TABLESPACES WHERE NAME = 'undo_learn'") == "active"
    grown = max(sizes1, key=sizes1.get)
    run(conn, f"ALTER UNDO TABLESPACE {grown} SET INACTIVE")
    wait_for(lambda: q1(conn, "SELECT STATE FROM information_schema.INNODB_TABLESPACES WHERE NAME = %s", (grown,)) == "empty", timeout=60, what="undo truncate")
    assert q1(conn, "SELECT FILE_SIZE FROM information_schema.INNODB_TABLESPACES WHERE NAME = %s", (grown,)) == 16 * 1024 * 1024   # 초기 크기로 돌아왔다
    run(conn, f"ALTER UNDO TABLESPACE {grown} SET ACTIVE")
    run(conn, "ALTER UNDO TABLESPACE undo_learn SET INACTIVE")
    wait_for(lambda: q1(conn, "SELECT STATE FROM information_schema.INNODB_TABLESPACES WHERE NAME = 'undo_learn'") == "empty", timeout=60)
    run(conn, "DROP UNDO TABLESPACE undo_learn")
    assert "undo_learn.ibu" not in docker_exec("ls", DATADIR).stdout


def test_rollback_of_big_transaction_is_slower_than_commit(conn, db):
    run(conn, "CREATE TABLE rb (id INT PRIMARY KEY, pad VARCHAR(100) NOT NULL)")
    w = connect(db, autocommit=False)
    try:
        data = [(i, "x" * 100) for i in range(50000)]
        with w.cursor() as cur:
            cur.executemany("INSERT INTO rb VALUES (%s, %s)", data)
        t0 = time.perf_counter(); w.commit(); t_commit = time.perf_counter() - t0   # 커밋은 플래그만 (redo 는 이미 썼다)
        run(w, "DELETE FROM rb")
        assert trx_row(conn, w)["trx_rows_modified"] == 50000
        t0 = time.perf_counter(); w.rollback(); t_rollback = time.perf_counter() - t0   # 롤백은 undo 레코드를 하나씩 되돌린다
        assert q1(conn, "SELECT count(*) FROM rb") == 50000
        assert t_rollback > t_commit * 3, (t_commit, t_rollback)
    finally:
        w.close()


def test_innodb_trx_shows_read_only_transactions_with_fake_ids(conn, db):
    a = connect(db, autocommit=False)
    try:
        q(a, "SELECT 1 FROM acct LIMIT 1")                                           # 읽기만 한 트랜잭션
        t = trx_row(conn, a)
        assert t["trx_state"] == "RUNNING" and t["trx_rows_modified"] == 0 and t["trx_is_read_only"] == 0
        assert t["trx_id"] > 2 ** 40                                                 # 아직 진짜 id 가 없다 (포인터 기반 가짜 id; 쓰기 때 할당)
        run(a, "UPDATE acct SET bal = bal WHERE id = 1")
        t2 = trx_row(conn, a)
        assert t2["trx_id"] < 2 ** 40 and t2["trx_rows_locked"] >= 1
        a.rollback()
        run(a, "START TRANSACTION READ ONLY")
        q(a, "SELECT 1 FROM acct LIMIT 1")
        t = trx_row(conn, a)
        assert t["trx_is_read_only"] == 1 and t["trx_id"] > 2 ** 40
        with pytest.raises(errors.DatabaseError, match="1792.*READ ONLY transaction"):
            run(a, "SELECT * FROM acct WHERE id = 1 FOR UPDATE")                      # 잠금 읽기도 거부
        with pytest.raises(errors.DatabaseError, match="1792"):
            run(a, "UPDATE acct SET bal = 0 WHERE id = 1")
        a.rollback()
    finally:
        a.close()
