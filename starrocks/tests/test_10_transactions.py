"""notes/10-transactions.md 의 증거. 적재 한 번 = 트랜잭션 하나(원자적·즉시 가시), 다중 문 트랜잭션(BEGIN WORK), Stream Load 트랜잭션 API 의 상태 전이."""
import uuid

import pymysql
import pytest
import requests

from conftest import HTTP, PASSWORD, USER, connect, rows, scalar, sql, wait_for

AUTH = (USER, PASSWORD)
L = {name: f"{name}-{uuid.uuid4().hex[:6]}" for name in ("txn1", "txn2", "txn3")}   # label 은 실행 간에도 겹치지 않게


def txn(op, **headers):
    """Stream Load 트랜잭션 API: begin/prepare/commit/rollback 은 POST, load 는 PUT(본문)."""
    h = {"Expect": "100-continue", **{k: str(v) for k, v in headers.items() if k != "data"}}
    if op == "load":
        r = requests.put(f"{HTTP}/api/transaction/load", data=headers["data"], headers=h, auth=AUTH, timeout=60)
    else:
        r = requests.post(f"{HTTP}/api/transaction/{op}", headers=h, auth=AUTH, timeout=60)
    r.raise_for_status()
    return r.json()


@pytest.fixture(scope="module", autouse=True)
def tables(conn, db):
    for t in ("a", "b"):
        sql(conn, f"CREATE TABLE {t} (id INT NOT NULL, v INT) PRIMARY KEY(id) DISTRIBUTED BY HASH(id)")


@pytest.fixture(scope="module")
def other(db):
    """다른 세션: 커밋 전 가시성을 본다."""
    c = connect(database=db)
    yield c
    c.close()


def test_insert_is_atomic(conn, db, other):
    with pytest.raises(pymysql.err.ProgrammingError):
        sql(conn, "INSERT INTO a SELECT id, v FROM (SELECT 40 AS id, 1 AS v UNION ALL SELECT NULL, 2) t")   # 한 행이 NOT NULL 위반
    assert scalar(other, "SELECT count(*) FROM a") == 0                                                    # 정상 행도 안 들어간다


def test_multi_statement_transaction_commits_two_tables_together(conn, db, other):
    sql(conn, "BEGIN WORK")
    sql(conn, "INSERT INTO a VALUES (1, 1)")
    sql(conn, "INSERT INTO b VALUES (1, 1)")
    assert (scalar(other, "SELECT count(*) FROM a"), scalar(other, "SELECT count(*) FROM b")) == (0, 0)   # 커밋 전엔 다른 세션에 안 보인다
    with pytest.raises(pymysql.err.OperationalError) as e:
        scalar(conn, "SELECT count(*) FROM a")                                                              # 같은 세션도 자기가 쓴 테이블을 못 읽는다
    assert e.value.args[0] == 5307 and "cannot read table 'a' modified earlier in the same transaction" in e.value.args[1]
    sql(conn, "COMMIT WORK")
    assert (scalar(other, "SELECT count(*) FROM a"), scalar(other, "SELECT count(*) FROM b")) == (1, 1)   # 둘이 같이 보인다


def test_multi_statement_transaction_rollback_and_limits(conn, db, other):
    sql(conn, "BEGIN WORK")
    sql(conn, "INSERT INTO a VALUES (2, 2)")
    with pytest.raises(pymysql.err.OperationalError) as e:
        sql(conn, "UPDATE a SET v = 9 WHERE id = 1")                                                       # 한 트랜잭션에서 같은 테이블에 두 번째 DML 불가
    assert e.value.args[0] == 5303 and "NOT allowed to read or write tables that have been subjected to DML operations before" in e.value.args[1]
    sql(conn, "ROLLBACK WORK")
    assert rows(other, "SELECT * FROM a ORDER BY id") == [{"id": 1, "v": 1}]                               # 2 는 들어가지 않았다


def test_stream_load_transaction_begin_load_prepare_commit(conn, db, other):
    r = txn("begin", label=L["txn1"], db=db, table="a")
    assert r["Status"] == "OK" and r["TxnId"] > 0
    tid = r["TxnId"]
    assert txn("load", data=b"10,10\n", label=L["txn1"], db=db, table="a", column_separator=",")["Status"] == "OK"
    assert txn("load", data=b"11,11\n", label=L["txn1"], db=db, table="a", column_separator=",")["Status"] == "OK"   # 같은 트랜잭션에 여러 번
    assert scalar(other, "SELECT count(*) FROM a WHERE id >= 10") == 0
    r = txn("prepare", label=L["txn1"], db=db)
    assert r["Status"] == "OK" and (r["NumberTotalRows"], r["NumberLoadedRows"]) == (2, 2)                 # prepare 때 데이터가 쓰이고 검증된다
    assert rows(conn, f"SHOW TRANSACTION FROM {db} WHERE id = {tid}")[0]["TransactionStatus"] == "PREPARED"
    assert scalar(other, "SELECT count(*) FROM a WHERE id >= 10") == 0                                     # PREPARED 는 아직 안 보인다
    assert txn("commit", label=L["txn1"], db=db)["Status"] == "OK"
    assert rows(conn, f"SHOW TRANSACTION FROM {db} WHERE id = {tid}")[0]["TransactionStatus"] == "VISIBLE"
    assert scalar(other, "SELECT count(*) FROM a WHERE id >= 10") == 2
    r = txn("begin", label=L["txn1"], db=db, table="a")
    assert r["Status"] == "LABEL_ALREADY_EXISTS" and r["ExistingJobStatus"] == "FINISHED"                 # label 재사용은 거부 (at-most-once)


def test_stream_load_transaction_rollback(conn, db, other):
    assert txn("begin", label=L["txn2"], db=db, table="a")["Status"] == "OK"
    assert txn("load", data=b"20,20\n", label=L["txn2"], db=db, table="a", column_separator=",")["Status"] == "OK"
    assert txn("rollback", label=L["txn2"], db=db)["Status"] == "OK"
    assert scalar(other, "SELECT count(*) FROM a WHERE id = 20") == 0


def test_stream_load_multi_table_transaction(conn, db, other):
    assert txn("begin", label=L["txn3"], db=db, table="a", transaction_type="multi")["Status"] == "OK"
    for t in ("a", "b"):
        assert txn("load", data=b"30,30\n", label=L["txn3"], db=db, table=t, transaction_type="multi", column_separator=",")["Status"] == "OK"
    r = txn("prepare", label=L["txn3"], db=db, transaction_type="multi")
    assert r["Status"] == "FAILED" and "Unsupported operation: TXN_PREPARE" in r["Message"]              # 다중 테이블 트랜잭션은 prepare 없이 바로 commit
    assert txn("commit", label=L["txn3"], db=db, transaction_type="multi")["Status"] == "OK"
    assert (scalar(other, "SELECT count(*) FROM a WHERE id = 30"), scalar(other, "SELECT count(*) FROM b WHERE id = 30")) == (1, 1)


def test_transaction_bookkeeping(conn, db):
    dbid = next(r["DbId"] for r in rows(conn, "SHOW PROC '/transactions'") if r["DbName"] == db)
    states = lambda: {r["State"]: int(r["Number"]) for r in rows(conn, f"SHOW PROC '/transactions/{dbid}'")}
    running = rows(conn, f"SHOW PROC '/transactions/{dbid}/running'")
    wait_for(lambda: states()["running"] == 0, timeout=60, what=f"running 트랜잭션 정리 {running}")
    assert states()["finished"] >= 4                                                                        # 적재/DML 마다 트랜잭션 하나
