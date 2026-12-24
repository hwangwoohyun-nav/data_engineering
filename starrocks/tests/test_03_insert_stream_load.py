"""notes/03-insert-stream-load.md 의 증거. INSERT 와 Stream Load 의 원자성, label 멱등, 오류 행 처리, 적재 기록 조회."""
import uuid

import pymysql
import pytest

from conftest import rows, scalar, sql, stream_load


state = {}


@pytest.fixture(scope="module", autouse=True)
def table(conn, db):
    sql(conn, "CREATE TABLE t (id INT NOT NULL, name VARCHAR(10), v INT) PRIMARY KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2")


def test_stream_load_csv_is_visible_immediately(conn, db):
    r = stream_load(db, "t", "1,a,10\n2,b,20\n3,,\\N\n", label="lbl-first", column_separator=",")
    assert r["Status"] == "Success" and r["Message"] == "OK"
    assert (r["NumberTotalRows"], r["NumberLoadedRows"], r["NumberFilteredRows"], r["NumberUnselectedRows"]) == (3, 3, 0, 0)
    assert rows(conn, "SELECT * FROM t ORDER BY id") == [{"id": 1, "name": "a", "v": 10}, {"id": 2, "name": "b", "v": 20},
                                                         {"id": 3, "name": "", "v": None}]    # 빈 칸은 빈 문자열, \N 이 NULL
    assert r["TxnId"] > 0                                                 # 적재 하나 = 트랜잭션 하나 (10장)
    state["txn"] = r["TxnId"]


def test_same_label_is_rejected_not_duplicated(conn, db):
    r = stream_load(db, "t", "1,a,10\n", label="lbl-first", column_separator=",")
    assert r["Status"] == "Label Already Exists" and r["ExistingJobStatus"] == "FINISHED"
    assert scalar(conn, "SELECT count(*) FROM t") == 3                     # 재전송해도 중복 적재가 없다 (멱등)
    txn = rows(conn, f"SHOW TRANSACTION FROM {db} WHERE id = {state['txn']}")[0]      # WHERE 는 id = 만 된다
    assert txn["Label"] == "lbl-first"
    assert txn["TransactionStatus"] == "VISIBLE" and txn["LoadJobSourceType"] == "BACKEND_STREAMING"


def test_default_strict_mode_off_turns_bad_values_into_null(conn, db):
    r = stream_load(db, "t", "4,x,abc\n", column_separator=",")
    assert r["Status"] == "Success" and r["NumberFilteredRows"] == 0         # 'abc' → INT 실패인데도 성공
    assert rows(conn, "SELECT v FROM t WHERE id = 4") == [{"v": None}]       # NULL 로 바뀌어 들어갔다
    r = stream_load(db, "t", "6,z,\n", column_separator=",")
    assert rows(conn, "SELECT v FROM t WHERE id = 6") == [{"v": None}]       # 숫자 열의 빈 칸도 NULL


def test_strict_mode_filters_and_max_filter_ratio_decides(conn, db):
    r = stream_load(db, "t", "7,x,abc\n8,y,80\n", column_separator=",", strict_mode="true")
    assert r["Status"] == "Fail" and r["Message"] == "too many filtered rows"
    assert (r["NumberLoadedRows"], r["NumberFilteredRows"]) == (1, 1)       # 1행은 정상이었지만
    assert scalar(conn, "SELECT count(*) FROM t WHERE id IN (7, 8)") == 0   # 하나도 안 들어간다 (원자성). 기본 max_filter_ratio=0
    assert "_load_error_log" in r["ErrorURL"]
    log = rows(conn, "SELECT tracking_log FROM information_schema.load_tracking_logs WHERE label = %s", (r["Label"],))
    assert "abc" in log[0]["tracking_log"]                                    # 걸러진 행의 이유를 SQL 로 본다 (ErrorURL 은 BE 내부 주소)
    r = stream_load(db, "t", "7,x,abc\n8,y,80\n", column_separator=",", strict_mode="true", max_filter_ratio="0.5")
    assert r["Status"] == "Success" and (r["NumberLoadedRows"], r["NumberFilteredRows"]) == (1, 1)
    assert sql(conn, "SELECT id FROM t WHERE id IN (7, 8)") == [(8,)]


def test_json_columns_mapping_and_where(conn, db):
    r = stream_load(db, "t", '[{"id": 20, "name": "j", "v": 1}, {"id": 21, "name": "k"}]', fmt="json", strip_outer_array="true")
    assert r["Status"] == "Success" and r["NumberLoadedRows"] == 2
    assert rows(conn, "SELECT * FROM t WHERE id >= 20 ORDER BY id") == [{"id": 20, "name": "j", "v": 1}, {"id": 21, "name": "k", "v": None}]   # 없는 키는 NULL
    r = stream_load(db, "t", "30,m,3\n31,n,4\n", column_separator=",", columns="id, name, tmp, v = tmp * 10", where="id > 30")
    assert (r["NumberLoadedRows"], r["NumberUnselectedRows"]) == (1, 1)     # where 로 빠진 행은 '오류' 가 아니라 unselected
    assert rows(conn, "SELECT * FROM t WHERE id >= 30") == [{"id": 31, "name": "n", "v": 40}]   # 파생 열 식


def test_insert_label_and_strictness(conn, db):
    sql(conn, "INSERT INTO t WITH LABEL ins_lbl VALUES (40, 'q', 1)")
    with pytest.raises(pymysql.err.ProgrammingError) as e:
        sql(conn, "INSERT INTO t WITH LABEL ins_lbl VALUES (41, 'q', 1)")
    assert "Label [ins_lbl] has already been used" in e.value.args[1]
    sql(conn, "CREATE TABLE src (id INT, name VARCHAR(10)) DISTRIBUTED BY HASH(id)")
    sql(conn, "INSERT INTO src VALUES (50, 'a'), (NULL, 'b')")
    assert scalar(conn, "SHOW VARIABLES LIKE 'enable_insert_strict'") == "enable_insert_strict"
    with pytest.raises(pymysql.err.ProgrammingError) as e:
        sql(conn, "INSERT INTO t SELECT id, name, 1 FROM src")              # NOT NULL 키에 NULL → 기본(strict)은 전체 실패
    assert "Insert has filtered data" in e.value.args[1]
    assert scalar(conn, "SELECT count(*) FROM t WHERE id = 50") == 0
    sql(conn, "SET enable_insert_strict = false")
    try:
        with pytest.raises(pymysql.err.ProgrammingError):                   # strict 를 꺼도 insert_max_filter_ratio(기본 0.0) 에 걸린다
            sql(conn, "INSERT INTO t SELECT id, name, 1 FROM src")
        assert scalar(conn, "SHOW VARIABLES LIKE 'insert_max_filter_ratio'") == "insert_max_filter_ratio"
        sql(conn, "SET insert_max_filter_ratio = 0.5")
        sql(conn, "INSERT INTO t SELECT id, name, 1 FROM src")
        assert sql(conn, "SELECT id FROM t WHERE id >= 50") == [(50,)]      # 나쁜 행만 버리고 들어간다
    finally:
        sql(conn, "SET enable_insert_strict = true")
        sql(conn, "SET insert_max_filter_ratio = 0")


def test_where_load_records_show_up(conn, db):
    assert [(r["Label"], r["State"]) for r in rows(conn, f"SHOW LOAD FROM {db}") if r["Label"] == "ins_lbl"] == [("ins_lbl", "FINISHED")]
    assert all(r["Type"] == "INSERT" for r in rows(conn, f"SHOW LOAD FROM {db}"))          # SHOW LOAD 에는 Stream Load 가 없다
    loads = rows(conn, "SELECT LABEL, TYPE, STATE FROM information_schema.loads WHERE DB_NAME = %s", (db,))
    assert {l["TYPE"] for l in loads} == {"INSERT", "STREAM_LOAD"}                              # 통합 뷰는 information_schema.loads
    assert {l["STATE"] for l in loads if l["TYPE"] == "STREAM_LOAD"} == {"FINISHED", "CANCELLED"}
    sl = rows(conn, "SELECT LABEL, STATE, NUM_ROWS_NORMAL, NUM_ROWS_AB_NORMAL, ERROR_MSG FROM information_schema.stream_loads WHERE DB_NAME = %s AND ERROR_MSG != '' ORDER BY ID", (db,))
    assert [(x["STATE"], x["NUM_ROWS_NORMAL"], x["NUM_ROWS_AB_NORMAL"]) for x in sl] == [("CANCELLED", -1, -1), ("CANCELLED", 1, 1)]
    assert "Label [lbl-first] has already been used" in sl[0]["ERROR_MSG"]    # 거부된 label 재전송도 CANCELLED 기록으로 남는다
    assert sl[1]["ERROR_MSG"] == "too many filtered rows"
