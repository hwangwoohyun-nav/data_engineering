"""notes/05-primary-key.md 의 증거. Primary Key 테이블의 갱신 수단들: UPDATE/DELETE, partial update, __op, merge_condition, delete vector."""
import pymysql
import pytest

from conftest import rows, scalar, sql, stream_load


@pytest.fixture(scope="module", autouse=True)
def table(conn, db):
    sql(conn, "CREATE TABLE t (id INT NOT NULL, name VARCHAR(10), v INT, version INT) PRIMARY KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1")
    sql(conn, "INSERT INTO t VALUES (1, 'a', 10, 1), (2, 'b', 20, 1), (3, 'c', 30, 1)")


def test_without_partial_update_missing_columns_become_null(conn, db):
    r = stream_load(db, "t", "1,99\n", column_separator=",", columns="id, v")
    assert r["Status"] == "Success"
    assert rows(conn, "SELECT * FROM t WHERE id = 1") == [{"id": 1, "name": None, "v": 99, "version": None}]   # 행 전체가 교체된다


def test_partial_update_keeps_other_columns(conn, db):
    r = stream_load(db, "t", "2,99\n9,99\n", column_separator=",", columns="id, v", partial_update="true")
    assert r["Status"] == "Success"
    assert rows(conn, "SELECT * FROM t WHERE id IN (2, 9) ORDER BY id") == [
        {"id": 2, "name": "b", "v": 99, "version": 1},        # 보낸 열만 바뀐다
        {"id": 9, "name": None, "v": 99, "version": None}]    # 없던 키는 나머지 열이 NULL/기본값인 새 행
    r = stream_load(db, "t", "3,77\n", column_separator=",", columns="id, v", partial_update="true", partial_update_mode="column")
    assert r["Status"] == "Success" and rows(conn, "SELECT name, v FROM t WHERE id = 3") == [{"name": "c", "v": 77}]   # column 모드도 의미는 같다


def test_merge_condition_applies_only_when_greater_or_equal(conn, db):
    load = lambda row: stream_load(db, "t", row, column_separator=",", columns="id,name,v,version", merge_condition="version")
    assert load("3,x,5,0\n")["Status"] == "Success"
    assert rows(conn, "SELECT name, version FROM t WHERE id = 3") == [{"name": "c", "version": 1}]    # 낮은 version 은 무시 (성공으로 보고됨)
    assert load("3,x,5,1\n")["Status"] == "Success"
    assert rows(conn, "SELECT name, version FROM t WHERE id = 3") == [{"name": "x", "version": 1}]    # 같으면 적용
    assert load("3,y,6,2\n")["Status"] == "Success"
    assert rows(conn, "SELECT name, version FROM t WHERE id = 3") == [{"name": "y", "version": 2}]    # 크면 적용
    sql(conn, "INSERT INTO t PROPERTIES ('merge_condition' = 'version') VALUES (3, 'q', 1, 0)")
    assert rows(conn, "SELECT name FROM t WHERE id = 3") == [{"name": "y"}]                          # INSERT 도 같은 속성을 받는다


def test_op_column_mixes_upsert_and_delete(conn, db):
    r = stream_load(db, "t", "2,b,20,1,1\n10,z,1,1,0\n", column_separator=",", columns="id,name,v,version,__op")
    assert r["Status"] == "Success"
    assert sql(conn, "SELECT id FROM t ORDER BY id") == [(1,), (3,), (9,), (10,)]     # __op=1 삭제, 0 upsert
    r = stream_load(db, "t", "10\n", column_separator=",", columns="id, __op = 'delete'")
    assert r["Status"] == "Success" and sql(conn, "SELECT id FROM t ORDER BY id") == [(1,), (3,), (9,)]   # 키만 보내 삭제


def test_update_forms(conn, db):
    sql(conn, "UPDATE t SET v = v + 1")                                              # WHERE 없는 UPDATE 도 된다
    assert sql(conn, "SELECT v FROM t ORDER BY id") == [(100,), (7,), (100,)]
    sql(conn, "CREATE TABLE ids (id INT) DISTRIBUTED BY HASH(id)")
    sql(conn, "INSERT INTO ids VALUES (1), (9)")
    sql(conn, "UPDATE t SET name = 'joined' WHERE id IN (SELECT id FROM ids)")           # 서브쿼리
    sql(conn, "UPDATE t SET v = ids.id * 100 FROM ids WHERE t.id = ids.id")             # 조인 UPDATE
    assert rows(conn, "SELECT id, name, v FROM t ORDER BY id") == [{"id": 1, "name": "joined", "v": 100}, {"id": 3, "name": "y", "v": 7}, {"id": 9, "name": "joined", "v": 900}]
    with pytest.raises(pymysql.err.ProgrammingError):
        sql(conn, "UPDATE t SET id = 100 WHERE id = 1")                                  # 키 열은 못 바꾼다


def test_delete_is_a_delete_vector_not_a_rewrite(conn, db):
    """BE 의 tablet 메타(be_tablets)로 본다: 삭제는 옛 행을 지우지 않고 '삭제 표시 rowset' 을 하나 더한다."""
    sql(conn, "CREATE TABLE dv (id INT NOT NULL, v INT) PRIMARY KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1")
    phys = lambda: rows(conn, "SELECT NUM_ROW, NUM_ROWSET FROM information_schema.be_tablets b JOIN information_schema.tables_config c ON b.TABLE_ID = c.TABLE_ID WHERE c.TABLE_SCHEMA = %s AND c.TABLE_NAME = 'dv'", (db,))[0]
    assert phys() == {"NUM_ROW": 0, "NUM_ROWSET": 0}
    sql(conn, "INSERT INTO dv VALUES (1, 1), (2, 2), (3, 3)")
    assert phys() == {"NUM_ROW": 3, "NUM_ROWSET": 1}                          # 적재 1번 = rowset 1개
    sql(conn, "DELETE FROM dv WHERE id = 2")
    assert scalar(conn, "SELECT count(*) FROM dv") == 2
    assert phys() == {"NUM_ROW": 3, "NUM_ROWSET": 2}                          # 물리 행은 그대로 3, 삭제 표시용 rowset 이 하나 늘었다 (compaction 때 정리)
    sql(conn, "UPDATE dv SET v = 10 WHERE id = 1")
    assert phys()["NUM_ROW"] >= 3 and scalar(conn, "SELECT v FROM dv WHERE id = 1") == 10   # UPDATE = 옛 행 삭제 표시 + 새 행 추가, 물리 행은 줄지 않는다
