"""notes/01-table-models.md 의 증거. 같은 키를 두 번 넣었을 때 키 모델별로 행이 어떻게 남는지."""
import pymysql
import pytest

from conftest import rows, scalar, sql


def test_duplicate_key_keeps_both(conn, db):
    sql(conn, "CREATE TABLE dup (id INT, v INT) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id)")
    sql(conn, "INSERT INTO dup VALUES (1, 10)")
    sql(conn, "INSERT INTO dup VALUES (1, 20)")
    assert sql(conn, "SELECT id, v FROM dup ORDER BY v") == [(1, 10), (1, 20)]   # 키는 정렬 키일 뿐, 중복을 막지 않는다


def test_aggregate_key_merges_values(conn, db):
    sql(conn, """CREATE TABLE agg (id INT, s BIGINT SUM, mx INT MAX, last VARCHAR(10) REPLACE, rin VARCHAR(10) REPLACE_IF_NOT_NULL)
                 AGGREGATE KEY(id) DISTRIBUTED BY HASH(id)""")
    sql(conn, "INSERT INTO agg VALUES (1, 10, 5, 'a', 'x')")
    sql(conn, "INSERT INTO agg VALUES (1, 20, 3, 'b', NULL)")
    assert rows(conn, "SELECT * FROM agg") == [{"id": 1, "s": 30, "mx": 5, "last": "b", "rin": "x"}]   # REPLACE 는 NULL 로도 덮고, REPLACE_IF_NOT_NULL 은 안 덮는다
    assert scalar(conn, "SELECT count(*) FROM agg") == 1
    with pytest.raises(pymysql.err.ProgrammingError):   # 값 열에 집계 함수가 없으면 Aggregate 테이블을 만들 수 없다
        sql(conn, "CREATE TABLE agg_bad (id INT, v INT) AGGREGATE KEY(id) DISTRIBUTED BY HASH(id)")


def test_unique_key_last_write_wins(conn, db):
    sql(conn, "CREATE TABLE uniq (id INT, v INT, note VARCHAR(10)) UNIQUE KEY(id) DISTRIBUTED BY HASH(id)")
    sql(conn, "INSERT INTO uniq VALUES (1, 10, 'first')")
    sql(conn, "INSERT INTO uniq VALUES (1, 20, 'second')")
    assert rows(conn, "SELECT * FROM uniq") == [{"id": 1, "v": 20, "note": "second"}]
    ddl = sql(conn, "SHOW CREATE TABLE uniq")[0][1]
    assert "UNIQUE KEY(`id`)" in ddl


def test_primary_key_last_write_wins_and_requires_not_null(conn, db):
    sql(conn, "CREATE TABLE pk (id INT NOT NULL, v INT, note VARCHAR(10)) PRIMARY KEY(id) DISTRIBUTED BY HASH(id)")
    sql(conn, "INSERT INTO pk VALUES (1, 10, 'first')")
    sql(conn, "INSERT INTO pk VALUES (1, 20, 'second')")
    assert rows(conn, "SELECT * FROM pk") == [{"id": 1, "v": 20, "note": "second"}]
    ddl = sql(conn, "SHOW CREATE TABLE pk")[0][1]
    assert '"enable_persistent_index" = "true"' in ddl          # PK 인덱스는 기본으로 디스크에 둔다 (메모리 아님)
    sql(conn, "CREATE TABLE pk_null (id INT, v INT) PRIMARY KEY(id) DISTRIBUTED BY HASH(id)")
    assert "`id` int(11) NOT NULL" in sql(conn, "SHOW CREATE TABLE pk_null")[0][1]   # NOT NULL 을 안 써도 PK 열은 NOT NULL 로 바뀐다
    with pytest.raises(pymysql.err.ProgrammingError) as e:
        sql(conn, "INSERT INTO pk_null VALUES (NULL, 1)")
    assert "filtered data" in e.value.args[1]                   # NULL 키 행은 적재 단계에서 걸러지고 INSERT 전체가 실패한다


def test_update_only_on_primary_key(conn, db):
    sql(conn, "UPDATE pk SET v = 99 WHERE id = 1")
    assert scalar(conn, "SELECT v FROM pk WHERE id = 1") == 99
    for t in ("dup", "uniq", "agg"):
        with pytest.raises(pymysql.err.ProgrammingError) as e:
            sql(conn, f"UPDATE {t} SET v = 99 WHERE id = 1" if t != "agg" else "UPDATE agg SET s = 0 WHERE id = 1")
        assert e.value.args[1] == f"table {t} does not support update"


def test_delete_predicates_by_model(conn, db):
    # Primary Key: 아무 열로나 지운다
    sql(conn, "INSERT INTO pk VALUES (2, 5, 'x'), (3, 5, 'y')")
    sql(conn, "DELETE FROM pk WHERE note = 'x'")
    assert sql(conn, "SELECT id FROM pk ORDER BY id") == [(1,), (3,)]
    # Duplicate: 값 열 조건으로도 지울 수 있다. Unique/Aggregate: 키 열 조건만
    sql(conn, "DELETE FROM dup WHERE v = 10")
    assert sql(conn, "SELECT v FROM dup") == [(20,)]
    sql(conn, "DELETE FROM uniq WHERE id = 1")
    assert scalar(conn, "SELECT count(*) FROM uniq") == 0
    with pytest.raises(pymysql.err.ProgrammingError):
        sql(conn, "DELETE FROM agg WHERE s = 30")


def test_unique_is_aggregate_with_replace_primary_key_is_not(conn, db):
    """EXPLAIN 의 PREAGGREGATION 줄: Unique 는 내부적으로 REPLACE 집계 테이블이라 읽을 때 병합(merge-on-read)이 필요하고,
    PK 는 쓸 때 이미 한 행만 남겨(merge-on-write) 스캔 결과를 그대로 집계할 수 있다."""
    sql(conn, "INSERT INTO uniq VALUES (1, 1, 'a'), (2, 2, 'b')")
    def preagg(query):
        plan = "\n".join(r[0] for r in sql(conn, f"EXPLAIN {query}"))
        return [line.strip() for line in plan.splitlines() if "PREAGGREGATION" in line][0]
    assert preagg("SELECT sum(v) FROM uniq") == "PREAGGREGATION: OFF. Reason: Aggregate Operator not match: SUM <--> REPLACE"
    assert preagg("SELECT sum(v) FROM pk") == "PREAGGREGATION: ON"
    assert preagg("SELECT sum(v) FROM dup") == "PREAGGREGATION: ON"
    assert preagg("SELECT sum(s) FROM agg") == "PREAGGREGATION: ON"                    # 집계 테이블은 열의 집계 함수와 같을 때만
    assert preagg("SELECT max(s) FROM agg") == "PREAGGREGATION: OFF. Reason: Aggregate Operator not match: MAX <--> SUM"
