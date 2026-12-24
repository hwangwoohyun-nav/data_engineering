"""notes/00-setup.md 의 증거. allin1 컨테이너(FE 1 + BE 1)에 MySQL 프로토콜로 붙어 테이블을 만들고 조회한다."""
import pymysql
import pytest
import requests

from conftest import HTTP, PASSWORD, USER, connect, rows, scalar, sql


def test_versions(conn):
    assert scalar(conn, "SELECT current_version()").startswith("4.1.9")   # StarRocks 버전
    assert scalar(conn, "SELECT @@version").startswith("8.0.")            # MySQL 클라이언트에게는 MySQL 8.0 인 척한다
    assert scalar(conn, "SELECT version()").startswith("8.0.")


def test_one_fe_one_be(conn):
    fes = rows(conn, "SHOW FRONTENDS")
    assert len(fes) == 1 and fes[0]["Role"] == "LEADER" and fes[0]["Alive"] == "true"
    bes = rows(conn, "SHOW BACKENDS")
    assert len(bes) == 1 and bes[0]["Alive"] == "true"
    assert fes[0]["IP"] == bes[0]["IP"] == "127.0.0.1"          # allin1: 둘 다 컨테이너 안 loopback 에서 돈다
    assert fes[0]["QueryPort"] == "9030" and fes[0]["HttpPort"] == "8030" and bes[0]["HttpPort"] == "8040"


def test_http_health_through_feproxy():
    r = requests.get(f"{HTTP}/api/health", auth=(USER, PASSWORD), timeout=10)
    assert r.json() == {"online_backend_num": 1, "total_backend_num": 1, "status": "OK"}


def test_initial_databases(conn):
    names = {r[0] for r in sql(conn, "SHOW DATABASES")}
    assert {"information_schema", "sys"} <= names
    assert "mysql" not in names and "performance_schema" not in names   # MySQL 흉내는 프로토콜과 information_schema 까지


def test_create_table_defaults(conn, db):
    sql(conn, "CREATE TABLE t_default (id INT, name VARCHAR(20), v BIGINT)")
    ddl = sql(conn, "SHOW CREATE TABLE t_default")[0][1]
    assert "DUPLICATE KEY(`id`, `name`)" in ddl                # 키를 안 쓰면 Duplicate Key. 앞 열부터 최대 3개를 키로 삼되 VARCHAR 에서 멈춘다
    assert "LZ4" in ddl and '"fast_schema_evolution" = "true"' in ddl
    sql(conn, "CREATE TABLE t_default2 (id INT, v BIGINT, name VARCHAR(20), extra INT)")
    assert "DUPLICATE KEY(`id`, `v`, `name`)" in sql(conn, "SHOW CREATE TABLE t_default2")[0][1]   # 3개째가 VARCHAR 면 포함하고 끝
    assert "DISTRIBUTED BY RANDOM" in ddl                        # 분산도 안 쓰면 RANDOM
    assert '"replication_num" = "1"' in ddl                      # fe.conf default_replication_num=1 (BE 가 하나라서)
    assert 'ENGINE=OLAP' in ddl


def test_replication_more_than_backends_fails(conn, db):
    with pytest.raises(pymysql.err.ProgrammingError) as e:      # 분석 단계 오류는 MySQL errno 1064 (ProgrammingError) 로 온다
        sql(conn, 'CREATE TABLE t_rep3 (id INT) PROPERTIES ("replication_num" = "3")')
    assert e.value.args[0] == 1064 and "available BE nodes" in e.value.args[1]


def test_insert_select_roundtrip(conn, db):
    sql(conn, "INSERT INTO t_default VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)")
    assert scalar(conn, "SELECT count(*) FROM t_default") == 3           # INSERT 가 끝나면 바로 보인다
    assert sql(conn, "SELECT id, name FROM t_default ORDER BY id") == [(1, "a"), (2, "b"), (3, "c")]
    assert scalar(conn, "SELECT sum(v) FROM t_default") == 60


def test_information_schema(conn, db):
    t = rows(conn, "SELECT TABLE_TYPE, ENGINE FROM information_schema.tables WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 't_default'", (db,))
    assert t == [{"TABLE_TYPE": "BASE TABLE", "ENGINE": "StarRocks"}]
    cols = [r["COLUMN_NAME"] for r in rows(conn, "SELECT COLUMN_NAME FROM information_schema.columns WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 't_default' ORDER BY ORDINAL_POSITION", (db,))]
    assert cols == ["id", "name", "v"]


def test_connect_with_database_and_qualified_names(conn, db):
    c = connect(database=db)
    assert scalar(c, "SELECT DATABASE()") == db
    assert scalar(c, "SELECT count(*) FROM t_default") == 3
    c.close()
    assert scalar(conn, f"SELECT count(*) FROM {db}.t_default") == 3     # db.table 로도 접근
