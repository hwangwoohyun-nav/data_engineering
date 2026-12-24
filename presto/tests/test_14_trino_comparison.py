"""14. Trino 와 비교 — 같은 HMS/S3/PostgreSQL 을 보는 Trino 484 (`--profile compare`, 18093) 에 같은 SQL 을 던진다.

프로토콜 헤더, 타입/문법 차이, 파이썬 클라이언트의 결과 변환, Hive/Iceberg/Delta 테이블 상호 운용, 커넥터 푸시다운을 비교한다.
"""

import datetime
import decimal

import pytest
import requests

from conftest import HOST, PORT, TRINO_PORT, run, unique

pytestmark = pytest.mark.usefixtures("presto_conn", "trino_conn")


def trun(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    return cur.fetchall()


def err(fn, *args):
    try:
        fn(*args)
    except Exception as e:  # noqa: BLE001
        return str(getattr(e, "message", e))
    return ""


def test_protocol_headers_and_clients_are_not_interchangeable(presto_conn, trino_conn):
    import prestodb
    import trino

    assert requests.post(f"http://{HOST}:{PORT}/v1/statement", headers={"X-Trino-User": "learn"}, data="SELECT 1").status_code == 400
    assert requests.post(f"http://{HOST}:{TRINO_PORT}/v1/statement", headers={"X-Presto-User": "learn"}, data="SELECT 1").status_code == 401
    assert "User must be set" in err(trun, trino.dbapi.connect(host=HOST, port=PORT, user="learn"), "SELECT 1")
    assert "X-Trino-User must be sent" in err(trun, prestodb.dbapi.connect(host=HOST, port=TRINO_PORT, user="learn"), "SELECT 1")

    assert "Function version not registered" in err(run, presto_conn, "SELECT version()")
    assert trun(trino_conn, "SELECT version()") == [["484"]]
    assert run(presto_conn, "SELECT node_id FROM system.runtime.nodes ORDER BY 1") == [["presto"], ["presto-worker"]]
    assert trun(trino_conn, "SELECT node_id FROM system.runtime.nodes") == [["trino-compare"]]


def test_sql_and_type_differences(presto_conn, trino_conn):
    sql = "SELECT typeof(now()), typeof(CAST(now() AS timestamp)), typeof(TIMESTAMP '2024-01-01 10:00:00')"
    assert run(presto_conn, sql) == [["timestamp with time zone", "timestamp", "timestamp"]]
    assert trun(trino_conn, sql) == [["timestamp(3) with time zone", "timestamp(3)", "timestamp(0)"]]
    assert "non-default precision not yet supported" in err(run, presto_conn, "SELECT current_timestamp(3)")
    assert len(trun(trino_conn, "SELECT current_timestamp(3)")) == 1

    inline = "WITH FUNCTION f(x int) RETURNS int RETURN x * 2 SELECT f(3)"
    assert "mismatched input 'f'" in err(run, presto_conn, inline)
    assert trun(trino_conn, inline) == [[6]]

    same = [
        "SELECT 1 / 2, 7 % 3, typeof(1.5), typeof(1.0 + 1), 10 / 4",
        "SELECT CAST(ROW(1, 'a') AS ROW(id int, name varchar)).name, json_extract_scalar('{\"a\":1}', '$.a')",
        "SELECT * FROM UNNEST(ARRAY[1,2]) WITH ORDINALITY AS t(x, i)",
        "SELECT regexp_like('abc', 'b'), strpos('abc','c'), substr('abc', 2), levenshtein_distance('a','b')",
    ]
    for s in same:
        assert run(presto_conn, s) == trun(trino_conn, s), s
    for s in ("SELECT name FROM tpch.tiny.nation ORDER BY nationkey LIMIT 1 OFFSET 23",):
        assert "mismatched input 'OFFSET'" in err(run, presto_conn, s) and "mismatched input 'OFFSET'" in err(trun, trino_conn, s)


def test_python_clients_convert_results_differently(presto_conn, trino_conn):
    sql = "SELECT DATE '2024-01-02', CAST(10 AS decimal(5,2)) / 4, array_sort(ARRAY[3,1,2]), TIMESTAMP '2024-01-01 10:00:00 UTC'"
    assert run(presto_conn, sql) == [["2024-01-02", "2.50", "[ 1, 2, 3 ]", "2024-01-01 10:00:00.000 UTC"]]
    row = trun(trino_conn, sql)[0]
    assert row[0] == datetime.date(2024, 1, 2) and row[1] == decimal.Decimal("2.5") and row[2] == [1, 2, 3]
    assert isinstance(row[3], datetime.datetime) and row[3].tzinfo is not None


@pytest.fixture(scope="module")
def shared_schema(presto_conn):
    name = unique("cmp")
    run(presto_conn, f"CREATE SCHEMA hive.{name} WITH (location = 's3://learn-lake/{name}')")
    yield name
    for t in run(presto_conn, f"SHOW TABLES FROM hive.{name}"):
        run(presto_conn, f"DROP TABLE hive.{name}.{t[0]}")
    run(presto_conn, f"DROP SCHEMA hive.{name}")


def test_hive_tables_are_shared_through_the_metastore(presto_conn, trino_conn, shared_schema):
    s = shared_schema
    run(presto_conn, f"CREATE TABLE hive.{s}.p AS SELECT nationkey AS id, name FROM tpch.tiny.nation")
    trun(trino_conn, f"CREATE TABLE hive.{s}.t WITH (format = 'PARQUET') AS SELECT nationkey AS id, name FROM tpch.tiny.nation")
    assert trun(trino_conn, f"SELECT count(*), max(name) FROM hive.{s}.p") == [[25, "VIETNAM"]]
    assert run(presto_conn, f"SELECT count(*), max(name) FROM hive.{s}.t") == [[25, "VIETNAM"]]
    assert "format = 'ORC'" in run(presto_conn, f"SHOW CREATE TABLE hive.{s}.p")[0][0]
    assert "format = 'ORC'" in trun(trino_conn, f"SHOW CREATE TABLE hive.{s}.p")[0][0]

    trun(trino_conn, f"INSERT INTO hive.{s}.p VALUES (99, 'x')")
    assert run(presto_conn, f"SELECT count(*) FROM hive.{s}.p") == [[26]]
    assert "only supports delete where one or more partitions are deleted entirely" in err(run, presto_conn, f"DELETE FROM hive.{s}.p WHERE id = 99")
    assert "only supported for transactional tables" in err(trun, trino_conn, f"DELETE FROM hive.{s}.p WHERE id = 99")
    assert "does not support update" in err(run, presto_conn, f"UPDATE hive.{s}.p SET name = 'y' WHERE id = 1")


def test_iceberg_v2_table_accepts_dml_from_both_engines(presto_conn, trino_conn):
    s = unique("cmpi")
    run(presto_conn, f"CREATE SCHEMA iceberg.{s} WITH (location = 's3://learn-lake/{s}')")
    try:
        run(presto_conn, f"CREATE TABLE iceberg.{s}.i AS SELECT nationkey AS id, name FROM tpch.tiny.nation")
        p_ddl, t_ddl = run(presto_conn, f"SHOW CREATE TABLE iceberg.{s}.i")[0][0], trun(trino_conn, f"SHOW CREATE TABLE iceberg.{s}.i")[0][0]
        assert '"format-version" = \'2\'' in p_ddl and '"write.delete.mode" = \'merge-on-read\'' in p_ddl
        assert "format_version = 2" in t_ddl and "compression_codec = 'ZSTD'" in t_ddl

        assert run(presto_conn, f"DELETE FROM iceberg.{s}.i WHERE id = 1") == [[1]]
        assert trun(trino_conn, f"UPDATE iceberg.{s}.i SET name = 'zz' WHERE id = 2") == [[1]]
        assert trun(trino_conn, f"MERGE INTO iceberg.{s}.i t USING (SELECT 3 AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE") == [[1]]
        assert run(presto_conn, f"SELECT count(*), max(name) FROM iceberg.{s}.i") == [[23, "zz"]]
        assert trun(trino_conn, f"SELECT count(*), max(name) FROM iceberg.{s}.i") == [[23, "zz"]]
        ops = f'SELECT operation FROM iceberg.{s}."i$snapshots" ORDER BY committed_at'
        assert run(presto_conn, ops) == trun(trino_conn, ops) == [["append"], ["delete"], ["overwrite"], ["delete"]]

        assert "mismatched input 'EXECUTE'" in err(run, presto_conn, f"ALTER TABLE iceberg.{s}.i EXECUTE optimize")
        assert trun(trino_conn, f"ALTER TABLE iceberg.{s}.i EXECUTE optimize")[0][0] == "rewritten_data_files_count"
        assert run(presto_conn, f"SELECT count(*) FROM iceberg.{s}.i") == [[23]]
    finally:
        run(presto_conn, f"DROP TABLE IF EXISTS iceberg.{s}.i")
        run(presto_conn, f"DROP SCHEMA iceberg.{s}")


def test_delta_is_read_only_in_presto_and_time_travel_syntax_differs(presto_conn, trino_conn):
    s = unique("cmpd")
    trun(trino_conn, f"CREATE SCHEMA delta.{s} WITH (location = 's3://learn-lake/{s}')")
    try:
        trun(trino_conn, f"CREATE TABLE delta.{s}.d AS SELECT nationkey AS id, name FROM tpch.tiny.nation")
        assert run(presto_conn, f"SELECT count(*) FROM delta.{s}.d") == [[25]]
        assert "does not support inserts" in err(run, presto_conn, f"INSERT INTO delta.{s}.d VALUES (99, 'x')")
        trun(trino_conn, f"INSERT INTO delta.{s}.d VALUES (99, 'x')")
        assert run(presto_conn, f"SELECT count(*) FROM delta.{s}.d") == [[26]]

        assert run(presto_conn, f'SELECT count(*) FROM delta.{s}."d@v0"') == [[25]]
        assert "Invalid Delta Lake table name" in err(trun, trino_conn, f'SELECT count(*) FROM delta.{s}."d@v0"')
        assert trun(trino_conn, f'SELECT count(*) FROM delta.{s}."d$history"') == [[2]]
        assert "does not exist" in err(run, presto_conn, f'SELECT count(*) FROM delta.{s}."d$history"')
        assert trun(trino_conn, f"SELECT count(*) FROM delta.{s}.d FOR VERSION AS OF 0") == [[25]]
    finally:
        trun(trino_conn, f"DROP TABLE IF EXISTS delta.{s}.d")
        trun(trino_conn, f"DROP SCHEMA delta.{s}")


def test_postgres_aggregation_pushdown_only_in_trino(presto_conn, trino_conn):
    t = unique("cmpp")
    run(presto_conn, f"CREATE TABLE postgres.public.{t} AS SELECT nationkey AS id, regionkey, name FROM tpch.tiny.nation")
    try:
        sql = f"SELECT regionkey, count(*) FROM postgres.public.{t} WHERE id < 10 GROUP BY regionkey"
        p_plan = "\n".join(r[0] for r in run(presto_conn, "EXPLAIN " + sql))
        t_plan = "\n".join(r[0] for r in trun(trino_conn, "EXPLAIN " + sql))
        assert "Aggregate" in p_plan and "FilterProject" in p_plan  # Presto: 필터·집계를 자기가 한다
        assert "Aggregate" not in t_plan and "TableScan" in t_plan  # Trino: 집계까지 PostgreSQL 로 밀어 넣는다
        assert sorted(run(presto_conn, sql)) == sorted(trun(trino_conn, sql))
    finally:
        run(presto_conn, f"DROP TABLE postgres.public.{t}")
