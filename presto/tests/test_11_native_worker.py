"""11. Presto C++ (Prestissimo) 워커 — 같은 coordinator 프로토콜, 다른 실행 엔진.

`docker compose --profile native` 로 띄운 별도 클러스터(18091) 에서 Java 워커와의 차이를 본다:
tpch 열 이름, 미지원 타입, 메모리 한도에서 죽던 쿼리의 완주, Hive 쓰기 포맷, 공유 HMS 를 통한 상호 읽기.
"""

import time

import pytest

from conftest import run, unique


def attempt(conn, sql):
    cur = conn.cursor()
    t0 = time.time()
    try:
        cur.execute(sql)
        return "OK", cur.fetchall(), time.time() - t0
    except Exception as e:  # noqa: BLE001
        return "ERR", getattr(e, "error_name", None), str(getattr(e, "message", e))


def test_native_worker_registers_with_same_version(native_conn):
    nodes = run(native_conn, "SELECT node_id, http_uri, node_version, coordinator FROM system.runtime.nodes ORDER BY coordinator")
    assert [[n, c] for n, _, _, c in nodes] == [["presto-native-worker", False], ["presto-native", True]]
    assert nodes[0][1] == "http://presto-native-worker:7777"
    assert len({v for _, _, v, _ in nodes}) == 1 and nodes[0][2].startswith("0.300-")

    names = [n for n, *_ in run(native_conn, "SHOW SESSION LIKE 'native_%'")]
    assert "native_join_spill_enabled" in names and len(names) > 10


def test_tpch_uses_standard_column_names_on_native(native_conn, presto_conn):
    assert run(native_conn, "SELECT count(*), round(sum(l_extendedprice), 0) FROM tpch.sf1.lineitem") == [[6001215, 229577310901.0]]
    assert run(presto_conn, "SELECT count(*), round(sum(extendedprice), 0) FROM tpch.sf1.lineitem") == [[6001215, 229577310901.0]]
    assert attempt(native_conn, "SELECT sum(extendedprice) FROM tpch.sf1.lineitem")[1] == "SYNTAX_ERROR"
    assert run(
        native_conn,
        "SELECT n.n_name, count(*) FROM tpch.tiny.customer c JOIN tpch.tiny.nation n ON c.c_nationkey = n.n_nationkey "
        "GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 2",
    ) == [["IRAN", 72], ["MOROCCO", 72]]


def test_unsupported_types(native_conn, presto_conn):
    state, name, message = attempt(native_conn, "SELECT CAST(n_name AS char(5)) FROM tpch.tiny.nation")
    assert (state, name) == ("ERR", "NOT_SUPPORTED") and "Failed to parse type [char(5)]" in message
    assert run(presto_conn, "SELECT CAST(name AS char(5)) FROM tpch.tiny.nation WHERE nationkey = 0") == [["ALGER"]]

    assert run(native_conn, "SELECT typeof(CAST(n_name AS varchar(2))), CAST(n_name AS varchar(2)) FROM tpch.tiny.nation WHERE n_nationkey = 0") == [["varchar", "AL"]]
    assert run(presto_conn, "SELECT typeof(CAST(name AS varchar(2))) FROM tpch.tiny.nation WHERE nationkey = 0") == [["varchar(2)"]]



def test_queries_that_oom_on_java_worker_finish_on_native(native_conn, presto_conn):
    state, name, _ = attempt(presto_conn, "SELECT count(*) FROM (SELECT DISTINCT comment FROM tpch.sf3.lineitem)")
    assert (state, name) == ("ERR", "EXCEEDED_LOCAL_MEMORY_LIMIT")
    state, rows, secs = attempt(native_conn, "SELECT count(*) FROM (SELECT DISTINCT l_comment FROM tpch.sf3.lineitem)")
    assert (state, rows) == ("OK", [[12286271]]) and secs < 30

    state, rows, secs = attempt(native_conn, "SELECT max(rn) FROM (SELECT row_number() OVER (ORDER BY l_comment) AS rn FROM tpch.sf2.lineitem)")
    assert (state, rows) == ("OK", [[11997996]]) and secs < 60


@pytest.fixture(scope="module")
def schema(presto_conn):
    name = unique("native")
    run(presto_conn, f"CREATE SCHEMA hive.{name} WITH (location = 's3://learn-lake/{name}')")
    yield name
    for (t,) in run(presto_conn, f"SHOW TABLES FROM hive.{name}"):
        run(presto_conn, f"DROP TABLE hive.{name}.{t}")
    run(presto_conn, f"DROP SCHEMA hive.{name}")


def test_shared_metastore_lets_both_engines_read_each_other(native_conn, presto_conn, schema):
    run(presto_conn, f"CREATE TABLE hive.{schema}.orc_by_java AS SELECT * FROM tpch.tiny.nation")
    assert run(native_conn, f"SELECT count(*), max(name) FROM hive.{schema}.orc_by_java") == [[25, "VIETNAM"]]

    state, name, message = attempt(native_conn, f"INSERT INTO hive.{schema}.orc_by_java SELECT * FROM hive.{schema}.orc_by_java")
    assert (state, name) == ("ERR", "NOT_SUPPORTED") and 'Unsupported file format in TableWrite: "ORC"' in message

    assert run(native_conn, f"CREATE TABLE hive.{schema}.pq_by_native WITH (format = 'PARQUET') AS SELECT * FROM tpch.tiny.region") == [[5]]
    (path,) = run(native_conn, f'SELECT "$path" FROM hive.{schema}.pq_by_native LIMIT 1')[0]
    assert path.startswith(f"s3://learn-lake/{schema}/pq_by_native/") and path.endswith(".parquet")
    assert run(presto_conn, f"SELECT count(*), max(r_name) FROM hive.{schema}.pq_by_native") == [[5, "MIDDLE EAST"]]

    run(presto_conn, f"CREATE TABLE iceberg.{schema}.ice AS SELECT * FROM tpch.tiny.region")
    assert run(native_conn, f"INSERT INTO iceberg.{schema}.ice SELECT * FROM iceberg.{schema}.ice") == [[5]]
    assert run(presto_conn, f"SELECT count(*) FROM iceberg.{schema}.ice") == [[10]]
    assert run(presto_conn, f'SELECT count(*) FROM iceberg.{schema}."ice$snapshots"') == [[2]]
    run(presto_conn, f"DROP TABLE iceberg.{schema}.ice")
