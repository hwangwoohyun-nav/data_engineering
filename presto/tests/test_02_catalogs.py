"""notes/02-catalogs.md 의 증거. 카탈로그는 etc/catalog 의 파일이고, 커넥터마다 지원 범위가 다르며, USE 는 클라이언트가 헤더를 처리해야 먹는다."""
import os
import subprocess

import pytest
import requests
from prestodb.exceptions import PrestoUserError

from conftest import HERE, HOST, PORT, connect, run, unique, wait_for


def fails(conn, sql, name, message):
    with pytest.raises(PrestoUserError) as e:
        run(conn, sql)
    assert e.value.error_name == name and message in e.value.message


def test_three_part_names_and_information_schema(conn):
    assert run(conn, "SHOW SCHEMAS FROM tpch") == [[s] for s in
                                                    ["information_schema", "sf1", "sf100", "sf1000", "sf10000", "sf100000", "sf300", "sf3000", "sf30000", "tiny"]]
    tables = [r[0] for r in run(conn, "SELECT table_name FROM tpch.information_schema.tables WHERE table_schema = 'tiny' ORDER BY 1")]
    assert tables == ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"]
    assert [r[0] for r in run(conn, "SHOW TABLES FROM tpch.tiny")] == tables
    cols = run(conn, "SELECT column_name, data_type FROM tpch.information_schema.columns "
                     "WHERE table_schema = 'tiny' AND table_name = 'nation' ORDER BY ordinal_position")
    assert cols == [["nationkey", "bigint"], ["name", "varchar(25)"], ["regionkey", "bigint"], ["comment", "varchar(152)"]]
    assert [r[:2] for r in run(conn, "DESCRIBE tpch.tiny.nation")] == cols         # DESCRIBE == SHOW COLUMNS


def test_system_metadata_catalogs_shows_file_name_and_connector(conn):
    rows = run(conn, "SELECT catalog_name, connector_id, connector_name FROM system.metadata.catalogs WHERE catalog_name IN ('hive', 'postgres')")
    assert sorted(rows) == [["hive", "hive", "hive-hadoop2"], ["postgres", "postgres", "postgresql"]]   # 파일 이름 ≠ 커넥터 이름
    assert [r[0] for r in run(conn, "SHOW SCHEMAS FROM system")] == ["information_schema", "jdbc", "metadata", "runtime"]
    props = run(conn, "SELECT DISTINCT catalog_name FROM system.metadata.schema_properties ORDER BY 1")
    assert props == [["hive"], ["iceberg"]]                                        # location 을 받는 커넥터만


def test_connectors_differ_in_what_they_support(conn):
    fails(conn, "INSERT INTO tpch.tiny.nation SELECT * FROM tpch.tiny.nation LIMIT 1", "NOT_SUPPORTED", "does not support inserts")
    fails(conn, "CREATE TABLE tpch.tiny.x (a int)", "NOT_SUPPORTED", "does not support creating tables")
    schema = unique("s")
    run(conn, f"CREATE SCHEMA memory.{schema}")
    try:
        assert run(conn, f"CREATE TABLE memory.{schema}.n AS SELECT * FROM tpch.tiny.nation") == [[25]]
        assert run(conn, f"INSERT INTO memory.{schema}.n SELECT * FROM tpch.tiny.nation WHERE nationkey < 2") == [[2]]
        assert run(conn, f"SELECT count(*) FROM memory.{schema}.n") == [[27]]
        fails(conn, f"DELETE FROM memory.{schema}.n WHERE nationkey = 1", "NOT_SUPPORTED", "does not support deletes")
        fails(conn, f"UPDATE memory.{schema}.n SET name = 'x' WHERE nationkey = 1", "NOT_SUPPORTED", "does not support update")
        assert run(conn, f"SELECT table_type FROM memory.information_schema.tables WHERE table_schema = '{schema}'") == [["BASE TABLE"]]
    finally:
        run(conn, f"DROP TABLE IF EXISTS memory.{schema}.n")
        run(conn, f"DROP SCHEMA memory.{schema}")


def test_jmx_catalog_sees_every_node(conn):
    rows = run(conn, 'SELECT node, vmname FROM jmx.current."java.lang:type=runtime" ORDER BY node')
    assert [r[0] for r in rows] == ["presto", "presto-worker"]
    assert all("OpenJDK" in r[1] for r in rows)
    assert [r[0] for r in run(conn, "SHOW SCHEMAS FROM jmx")] == ["current", "history", "information_schema"]


def test_use_is_sent_by_server_as_header_but_this_client_ignores_it(conn):
    fails(conn, "SELECT * FROM nation LIMIT 1", "SYNTAX_ERROR", "Schema must be specified when session schema is not set")
    assert run(conn, "USE tpch.tiny") == [[True]]
    fails(conn, "SELECT * FROM nation LIMIT 1", "SYNTAX_ERROR", "Schema must be specified")   # USE 가 먹지 않았다
    # 서버는 응답 헤더로 알려 준다
    r = requests.post(f"http://{HOST}:{PORT}/v1/statement", data="USE tpch.tiny", headers={"X-Presto-User": "learn"}, timeout=10)
    seen = {}
    body = r.json()
    while "nextUri" in body:
        r = requests.get(body["nextUri"], timeout=10)
        seen.update({k: v for k, v in r.headers.items() if k.startswith("X-Presto-Set-")})
        body = r.json()
    assert seen == {"X-Presto-Set-Catalog": "tpch", "X-Presto-Set-Schema": "tiny"}
    # 이 클라이언트에서 기본 스키마는 연결 때 준다
    c = connect(catalog="tpch", schema="tiny")
    assert run(c, "SELECT count(*) FROM nation") == [[25]]
    run(c, "USE sf1")
    assert run(c, "SELECT count(*) FROM orders") == [[15000]]                       # 여전히 tiny 의 orders (sf1 이면 1500000)


def _compose(*args):
    subprocess.run(["docker", "compose", *args], cwd=HERE, check=True, capture_output=True, timeout=180)


def _wait_cluster():
    def ready():
        try:
            if requests.get(f"http://{HOST}:{PORT}/v1/info", timeout=2).json().get("starting"):
                return False
            return run(connect(), "SELECT count(*) FROM system.runtime.nodes WHERE state = 'active'")[0][0] >= 2
        except Exception:                                                            # noqa: BLE001
            return False
    wait_for(ready, timeout=180, interval=2, what="재시작 뒤 active 노드 2개")


@pytest.mark.skipif(os.environ.get("LEARN_PRESTO_HOST"), reason="로컬 compose 클러스터에서만 재시작한다")
def test_new_catalog_file_needs_a_restart(conn):
    path = HERE / "etc" / "catalog" / "learn_tpcds.properties"
    assert not path.exists()
    path.write_text("connector.name=tpcds\n")
    try:
        assert ["learn_tpcds"] not in run(conn, "SHOW CATALOGS")                     # 파일만으로는 안 보인다
        _compose("restart", "presto", "presto-worker")
        _wait_cluster()
        assert ["learn_tpcds"] in run(connect(), "SHOW CATALOGS")
        assert run(connect(), "SELECT count(*) FROM learn_tpcds.tiny.call_center") == [[2]]
    finally:
        path.unlink(missing_ok=True)
        _compose("restart", "presto", "presto-worker")
        _wait_cluster()
    assert ["learn_tpcds"] not in run(connect(), "SHOW CATALOGS")
