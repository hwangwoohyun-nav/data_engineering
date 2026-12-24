"""notes/00-setup.md 의 증거. docker compose 로 띄운 coordinator + worker 에 Python 클라이언트로 붙는다."""
import prestodb
import pytest
import requests
from prestodb.exceptions import PrestoUserError

from conftest import HOST, PORT, run


def test_client_version_is_pinned():
    assert prestodb.__version__ == "0.8.4"


def test_no_version_function_unlike_trino(presto_conn):
    with pytest.raises(PrestoUserError, match="Function version not registered") as e:
        run(presto_conn, "SELECT version()")
    assert e.value.error_name == "SYNTAX_ERROR"
    assert run(presto_conn, "SHOW FUNCTIONS LIKE '%version%'") == []


def test_server_version_from_nodes_table_and_info(presto_conn):
    versions = {r[0] for r in run(presto_conn, "SELECT node_version FROM system.runtime.nodes")}
    assert len(versions) == 1
    version = versions.pop()
    assert version.startswith("0.300-")                 # "<릴리스>-<git commit>" 꼴 (0.300-01f660f)
    info = requests.get(f"http://{HOST}:{PORT}/v1/info", timeout=5).json()
    assert info["nodeVersion"]["version"] == version
    assert info["coordinator"] is True
    assert info["starting"] is False
    assert info["environment"] == "learn"               # etc/node.properties 의 node.environment


def test_two_nodes_one_coordinator(presto_conn):
    rows = run(presto_conn, "SELECT node_id, coordinator, state FROM system.runtime.nodes ORDER BY coordinator DESC")
    assert [(r[0], r[1]) for r in rows] == [("presto", True), ("presto-worker", False)]   # node.id=${ENV:HOSTNAME}
    assert all(r[2] == "active" for r in rows)


def test_catalogs_come_from_etc_catalog_files(presto_conn):
    rows = run(presto_conn, "SELECT catalog_name, connector_name FROM system.metadata.catalogs ORDER BY 1")
    assert dict(rows) == {"delta": "delta", "hive": "hive-hadoop2", "iceberg": "iceberg", "jmx": "jmx",
                          "memory": "memory", "postgres": "postgresql", "system": "system", "tpch": "tpch"}


def test_select_roundtrip_and_tpch(presto_conn):
    assert run(presto_conn, "SELECT 1 + 1")[0][0] == 2
    assert run(presto_conn, "SELECT count(*) FROM tpch.tiny.nation")[0][0] == 25
