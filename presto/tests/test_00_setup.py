"""notes/00-setup.md 의 증거. docker compose 로 띄운 coordinator + worker 에 Python 클라이언트로 붙는다."""
import prestodb
import requests

from conftest import HOST, PORT, run


def test_client_version_is_pinned():
    assert prestodb.__version__ == "0.8.4"


def test_server_version(presto_conn):
    assert run(presto_conn, "SELECT version()")[0][0] == "0.300"


def test_two_nodes_one_coordinator(presto_conn):
    rows = run(presto_conn, "SELECT node_id, coordinator, state FROM system.runtime.nodes ORDER BY coordinator DESC")
    assert len(rows) == 2
    assert [r[1] for r in rows] == [True, False]        # coordinator 하나, worker 하나
    assert all(r[2] == "active" for r in rows)


def test_select_one_roundtrip(presto_conn):
    assert run(presto_conn, "SELECT 1 + 1")[0][0] == 2


def test_info_endpoint_reports_version_and_not_starting(presto_conn):
    info = requests.get(f"http://{HOST}:{PORT}/v1/info", timeout=5).json()
    assert info["nodeVersion"]["version"] == "0.300"
    assert info["coordinator"] is True
    assert info["starting"] is False
