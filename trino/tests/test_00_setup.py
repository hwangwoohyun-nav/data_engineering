"""notes/00-setup.md 의 증거. docker compose 로 띄운 coordinator + worker 에 Python 클라이언트로 붙는다."""
import trino

from conftest import run


def test_client_version_is_pinned():
    assert trino.__version__ == "0.341.0"


def test_server_version(trino_conn):
    assert run(trino_conn, "SELECT version()")[0][0] == "484"


def test_two_nodes_one_coordinator(trino_conn):
    rows = run(trino_conn, "SELECT node_id, coordinator, state FROM system.runtime.nodes ORDER BY coordinator DESC")
    assert len(rows) == 2
    assert [r[1] for r in rows] == [True, False]        # coordinator 하나, worker 하나
    assert all(r[2] == "active" for r in rows)


def test_select_one_roundtrip(trino_conn):
    assert run(trino_conn, "SELECT 1 + 1")[0][0] == 2
