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


def test_even_select_one_runs_on_worker(trino_conn):
    """coordinator 는 node-scheduler.include-coordinator=false 라 task 를 받지 않는다. 테이블이 없는 쿼리도 worker 에서 돈다."""
    cur = trino_conn.cursor()
    cur.execute("SELECT 1")
    cur.fetchall()
    qid = cur.stats["queryId"]
    tasks = run(trino_conn, f"SELECT node_id FROM system.runtime.tasks WHERE query_id = '{qid}'")
    workers = {r[0] for r in run(trino_conn, "SELECT node_id FROM system.runtime.nodes WHERE NOT coordinator")}
    assert len(tasks) == 1 and tasks[0][0] in workers


def test_all_catalogs_loaded(trino_conn):
    cats = {r[0] for r in run(trino_conn, "SHOW CATALOGS")}
    assert cats == {"delta", "hive", "iceberg", "iceberg_jdbc", "jmx", "memory", "postgres", "system", "tpch"}   # iceberg_jdbc 는 07장


def test_client_talks_only_to_coordinator(trino_conn):
    """클라이언트는 coordinator 의 HTTP 포트 하나만 안다. worker 는 포트를 호스트에 열지도 않았다."""
    import requests
    from conftest import HOST, PORT
    info = requests.get(f"http://{HOST}:{PORT}/v1/info", timeout=5).json()
    assert info["coordinator"] is True and info["starting"] is False
    assert info["nodeVersion"]["version"] == "484"
