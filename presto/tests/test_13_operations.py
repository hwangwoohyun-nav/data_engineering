"""13. 운영 — REST/JMX 로 보고, 워커를 우아하게 내리거나 갑자기 잃어 본다.

coordinator REST(/v1/info, /v1/cluster, /v1/node, /v1/query) 와 jmx 카탈로그로 상태를 읽고,
워커에 PUT /v1/info/state "SHUTTING_DOWN" 을 보내면 실행 중 쿼리를 끝내고 프로세스가 종료되는지,
docker kill 로 워커를 잃으면 쿼리가 어떤 오류로 얼마 만에 실패하는지 본다 (worker 설정 shutdown.grace-period=10s,
coordinator 설정 query.remote-task.max-error-duration=30s 기준). 끝나면 `docker compose up -d presto-worker` 로 되살린다.
"""

import subprocess
import threading
import time

import pytest
import requests

from conftest import HOST, PORT, connect, run, wait_for

pytestmark = pytest.mark.usefixtures("presto_conn")
HEADERS = {"X-Presto-User": "learn"}
BASE = f"http://{HOST}:{PORT}"
WORKER = "learn-presto-worker"


def get(path):
    return requests.get(BASE + path, headers=HEADERS, timeout=10)


def worker_exec(*args):
    r = subprocess.run(["docker", "exec", WORKER, *args], capture_output=True, text=True, timeout=20)
    return (r.stdout or r.stderr).strip()


def worker_container_state():
    return subprocess.run(["docker", "inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}", WORKER], capture_output=True, text=True).stdout.strip()


def restore_worker(conn):
    subprocess.run(["docker", "compose", "up", "-d", "presto-worker"], capture_output=True, text=True, timeout=120)
    wait_for(lambda: len(run(conn, "SELECT * FROM system.runtime.nodes WHERE state = 'active'")) == 2, 180, 2, "worker active again")


def run_in_thread(results, key, sql):
    def target():
        t0 = time.time()
        try:
            results[key] = ("OK", run(connect(), sql), time.time() - t0)
        except Exception as e:  # noqa: BLE001
            results[key] = ("ERR", getattr(e, "error_name", None), str(getattr(e, "message", e)), time.time() - t0)
    t = threading.Thread(target=target, daemon=True)
    t.start()
    return t


def test_rest_endpoints_describe_the_cluster(presto_conn):
    info = get("/v1/info").json()
    assert info["coordinator"] is True and info["starting"] is False and info["nodeVersion"]["version"].startswith("0.300-")
    assert get("/v1/info/state").json() == "ACTIVE"
    assert get("/v1/status").json()["nodeId"] == "presto"

    cluster = get("/v1/cluster").json()
    assert cluster["activeWorkers"] == 1 and {"runningQueries", "queuedQueries", "blockedQueries", "reservedMemory"} <= cluster.keys()

    nodes = get("/v1/node").json()  # 워커가 죽었다 살아나면 옛 기록이 같은 uri 로 여러 개 남는다 (age 로 구분)
    assert {n["uri"] for n in nodes} == {"http://" + n["uri"].split("/")[2] + "/v1/status" for n in nodes} and all(n["uri"].endswith(":8080/v1/status") for n in nodes)
    assert any(n["recentFailureRatio"] == 0.0 for n in nodes)

    run(presto_conn, "SELECT 42")
    queries = get("/v1/query").json()
    mine = next(q for q in queries if q["query"] == "SELECT 42")
    assert mine["state"] == "FINISHED" and mine["queryStats"]["completedDrivers"] >= 1 and mine["session"]["user"] == "learn"
    detail = get(f"/v1/query/{mine['queryId']}").json()
    assert detail["queryStats"]["elapsedTime"] and detail["outputStage"]["stageId"].endswith(".0")
    assert get("/ui/").status_code == 200 and len(get("/v1/thread").json()) > 10


def test_jmx_catalog_exposes_both_nodes(presto_conn):
    wait_for(lambda: len(run(presto_conn, 'SELECT node FROM jmx.current."java.lang:type=Runtime"')) == 2, 60, 2, "jmx sees both nodes")
    cur = presto_conn.cursor()
    cur.execute('SELECT * FROM jmx.current."com.facebook.presto.execution:name=QueryManager"')
    cols = [d[0] for d in cur.description]
    rows = cur.fetchall()
    assert [r[cols.index("node")] for r in rows] == ["presto"]  # QueryManager MBean 은 coordinator 에만 있다
    assert "runningqueries" in cols and "completedqueries.totalcount" in cols
    assert sorted(r[0] for r in run(presto_conn, 'SELECT node FROM jmx.current."java.lang:type=Runtime"')) == ["presto", "presto-worker"]
    with pytest.raises(Exception, match="must provide at least one column"):
        run(presto_conn, 'SELECT count(*) FROM jmx.current."java.lang:type=Runtime"')
    assert len(run(presto_conn, 'SELECT node, uptime FROM jmx.current."java.lang:type=Runtime"')) == 2


def test_graceful_shutdown_finishes_running_query_then_exits(presto_conn):
    results = {}
    t = run_in_thread(results, "during", "SELECT count(*) FROM tpch.sf100.lineitem")
    time.sleep(2)
    try:
        code = worker_exec("curl", "-s", "-m", "5", "-o", "/dev/null", "-w", "%{http_code}", "-X", "PUT",
                           "-H", "Content-Type: application/json", "-d", '"SHUTTING_DOWN"', "http://localhost:8080/v1/info/state")
        assert code == "200"
        assert worker_exec("curl", "-s", "-m", "5", "http://localhost:8080/v1/info/state") == '"SHUTTING_DOWN"'

        t.join(90)
        assert results["during"][:2] == ("OK", [[600037902]])
        wait_for(lambda: worker_container_state().startswith("exited"), 90, 1, "worker process exit")
        assert worker_container_state() == "exited 0"

        started = requests.post(BASE + "/v1/statement", headers=HEADERS, data="SELECT 1", timeout=10).json()
        assert get(f"/v1/query/{started['id']}").status_code == 410  # POST 만으론 등록만 된다: nextUri 를 따라가야 제출된다
        requests.get(started["nextUri"], headers=HEADERS, timeout=10)
        time.sleep(3)
        waiting = next(q for q in get("/v1/query").json() if q["queryId"] == started["id"])
        assert waiting["state"] == "WAITING_FOR_RESOURCES"  # query-manager.required-workers=1 을 최대 5분 기다린다
        assert requests.delete(BASE + f"/v1/query/{started['id']}", headers=HEADERS, timeout=10).status_code == 204
    finally:
        restore_worker(presto_conn)
    assert run(presto_conn, "SELECT count(*) FROM tpch.tiny.nation") == [[25]]


def test_killed_worker_fails_query_and_shows_in_failed_nodes(presto_conn):
    results = {}
    t = run_in_thread(results, "killed", "SELECT count(*) FROM tpch.sf100.lineitem")
    time.sleep(2)
    try:
        subprocess.run(["docker", "kill", WORKER], capture_output=True, timeout=30)
        t.join(120)
        state, name, message, secs = results["killed"]
        assert (state, name) == ("ERR", "TOO_MANY_REQUESTS_FAILED")
        assert "too many errors talking to a worker node" in message and 20 < secs < 100

        failed = get("/v1/node/failed").json()
        assert any(n["uri"].endswith(":8080/v1/status") and n["recentFailureRatio"] > 0.5 for n in failed)
        assert get("/v1/cluster").json()["activeWorkers"] == 0
    finally:
        restore_worker(presto_conn)
    assert run(presto_conn, "SELECT count(*) FROM tpch.tiny.nation") == [[25]]
