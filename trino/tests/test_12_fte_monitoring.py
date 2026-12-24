"""notes/12-fte-monitoring.md 의 증거. 장애 허용 실행(retry-policy=TASK, S3 exchange)은 워커가 죽어도 쿼리를 살리고,
운영 관찰은 REST(/v1/info, /v1/status, /v1/query, Web UI API), system.runtime.*, JMX, HTTP event listener 로 한다."""
import json
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
import requests
import trino.dbapi
import trino.exceptions

from conftest import EVENT_PORT, FTE_PORT, HOST, PORT, active_nodes, run, s3_files, wait_for

H = {"X-Trino-User": "learn"}
SLOW = "SELECT count(*) FROM tpch.sf100.lineitem"


def timed(conn, sql):
    t = time.monotonic()
    cur = conn.cursor()
    try:
        cur.execute(sql)
        rows = cur.fetchall()
        return {"ok": rows[0][0], "seconds": time.monotonic() - t, "query_id": cur.stats["queryId"]}
    except trino.exceptions.TrinoQueryError as e:
        return {"error": e.error_name, "seconds": time.monotonic() - t, "query_id": e.query_id}


def query_json(port, query_id):
    return requests.get(f"http://{HOST}:{port}/v1/query/{query_id}", headers=H, timeout=10).json()


def kill_worker_during(port, container, sql):
    """sql 을 띄우고 3초 뒤 워커 컨테이너를 kill → 2초 뒤 start. 쿼리 결과와 /v1/query 를 돌려준다."""
    result = {}
    conn = trino.dbapi.connect(host=HOST, port=port, user="learn")
    th = threading.Thread(target=lambda: result.update(timed(conn, sql)))
    th.start()
    time.sleep(3)
    subprocess.run(["docker", "kill", container], check=True, capture_output=True)
    time.sleep(2)
    subprocess.run(["docker", "start", container], check=True, capture_output=True)
    th.join(timeout=180)
    wait_for(lambda: active_nodes(conn) == 2, timeout=120, what=f"{container} 복귀")
    return result, query_json(port, result["query_id"])


def test_retry_policy_is_a_server_setting(trino_conn, fte):
    assert run(trino_conn, "SHOW SESSION LIKE 'retry_policy'") == []                                # 세션으로는 못 켠다
    assert run(fte, "SHOW SESSION LIKE 'retry_policy'") == []
    assert [r[0] for r in run(fte, "SHOW SESSION LIKE 'task_retry_attempts_per_task'")] == ["task_retry_attempts_per_task"]
    assert run(fte, "SELECT count(*) FROM system.runtime.nodes") [0][0] == 2


def test_exchange_data_is_spooled_to_s3_while_running(fte, s3):
    result = {}
    th = threading.Thread(target=lambda: result.update(
        timed(fte, "SELECT count(*) FROM (SELECT orderkey, count(*) FROM tpch.sf100.lineitem GROUP BY orderkey)")))
    th.start()
    seen = set()
    while th.is_alive():
        seen |= {f.split("/")[1] for f in s3_files(s3, "learn-exchange") if "/" in f}
    th.join()
    assert result["ok"] == 150_000_000
    mine = {p for p in seen if result["query_id"] in p}
    assert mine and all(".external-exchange-" in p for p in mine)                                   # <해시>.<query_id>.external-exchange-<stage>.<attempt>
    wait_for(lambda: not [f for f in s3_files(s3, "learn-exchange") if result["query_id"] in f], timeout=60, what="exchange 정리")   # 끝나면 (비동기로) 지운다


def test_task_retry_survives_worker_kill_but_pipelined_query_dies(fte, trino_conn):
    baseline = timed(fte, SLOW)["seconds"]
    survived, q = kill_worker_during(FTE_PORT, "learn-trino-fte-worker", SLOW)
    assert survived["ok"] == 600_037_902 and q["state"] == "FINISHED"
    assert q["queryStats"]["failedTasks"] >= 1 and survived["seconds"] > baseline + 5                # 태스크를 다시 돌렸다 (재시도 지연 10초)
    died, q = kill_worker_during(PORT, "learn-trino-worker", SLOW)
    assert q["state"] == "FAILED" and died["error"] in ("PAGE_TRANSPORT_ERROR", "REMOTE_TASK_ERROR", "REMOTE_HOST_GONE", "NO_NODES_AVAILABLE")
    assert died["seconds"] < baseline + 5                                                             # 재시도 없이 바로 쿼리 전체가 실패


@pytest.fixture(scope="module")
def events():
    """etc/fte/event-listener.properties 의 목적지. 컨테이너는 host.docker.internal 로 호스트에 온다."""
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    try:
        server = HTTPServer(("0.0.0.0", EVENT_PORT), Handler)
    except OSError as e:
        pytest.skip(f"이벤트 수신 포트 {EVENT_PORT} 사용 불가: {e}")
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield received
    server.shutdown()


def test_http_event_listener_posts_created_and_completed(fte, events):
    marker = f"-- event {time.time_ns()}"
    ok = timed(fte, f"SELECT count(*) FROM tpch.tiny.nation {marker}")
    bad = timed(fte, f"SELECT 1 / 0 {marker}")
    assert ok["ok"] == 25 and bad["error"] == "DIVISION_BY_ZERO"
    mine = wait_for(lambda: (lambda m: m if len(m) == 4 else None)([e for e in events if marker in e["metadata"]["query"]]),
                    timeout=30, what="이벤트 4개 (created/completed × 2)")
    by = {(e["metadata"]["queryId"], e["metadata"]["queryState"]): e for e in mine}
    created = by[(ok["query_id"], "QUEUED")]
    completed = by[(ok["query_id"], "FINISHED")]
    assert set(created) == {"createTime", "context", "metadata"}                                     # QueryCreated 는 가볍다
    assert {"statistics", "ioMetadata", "executionStartTime", "endTime"} <= set(completed)           # QueryCompleted 에 통계가 있다
    assert completed["statistics"]["completedSplits"] > 0 and completed["context"]["user"] == "learn"
    assert completed["ioMetadata"]["inputs"][0]["catalogName"] == "tpch"
    failed = by[(bad["query_id"], "FAILED")]
    assert failed["failureInfo"]["errorCode"] == {"code": 8, "name": "DIVISION_BY_ZERO", "type": "USER_ERROR", "fatal": True}
    assert failed["failureInfo"]["failureType"] == "io.trino.spi.TrinoException"


def test_monitoring_endpoints(fte):
    info = requests.get(f"http://{HOST}:{FTE_PORT}/v1/info", timeout=5).json()                       # 인증 없이도 보인다
    assert info["coordinator"] is True and info["starting"] is False and info["nodeVersion"]["version"] == "484"
    status = requests.get(f"http://{HOST}:{FTE_PORT}/v1/status", headers=H, timeout=5).json()
    assert status["coordinator"] is True and "uptime" in status and status["processors"] > 0
    before = run(fte, 'SELECT "completedqueries.totalcount" FROM jmx.current."trino.execution:name=querymanager"')[0][0]
    result = {}
    th = threading.Thread(target=lambda: result.update(timed(fte, SLOW)))
    th.start()
    qid = wait_for(lambda: next((q["queryId"] for q in requests.get(f"http://{HOST}:{FTE_PORT}/v1/query", headers=H, timeout=5).json()
                                 if q["query"] == SLOW and q["state"] == "RUNNING"), None), timeout=20, what="실행 중인 쿼리")
    tasks = run(fte, f"SELECT count(*), count(DISTINCT node_id) FROM system.runtime.tasks WHERE query_id = '{qid}'")[0]
    assert tasks == [1, 1]                                                                            # FTE 는 stage 를 차례로 돌린다: 지금은 스캔 stage 의 task 하나뿐
    ui = requests.Session()
    ui.post(f"http://{HOST}:{FTE_PORT}/ui/legacy/login", data={"username": "learn", "password": "", "redirectPath": ""}, timeout=5)   # Web UI 는 인증이 없어도 로그인 쿠키가 필요 (아무 이름)
    assert "Trino-UI-Token" in ui.cookies
    stats = ui.get(f"http://{HOST}:{FTE_PORT}/ui/api/stats", timeout=5).json()
    assert stats["activeWorkers"] == 1 and stats["runningQueries"] >= 1
    th.join()
    assert result["ok"] == 600_037_902
    after = run(fte, 'SELECT "completedqueries.totalcount" FROM jmx.current."trino.execution:name=querymanager"')[0][0]
    assert after > before
