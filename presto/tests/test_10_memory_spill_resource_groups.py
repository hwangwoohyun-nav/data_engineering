"""10. 메모리, spill, 리소스 그룹 — 한도를 넘으면 죽고, 큐는 코디네이터가 잡는다.

쿼리별 메모리/시간/CPU 한도의 오류, spill 이 디스크로 내려보내는 양과 한계, 리소스 그룹 큐(QUEUED/QUERY_QUEUE_FULL) 를 확인한다.
coordinator/worker config.properties 의 spill 설정과 etc/resource-groups.json 이 전제다.
"""

import re
import threading
import time

import pytest
import requests

from conftest import HOST, PORT, connect, run, unique, wait_for

pytestmark = pytest.mark.usefixtures("presto_conn")
HEADERS = {"X-Presto-User": "learn"}


def attempt(conn, sql):
    """(state, rows | error_name, message, query_id, seconds)"""
    cur = conn.cursor()
    t0 = time.time()
    try:
        cur.execute(sql)
        rows = cur.fetchall()
        return "OK", rows, "", cur.stats["queryId"], time.time() - t0
    except Exception as e:  # noqa: BLE001
        return "ERR", getattr(e, "error_name", None), str(getattr(e, "message", e)), getattr(e, "query_id", None), time.time() - t0


def query_info(query_id):
    return requests.get(f"http://{HOST}:{PORT}/v1/query/{query_id}", headers=HEADERS, timeout=10).json()


def mb(size):
    """'211.18MB' / '0B' / '3.39kB' 를 MB 로."""
    value, unit = re.fullmatch(r"([\d.]+)([kMG]?B)", size).groups()
    return float(value) * {"B": 1 / 2**20, "kB": 1 / 2**10, "MB": 1, "GB": 2**10}[unit]


def test_per_node_memory_limit_kills_the_query_with_top_consumers(presto_conn):
    sql = "SELECT count(DISTINCT comment) FROM tpch.sf1.lineitem"
    assert run(presto_conn, sql) == [[4580667]]

    state, name, message, _, _ = attempt(connect(session_properties={"query_max_memory_per_node": "64MB"}), sql)
    assert (state, name) == ("ERR", "EXCEEDED_LOCAL_MEMORY_LIMIT")
    assert "Query exceeded per-node user memory limit of 64MB" in message
    assert "Top Consumers: {" in message and "HashAggregation" in message

    pools = run(presto_conn, 'SELECT node, maxbytes FROM jmx.current."com.facebook.presto.memory:type=MemoryPool,name=general" ORDER BY node')
    assert [n for n, _ in pools] == ["presto", "presto-worker"]
    assert all(2**30 < m < 2**31 for _, m in pools)  # -Xmx3G 중 general pool 은 약 1.1GB
    assert run(presto_conn, 'SELECT nodes FROM jmx.current."com.facebook.presto.memory:type=ClusterMemoryPool,name=general"') == [[1]]


def test_spill_writes_to_disk_but_cannot_save_everything(presto_conn):
    window = "SELECT max(rn) FROM (SELECT row_number() OVER (ORDER BY comment) AS rn FROM tpch.{sf}.lineitem)"

    state, rows, _, qid, _ = attempt(connect(session_properties={"spill_enabled": "true"}), window.format(sf="sf1"))
    assert (state, rows) == ("OK", [[6001215]])
    stats = query_info(qid)["queryStats"]
    assert stats["spilledDataSize"] == "0B" and 200 < mb(stats["peakUserMemoryReservation"]) < 400

    state, name, message, qid_off, secs_off = attempt(connect(session_properties={"spill_enabled": "false"}), window.format(sf="sf2"))
    assert (state, name) == ("ERR", "EXCEEDED_LOCAL_MEMORY_LIMIT")
    assert "per-node user memory limit of 512MB" in message and "PagesToPagesIndexes" in message
    assert query_info(qid_off)["queryStats"]["spilledDataSize"] == "0B"

    state, name, message, qid_on, secs_on = attempt(connect(session_properties={"spill_enabled": "true"}), window.format(sf="sf2"))
    assert (state, name) == ("ERR", "EXCEEDED_LOCAL_MEMORY_LIMIT")
    assert "SpillablePagesToPagesIndexes" in message
    spilled = mb(query_info(qid_on)["queryStats"]["spilledDataSize"])
    assert spilled > 100, spilled
    assert secs_on > secs_off * 3


def test_time_and_cpu_limits(presto_conn):
    sql = "SELECT count(*) FROM tpch.sf100.lineitem"
    state, name, message, _, _ = attempt(connect(session_properties={"query_max_execution_time": "1s"}), sql)
    assert (state, name) == ("ERR", "EXCEEDED_TIME_LIMIT") and "maximum execution time limit of 1.00s" in message
    state, name, message, _, _ = attempt(connect(session_properties={"query_max_cpu_time": "1s"}), sql)
    assert (state, name) == ("ERR", "EXCEEDED_CPU_LIMIT") and "Exceeded CPU limit of 1.00s" in message

    defaults = dict((n, v) for n, v, *_ in run(presto_conn, "SHOW SESSION LIKE 'query_max_%time%'"))
    assert defaults["query_max_execution_time"] == "100.00d" and defaults["query_max_cpu_time"] == "1000000000.00d"


def test_resource_group_queues_and_rejects(presto_conn):
    marker = f"SELECT 1 AS {unique('rg')}"  # 앞 장들이 남긴 'SELECT 1' 이력과 섞이지 않게
    assert run(presto_conn, f"SELECT resource_group_id FROM system.runtime.queries WHERE query = '{marker}' ORDER BY created DESC LIMIT 1") == []
    run(presto_conn, marker)
    assert run(presto_conn, f"SELECT resource_group_id FROM system.runtime.queries WHERE query = '{marker}' ORDER BY created DESC LIMIT 1") == [['[ "global", "adhoc" ]']]

    results = {}

    def submit(i):
        results[i] = attempt(connect(source="learn-queue"), f"SELECT count(*) + {i} FROM tpch.sf100.lineitem")

    threads = []
    for i in range(4):
        t = threading.Thread(target=submit, args=(i,))
        t.start()
        threads.append(t)
        time.sleep(0.5)
    try:
        def states():
            return sorted(
                q["queryState"] for q in requests.get(f"http://{HOST}:{PORT}/v1/queryState", headers=HEADERS, timeout=10).json()
                if q.get("query", "").startswith("SELECT count(*) +") and q["queryState"] not in ("FINISHED", "FAILED")
            )
        wait_for(lambda: states() == ["QUEUED", "QUEUED", "RUNNING"], 20, 0.5, "1 running + 2 queued")

        group = requests.get(f"http://{HOST}:{PORT}/v1/resourceGroupState/global/queue", headers=HEADERS, timeout=10).json()
        assert (group["state"], group["numRunningQueries"], group["numQueuedQueries"]) == ("FULL", 1, 2)
        assert (group["hardConcurrencyLimit"], group["maxQueuedQueries"]) == (1, 2)
        assert requests.get(f"http://{HOST}:{PORT}/v1/resourceGroupState/global.queue", headers=HEADERS, timeout=10).status_code == 404

        visible = run(presto_conn, "SELECT state FROM system.runtime.queries WHERE source = 'learn-queue' AND state NOT IN ('FINISHED', 'FAILED')")
        assert visible == [["RUNNING"]]  # 큐에 있는 쿼리는 system.runtime.queries 에 안 나온다
    finally:
        for t in threads:
            t.join(timeout=120)

    assert [results[i][0] for i in range(3)] == ["OK", "OK", "OK"]
    assert results[3][:2] == ("ERR", "QUERY_QUEUE_FULL") and 'Too many queued queries for "global.queue"' in results[3][2]
    assert all(r[1] == [[600037902 + i]] for i, r in results.items() if r[0] == "OK")
