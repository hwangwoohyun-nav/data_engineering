"""notes/10-memory-resource-groups.md 의 증거. 노드당 메모리 한도(512MB)에 걸리는 쿼리, spill 로 살리기, 시간 한도, 리소스 그룹 큐.
coordinator/worker config.properties: query.max-memory-per-node=512MB, spill-enabled=true, memory-revoking-threshold=0.1."""
import threading
import time

import pytest
import requests
import trino.exceptions

from conftest import HOST, PORT, connect, run, wait_for

GROUP_BY = "SELECT count(*) FROM (SELECT comment FROM tpch.sf3.lineitem GROUP BY comment)"   # 고유 comment 1,800 만 개
H = {"X-Trino-User": "learn"}


def query_stats(query_id):
    return requests.get(f"http://{HOST}:{PORT}/v1/query/{query_id}", headers=H, timeout=10).json()["queryStats"]


def test_per_node_memory_limit_and_time_limit(trino_conn):
    with pytest.raises(trino.exceptions.TrinoQueryError) as e:
        run(connect(session_properties={"spill_enabled": "false"}), GROUP_BY)
    assert e.value.error_name == "EXCEEDED_LOCAL_MEMORY_LIMIT"
    assert "per-node memory limit of 512MB" in e.value.message and "HashAggregationOperator=" in e.value.message   # 누가 먹었는지 알려준다
    with pytest.raises(trino.exceptions.TrinoQueryError) as e:
        run(connect(session_properties={"query_max_execution_time": "1s"}), "SELECT count(*) FROM tpch.sf100.lineitem")
    assert e.value.error_name == "EXCEEDED_TIME_LIMIT"


def test_spill_needs_a_spillable_operator(trino_conn):
    """같은 쿼리가 spill 을 켜도 죽는다: 메모리를 먹는 건 스캔 단계의 partial aggregation(48 드라이버)이고 그건 spill 하지 않는다."""
    with pytest.raises(trino.exceptions.TrinoQueryError) as e:
        run(connect(session_properties={"spill_enabled": "true"}), GROUP_BY)
    assert e.value.error_name == "EXCEEDED_LOCAL_MEMORY_LIMIT" and "TableScanOperator" in e.value.message
    before = dict(run(trino_conn, 'SELECT node, totalspilledbytes FROM jmx.current."trino.spiller:name=spillerstats"'))
    # partial aggregation 을 끄면 final aggregation(스필 가능)만 남아 디스크로 넘기고 살아난다
    c = connect(session_properties={"spill_enabled": "true", "prefer_partial_aggregation": "false"})
    cur = c.cursor()
    cur.execute(GROUP_BY)
    assert cur.fetchall()[0][0] > 10_000_000
    st = query_stats(cur.stats["queryId"])
    assert int(st["spilledDataSize"][:-1]) > 100_000_000 and int(st["peakRevocableMemoryReservation"][:-1]) > 0
    assert int(st["peakUserMemoryReservation"][:-1]) < 512 * 1024 * 1024
    after = dict(run(trino_conn, 'SELECT node, totalspilledbytes FROM jmx.current."trino.spiller:name=spillerstats"'))
    assert sum(after.values()) - sum(before.values()) == int(st["spilledDataSize"][:-1])          # 워커 디스크에 쓴 양
    with pytest.raises(trino.exceptions.TrinoQueryError) as e:                                     # spill 을 끄면 같은 플랜도 죽는다
        run(connect(session_properties={"spill_enabled": "false", "prefer_partial_aggregation": "false"}), GROUP_BY)
    assert e.value.error_name == "EXCEEDED_LOCAL_MEMORY_LIMIT"


def test_join_build_side_does_not_spill_by_default(trino_conn):
    with pytest.raises(trino.exceptions.TrinoQueryError) as e:
        run(connect(session_properties={"spill_enabled": "true"}),
            "SELECT count(*) FROM tpch.sf10.lineitem l JOIN tpch.sf10.orders o ON l.orderkey = o.orderkey WHERE o.comment LIKE '%a%'")
    assert e.value.error_name == "EXCEEDED_LOCAL_MEMORY_LIMIT" and "HashBuilderOperator=" in e.value.message


def test_memory_pool_is_per_node(trino_conn):
    pools = run(trino_conn, 'SELECT node, maxbytes FROM jmx.current."trino.memory:type=memorypool,name=general"')
    assert len(pools) == 2 and len({p[1] for p in pools}) == 1                                   # coordinator 도 풀은 갖는다 (작업은 안 받지만)
    assert pools[0][1] > 512 * 1024 * 1024 * 4                                                    # 풀(힙의 일부)은 쿼리 한도보다 훨씬 크다
    assert run(trino_conn, "SELECT count(*) FROM system.runtime.nodes WHERE coordinator = false")[0][0] == 1


def test_resource_group_queue_and_rejection(trino_conn):
    """etc/coordinator/resource-groups.json: source 가 learn-limited* 면 global.limited(동시 1, 대기 3). 5개를 동시에 보내면 1 실행, 3 대기, 1 거절."""
    results = {}

    def go(i):
        try:
            run(connect(source="learn-limited-test"), f"SELECT count(*) FROM tpch.sf100.lineitem -- rg {i}")
            results[i] = "ok"
        except trino.exceptions.TrinoQueryError as e:
            results[i] = e.error_name

    threads = [threading.Thread(target=go, args=(i,)) for i in range(5)]
    for t in threads:
        t.start()
    states = wait_for(lambda: (lambda s: s if s.get("RUNNING") == 1 and s.get("QUEUED") == 3 else None)(
        dict(run(trino_conn, "SELECT state, count(*) FROM system.runtime.queries WHERE source = 'learn-limited-test' "
                             "AND state IN ('RUNNING', 'QUEUED') GROUP BY state"))), timeout=20, what="1 running + 3 queued")
    assert states == {"RUNNING": 1, "QUEUED": 3}
    assert run(trino_conn, "SELECT DISTINCT resource_group_id FROM system.runtime.queries WHERE source = 'learn-limited-test'") == [[["global", "limited"]]]
    assert run(trino_conn, "SELECT resource_group_id FROM system.runtime.queries WHERE source = 'learn-default-test'") == []
    cur = connect(source="learn-default-test").cursor()
    cur.execute("SELECT 1")
    cur.fetchall()
    assert run(trino_conn, f"SELECT resource_group_id FROM system.runtime.queries WHERE query_id = '{cur.stats['queryId']}'") == [[["global", "adhoc"]]]   # 기본 선택자
    for (qid,) in run(trino_conn, "SELECT query_id FROM system.runtime.queries WHERE source = 'learn-limited-test' AND state = 'QUEUED'"):
        run(trino_conn, f"CALL system.runtime.kill_query(query_id => '{qid}', message => 'learn')")   # 대기 중인 것도 죽일 수 있다
    for t in threads:
        t.join(timeout=60)
    assert sorted(results.values()) == ["ADMINISTRATIVELY_KILLED"] * 3 + ["QUERY_QUEUE_FULL", "ok"]
