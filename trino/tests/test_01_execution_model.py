"""notes/01-execution-model.md 의 증거. 쿼리가 stage/task/split 로 쪼개지는 모습을 EXPLAIN 과 system.runtime 으로 본다."""
import json
import threading
import time

import pytest
import trino.exceptions

from conftest import connect, run, wait_for

SLOW = "SELECT sum(extendedprice * discount) FROM tpch.sf100.lineitem"   # 6억 행 생성(약 6초): 취소/상태 관찰용


def start_in_background(sql):
    """execute() 는 첫 결과 행이 올 때까지 막히므로(04장) 집계 쿼리는 execute() 가 돌아오면 이미 끝나 있다.
    실행 중에 관찰하려면 스레드에서 돌리고, SQL 에 심은 표식으로 system.runtime.queries 에서 query_id 를 찾는다."""
    marker = f"learn-{time.time_ns()}"
    tagged = f"{sql} /* {marker} */"
    out = {}

    def work():
        c = connect()
        cur = c.cursor()
        try:
            cur.execute(tagged)
            out["rows"] = cur.fetchall()
        except Exception as e:                      # noqa: BLE001 - 테스트가 예외 종류를 확인한다
            out["error"] = e
        finally:
            c.close()

    t = threading.Thread(target=work)
    t.start()
    mon = connect()
    # 표식을 찾는 이 조회 자신도 표식을 담고 있어 system.runtime.queries 에 걸린다 → 자기 자신은 뺀다
    qid = wait_for(lambda: (run(mon, f"SELECT query_id FROM system.runtime.queries WHERE query LIKE '%{marker}%' "
                                     f"AND query NOT LIKE '%system.runtime.queries%'") or [[None]])[0][0],
                   timeout=30, what="쿼리 등록")
    return t, qid, out, mon


def state_of(conn, qid):
    return run(conn, f"SELECT state FROM system.runtime.queries WHERE query_id = '{qid}'")[0][0]


def test_explain_is_distributed_plan_by_default(conn):
    plan = run(conn, "EXPLAIN SELECT count(*) FROM tpch.tiny.orders")[0][0]
    assert "Fragment 0 [SINGLE]" in plan and "Fragment 1 [tpch:orders:15000]" in plan   # fragment = stage 의 설계도. [] 안은 파티셔닝
    f0, f1 = plan.split("Fragment 1 [tpch:orders:15000]")
    assert "Aggregate[type = FINAL]" in f0 and "RemoteSource[sourceFragmentIds = [1]]" in f0
    assert "Aggregate[type = PARTIAL]" in f1 and "TableScan[table = tpch:tiny:orders" in f1
    # 484 에서 TYPE LOGICAL 은 더 이상 지원하지 않고 경고와 함께 DISTRIBUTED 결과를 돌려준다
    logical = run(conn, "EXPLAIN (TYPE LOGICAL) SELECT count(*) FROM tpch.tiny.orders")[0][0]
    assert logical.startswith("WARNING: EXPLAIN TYPE LOGICAL is no longer supported") and "Fragment 0 [SINGLE]" in logical
    # IO 계획은 JSON 으로 입력 테이블과 커넥터가 아는 제약(도메인)을 보여 준다
    io = json.loads(run(conn, "EXPLAIN (TYPE IO, FORMAT JSON) SELECT count(*) FROM tpch.tiny.orders")[0][0])
    t = io["inputTableColumnInfos"][0]
    assert t["table"] == {"catalog": "tpch", "schemaTable": {"schema": "tiny", "table": "orders"}}
    assert t["estimate"]["outputRowCount"] == 15000.0


def test_explain_does_not_execute_but_explain_analyze_does(conn):
    cur = conn.cursor()
    cur.execute("EXPLAIN SELECT count(*) FROM tpch.tiny.orders")
    cur.fetchall()
    assert cur.stats["processedRows"] == 0
    cur.execute("EXPLAIN ANALYZE SELECT count(*) FROM tpch.tiny.orders")
    text = cur.fetchall()[0][0]
    assert cur.stats["processedRows"] == 15000                  # 실제로 읽었다
    assert "Input: 15000 rows" in text and "CPU:" in text        # 실행 통계가 계획에 붙어 나온다


def test_one_task_per_stage_per_worker_and_splits_equal_cores(conn):
    cur = conn.cursor()
    cur.execute("SELECT count(*) FROM tpch.tiny.orders")
    assert cur.fetchall() == [[15000]]
    qid = cur.stats["queryId"]
    root = cur.stats["rootStage"]
    assert root["stageId"] == "0" and len(root["subStages"]) == 1 and root["subStages"][0]["subStages"] == []
    tasks = run(conn, f"SELECT stage_id, node_id, splits FROM system.runtime.tasks WHERE query_id = '{qid}' ORDER BY stage_id")
    assert [t[0] for t in tasks] == [f"{qid}.0", f"{qid}.1"]                    # stage 당 task 하나 (worker 가 하나라서)
    assert len({t[1] for t in tasks}) == 1                                        # 둘 다 같은 worker
    # tpch 커넥터의 split 수는 노드당 tpch.splits-per-node (기본값 = 그 노드의 CPU 코어 수)
    cores = run(conn, 'SELECT availableprocessors FROM jmx.current."java.lang:type=operatingsystem" WHERE node != '
                f"(SELECT node_id FROM system.runtime.nodes WHERE coordinator)")[0][0]
    assert tasks[1][2] == cores
    assert cur.stats["totalSplits"] == sum(t[2] for t in tasks)


def test_query_lifecycle_states(conn):
    """QUEUED → PLANNING → STARTING → RUNNING → FINISHING → FINISHED. 짧은 쿼리는 중간 상태를 못 볼 수 있어 느린 쿼리로 본다."""
    t, qid, out, mon = start_in_background(SLOW)
    seen = []
    while t.is_alive():
        st = state_of(mon, qid)
        if not seen or seen[-1] != st:
            seen.append(st)
        time.sleep(0.02)
    t.join()
    assert "error" not in out and len(out["rows"]) == 1
    final = run(mon, f"SELECT state, queued_time_ms, analysis_time_ms, planning_time_ms, started, \"end\" "
                     f"FROM system.runtime.queries WHERE query_id = '{qid}'")[0]
    assert final[0] == "FINISHED" and final[4] < final[5]
    order = ["QUEUED", "PLANNING", "STARTING", "RUNNING", "FINISHING", "FINISHED"]
    assert "RUNNING" in seen and [x for x in order if x in seen] == seen           # 본 상태들은 항상 이 순서


def test_kill_query_fails_the_query_with_user_canceled(conn):
    t, qid, out, mon = start_in_background(SLOW)
    wait_for(lambda: state_of(mon, qid) == "RUNNING", timeout=30, what="RUNNING")
    run(conn, f"CALL system.runtime.kill_query(query_id => '{qid}', message => 'learn: cancel')")
    t.join()
    err = out["error"]
    assert isinstance(err, trino.exceptions.TrinoUserError)
    assert err.error_name == "ADMINISTRATIVELY_KILLED" and "learn: cancel" in err.message   # 관리자 kill 은 USER_CANCELED 가 아니다
    assert run(conn, f"SELECT state, error_type, error_code FROM system.runtime.queries WHERE query_id = '{qid}'")[0] \
        == ["FAILED", "USER_ERROR", "ADMINISTRATIVELY_KILLED"]                    # 취소도 '실패' 의 한 종류로 기록된다


def test_client_cancel_is_the_same_as_kill(conn):
    """클라이언트의 cancel() 은 DELETE /v1/query/{id} 다. 서버 쪽 기록은 kill_query 와 같다."""
    import requests
    from conftest import HOST, PORT
    t, qid, out, mon = start_in_background(SLOW)
    wait_for(lambda: state_of(mon, qid) == "RUNNING", timeout=30, what="RUNNING")
    assert requests.delete(f"http://{HOST}:{PORT}/v1/query/{qid}", headers={"X-Trino-User": "learn"}, timeout=5).status_code == 204
    t.join()
    assert isinstance(out["error"], trino.exceptions.TrinoUserError) and out["error"].error_name == "USER_CANCELED"
    assert run(conn, f"SELECT state, error_code FROM system.runtime.queries WHERE query_id = '{qid}'")[0] == ["FAILED", "USER_CANCELED"]
