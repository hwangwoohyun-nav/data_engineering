"""notes/01-execution-model.md 의 증거. EXPLAIN 으로 fragment 를, system.runtime 으로 stage/task/split 을, kill_query/cancel 로 상태 전이를 본다."""
import re
import threading
import time

import pytest
import requests
from prestodb.exceptions import PrestoUserError

from conftest import HOST, PORT, connect, run, wait_for

GROUP_BY = "SELECT regionkey, count(*) FROM tpch.tiny.nation GROUP BY 1"
TASKS = ("SELECT task_id, stage_id, node_id, state, splits, completed_splits, raw_input_rows, output_rows "
         "FROM system.runtime.tasks WHERE query_id = '{}' ORDER BY task_id")


def fragments(plan_text):
    return re.findall(r"^Fragment (\d+) \[(\w+)\]", plan_text, flags=re.M)


def explain(conn, sql, opts="TYPE DISTRIBUTED"):
    return "\n".join(r[0] for r in run(conn, f"EXPLAIN ({opts}) {sql}"))


def execute(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    return cur.stats["queryId"], rows, cur.stats


def test_logical_plan_is_one_tree_distributed_plan_is_fragments(conn):
    logical = explain(conn, GROUP_BY, "TYPE LOGICAL")
    assert "Fragment" not in logical
    assert "RemoteStreamingExchange[PlanNodeId 282][REPARTITION" in logical or re.search(r"RemoteStreamingExchange\[.*\]\[REPARTITION", logical)
    assert re.search(r"RemoteStreamingExchange\[.*\]\[GATHER", logical)                 # 원격 교환 지점이 fragment 경계가 된다
    distributed = explain(conn, GROUP_BY)
    assert fragments(distributed) == [("0", "SINGLE"), ("1", "HASH"), ("2", "SOURCE")]
    assert "Aggregate(PARTIAL)" in distributed.split("Fragment 2")[1]         # 부분 집계는 스캔 쪽(SOURCE)
    assert "Aggregate(FINAL)" in distributed.split("Fragment 1")[1].split("Fragment 2")[0]


def test_plain_scan_is_two_fragments(conn):
    assert fragments(explain(conn, "SELECT * FROM tpch.tiny.nation")) == [("0", "SINGLE"), ("1", "SOURCE")]


def test_tpch_tiny_is_scale_factor_0_01(conn):
    assert "nation:sf0.01" in explain(conn, "SELECT * FROM tpch.tiny.nation")


def test_validate_and_io(conn):
    assert run(conn, "EXPLAIN (TYPE VALIDATE) SELECT 1") == [[True]]
    with pytest.raises(PrestoUserError, match="Column 'nope' cannot be resolved"):
        run(conn, "EXPLAIN (TYPE VALIDATE) SELECT nope FROM tpch.tiny.nation")
    io = explain(conn, "SELECT name FROM tpch.tiny.nation WHERE regionkey = 1", "TYPE IO, FORMAT JSON")
    assert '"catalog" : "tpch"' in io and '"table" : "nation"' in io


def test_one_task_per_stage_on_the_only_worker(conn):
    qid, rows, stats = execute(conn, GROUP_BY)
    assert len(rows) == 5
    tasks = run(conn, TASKS.format(qid))
    assert [t[1] for t in tasks] == [f"{qid}.0", f"{qid}.1", f"{qid}.2"]        # stage 마다 task 하나 (worker 1대)
    assert {t[2] for t in tasks} == {"presto-worker"}                           # coordinator 는 실행하지 않는다
    assert all(t[3] == "FINISHED" and t[4] == t[5] for t in tasks)             # splits == completed_splits
    assert sum(t[4] for t in tasks) == stats["totalSplits"]                    # 클라이언트 stats 의 totalSplits 는 stage 합
    source = tasks[2]
    assert source[6] == 25 and source[7] == 5                                  # 25행 읽어 부분 집계 5행 출력
    assert tasks[0][6] == 5 and tasks[0][7] == 5


def test_source_stage_splits_scale_with_data_not_fragment_count(conn):
    qid, rows, stats = execute(conn, "SELECT count(*) FROM tpch.sf1.lineitem")
    assert rows == [[6001215]]
    tasks = run(conn, TASKS.format(qid))
    assert len(tasks) == 2
    assert tasks[1][6] == 6001215 and tasks[1][7] == tasks[1][4]               # split 마다 부분 count 한 행
    assert tasks[0][6] == tasks[1][4] and tasks[0][7] == 1


def test_rest_query_resource_has_stage_tree_and_timings(conn):
    qid, _, _ = execute(conn, GROUP_BY)
    q = requests.get(f"http://{HOST}:{PORT}/v1/query/{qid}", timeout=5).json()
    assert q["state"] == "FINISHED"

    def count(stage):
        return 1 + sum(count(s) for s in stage["subStages"])
    assert count(q["outputStage"]) == 3
    qs = q["queryStats"]
    assert qs["totalTasks"] == qs["completedTasks"] == 3
    assert qs["createTime"] <= qs["executionStartTime"] <= qs["endTime"]
    assert run(conn, f"SELECT state, user, source FROM system.runtime.queries WHERE query_id = '{qid}'") == \
        [["FINISHED", "learn", "presto-python-client"]]


def test_explain_analyze_runs_the_query_and_reports_per_fragment_stats(conn):
    text = "\n".join(r[0] for r in run(conn, f"EXPLAIN ANALYZE {GROUP_BY}"))
    assert re.search(r"^Fragment 1 \[HASH\] \[FINISHED\]", text, flags=re.M)
    assert re.search(r"CPU: .*Input: 25 rows", text)                            # SOURCE fragment 가 25행 읽었다


def _start(sql, results, key):
    cur = connect().cursor()

    def go():
        try:
            cur.execute(sql)
            results[key] = cur.fetchall()
        except Exception as e:                                                  # noqa: BLE001
            results[key] = e
    t = threading.Thread(target=go, daemon=True)
    t.start()
    return cur, t


def test_kill_query_fails_the_query_with_the_given_message(conn):
    sql = "SELECT count(*) FROM tpch.sf1000.lineitem"
    results = {}
    _, t = _start(sql, results, "r")
    row = wait_for(lambda: run(conn, f"SELECT query_id FROM system.runtime.queries WHERE query = '{sql}' AND state = 'RUNNING'"),
                   timeout=30, what="RUNNING")
    qid = row[0][0]
    assert run(conn, f"CALL system.runtime.kill_query(query_id => '{qid}', message => 'learn kill')") == [[True]]
    t.join(timeout=30)
    e = results["r"]
    assert isinstance(e, PrestoUserError) and e.error_name == "ADMINISTRATIVELY_KILLED" and e.error_type == "USER_ERROR"
    assert e.message == "Query killed. Message: learn kill"
    assert run(conn, f"SELECT state FROM system.runtime.queries WHERE query_id = '{qid}'") == [["FAILED"]]   # CANCELED 상태는 없다


def test_client_cancel_is_also_a_failed_query(conn):
    sql = "SELECT count(*) FROM tpch.sf1000.orders"
    results = {}
    cur, t = _start(sql, results, "r")
    wait_for(lambda: run(conn, f"SELECT 1 FROM system.runtime.queries WHERE query = '{sql}' AND state = 'RUNNING'"), timeout=30, what="RUNNING")
    cur.cancel()                                                                # DELETE /v1/query/<id>
    t.join(timeout=30)
    e = results["r"]
    assert isinstance(e, PrestoUserError) and e.error_name == "USER_CANCELED" and e.message == "Query was canceled"
    q = requests.get(f"http://{HOST}:{PORT}/v1/query/{cur.stats['queryId']}", timeout=5).json()
    assert q["state"] == "FAILED" and q["errorCode"]["name"] == "USER_CANCELED" and q["errorCode"]["code"] == 3
