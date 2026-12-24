"""notes/15-trino-pipeline.md (trino/notes/14-airflow.md) 의 증거. Trino 클러스터(trino 주제 docker compose, 127.0.0.1:18180)가 없으면 skip."""
import json
import os
import uuid

import pytest
import requests
import trino.dbapi
from airflow.models import DagBag

from conftest import DAGS

HOST = os.environ.get("LEARN_TRINO_HOST", "127.0.0.1")
PORT = int(os.environ.get("LEARN_TRINO_PORT", "18180"))
OWNER = "data-team"


@pytest.fixture(scope="module")
def schema():
    try:
        info = requests.get(f"http://{HOST}:{PORT}/v1/info", timeout=3).json()
        if info.get("starting"):
            pytest.skip("Trino 가 아직 시작 중")
    except requests.RequestException as e:
        pytest.skip(f"Trino({HOST}:{PORT}) 없음: {e}")
    conn = trino.dbapi.connect(host=HOST, port=PORT, user="learn", catalog="iceberg")
    name = f"learn_af_{uuid.uuid4().hex[:8]}"
    conn.cursor().execute(f"CREATE SCHEMA iceberg.{name}").fetchall()
    os.environ["AIRFLOW_CONN_LEARN_TRINO"] = json.dumps({                     # 연결은 환경변수로 (JSON 형식)
        "conn_type": "trino", "host": HOST, "port": PORT, "login": "learn",
        "extra": {"catalog": "iceberg", "source": "learn-limited-airflow",   # source 로 리소스 그룹 global.limited 에 들어간다 (trino 10장)
                  "impersonate_as_owner": True,                              # 쿼리 사용자 = DAG owner
                  "session_properties": {"query_max_execution_time": "5m"}}})
    yield conn, name
    conn.cursor().execute(f"DROP SCHEMA iceberg.{name} CASCADE").fetchall()


@pytest.fixture(scope="module")
def bag():
    b = DagBag(dag_folder=str(DAGS))
    assert b.import_errors == {}, b.import_errors
    return b


def query(conn, sql):
    return conn.cursor().execute(sql).fetchall()


def states(run):
    return {t.task_id: t.state for t in run.get_task_instances()}


def test_pipeline_loads_checks_and_summarizes(bag, schema):
    conn, name = schema
    run = bag.get_dag("trino_pipeline").test(run_conf={"schema": name, "batch": 7})
    assert run.state == "success" and set(states(run).values()) == {"success"}
    assert query(conn, f"SELECT count(*), min(batch), max(batch) FROM iceberg.{name}.orders") == [[150, 7, 7]]
    out = next(t for t in run.get_task_instances() if t.task_id == "summarize").xcom_pull(task_ids="summarize")
    assert out["rows"] == 150 and out["batches"] == 1
    q = requests.get(f"http://{HOST}:{PORT}/v1/query/{out['query_id']}", headers={"X-Trino-User": "learn"}, timeout=10).json()
    info = json.loads(q["session"]["clientInfo"])                                 # X-Trino-Client-Info 에 Airflow 문맥이 실린다
    assert info["dag_id"] == "trino_pipeline" and info["task_id"] == "summarize" and info["dag_owner"] == OWNER
    assert q["session"]["user"] == OWNER and q["session"]["source"] == "learn-limited-airflow"
    assert q["session"]["systemProperties"] == {"query_max_execution_time": "5m"}
    assert q["resourceGroupId"] == ["global", "limited"]


def test_rerunning_the_same_batch_is_idempotent_and_new_batch_adds(bag, schema):
    conn, name = schema
    dag = bag.get_dag("trino_pipeline")
    assert dag.test(run_conf={"schema": name, "batch": 7}).state == "success"
    assert query(conn, f"SELECT count(*) FROM iceberg.{name}.orders WHERE batch = 7") == [[150]]   # 두 번 돌려도 150
    assert dag.test(run_conf={"schema": name, "batch": 8}).state == "success"
    assert query(conn, f"SELECT batch, count(*) FROM iceberg.{name}.orders GROUP BY batch ORDER BY batch") == [[7, 150], [8, 150]]
    ops = [r[0] for r in query(conn, f'SELECT operation FROM iceberg.{name}."orders$snapshots" ORDER BY committed_at')]
    assert ops.count("delete") >= 1 and ops.count("append") >= 3                 # DELETE(빈 것도 스냅샷) + INSERT 가 Iceberg 스냅샷으로 남는다


def test_column_check_fails_the_run_on_bad_data(bag, schema):
    conn, name = schema
    run = bag.get_dag("trino_pipeline").test(run_conf={"schema": name, "batch": 9, "amt_sign": -1})
    assert run.state == "failed"
    st = states(run)
    assert st["column_checks"] == "failed" and st["table_checks"] == "success" and st["summarize"] == "upstream_failed"
    assert query(conn, f"SELECT count(*) FROM iceberg.{name}.orders WHERE amt < 0") == [[150]]      # 적재는 됐고 검사가 막았다
