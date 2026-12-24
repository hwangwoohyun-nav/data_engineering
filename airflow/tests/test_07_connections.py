"""notes/07-connections.md 의 증거. 환경변수/CLI(메타데이터 DB) 로 Connection·Variable 을 만들고 태스크가 읽는지 본다."""
import json
import os
import sqlite3
import subprocess

import pytest
from airflow.models import DagBag

from conftest import DAGS


def cli(*args):
    r = subprocess.run(["airflow", *args], capture_output=True, text=True, env=os.environ)
    assert r.returncode == 0, r.stderr[-500:]
    return r.stdout


@pytest.fixture(scope="module")
def fixtures(tmp_path_factory):
    """환경변수 2개 + DB 레코드 3개. 끝나면 지운다 (메타데이터 DB 는 세션 간에 남으므로)."""
    db = tmp_path_factory.mktemp("sqlite") / "events.db"
    con = sqlite3.connect(db)
    con.execute("create table events(id integer primary key, name text)")
    con.execute("insert into events(name) values ('seed1'), ('seed2')")
    con.commit(); con.close()

    env = {
        "AIRFLOW_CONN_LEARN_API": json.dumps({"conn_type": "http", "host": "api.example.com", "login": "svc",
                                              "password": "s3cret", "extra": {"token": "abc"}}),
        "AIRFLOW_CONN_LEARN_DUP": json.dumps({"conn_type": "http", "host": "from-env"}),
        "AIRFLOW_VAR_LEARN_REGION": "ap-northeast-2",
    }
    os.environ.update(env)
    cli("connections", "add", "learn_dup", "--conn-type", "http", "--conn-host", "from-db")
    cli("connections", "add", "learn_sqlite", "--conn-type", "sqlite", "--conn-host", str(db))
    cli("variables", "set", "learn_batch", '{"size": 100}')        # -j 없이: 원문 JSON 을 저장한다 (함정 참고)
    yield {"db": db}
    for k in env:
        os.environ.pop(k, None)
    cli("connections", "delete", "learn_dup"); cli("connections", "delete", "learn_sqlite"); cli("variables", "delete", "learn_batch")


@pytest.fixture(scope="module")
def results(fixtures):
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}, bag.import_errors
    run = bag.get_dag("read_connections_and_variables").test()
    assert run.state == "success", {ti.task_id: ti.state for ti in run.get_task_instances()}
    tis = {ti.task_id: ti for ti in run.get_task_instances()}
    return {t: tis[t].xcom_pull(task_ids=t) for t in tis}


def test_task_reads_a_connection_by_id_without_knowing_where_it_lives(results):
    assert results["read_connection"] == {"conn_type": "http", "host": "api.example.com", "login": "svc",
                                          "has_password": True, "extra": {"token": "abc"}}   # AIRFLOW_CONN_LEARN_API (JSON)


def test_environment_connection_wins_over_metadata_db(results):
    assert results["read_duplicate"] == "from-env"            # 같은 conn_id 가 env 와 DB 에 있으면 env


def test_variables_come_from_env_or_db_and_default_fills_missing(results):
    assert results["read_variables"] == {"region": "ap-northeast-2", "batch_size": 100, "missing": "fallback"}
    assert results["missing_variable_raises"] == "AirflowRuntimeError"   # default 없이 없는 키는 예외


def test_jinja_templates_resolve_conn_var_and_context_at_run_time(results):
    host, region, size, ds = results["templated"].split()  # BashOperator 는 마지막 출력 줄을 XCom 으로 민다
    assert (host, region, size) == ("api.example.com", "ap-northeast-2", "100")
    assert len(ds) == 10 and ds[4] == "-"                     # {{ ds }} = YYYY-MM-DD


def test_hook_turns_a_connection_into_a_client(fixtures):
    bag = DagBag(dag_folder=str(DAGS))
    run = bag.get_dag("hook_sql").test()
    assert run.state == "success"
    tis = {ti.task_id: ti for ti in run.get_task_instances()}
    assert tis["count_rows"].xcom_pull(task_ids="count_rows") == 2
    assert tis["insert_row"].xcom_pull(task_ids="insert_row") == 3
    con = sqlite3.connect(fixtures["db"])
    assert [r[0] for r in con.execute("select name from events order by id")] == ["seed1", "seed2", "from_task"]


def test_cli_json_flag_double_encodes_the_value(fixtures):
    """airflow variables set -j 는 JSON 문자열을 한 번 더 직렬화해 저장한다 (3.4.1 에서 관찰)."""
    cli("variables", "set", "-j", "learn_double", '{"size": 100}')
    try:
        stored = json.loads(cli("variables", "get", "learn_double").strip())   # get 은 저장값을 JSON 으로 출력
        assert stored == '{"size": 100}'                        # dict 가 아니라 "문자열" 이 들어가 있다
    finally:
        cli("variables", "delete", "learn_double")
