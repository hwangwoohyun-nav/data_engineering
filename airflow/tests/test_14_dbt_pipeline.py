"""dbt/notes/13-airflow.md 의 증거. 한 태스크 dbt build(+retry) 와 cosmos 의 노드별 태스크를 비교한다."""
import os

import duckdb
import pytest
from airflow.models import DagBag

from conftest import DAGS, TOPIC

DBT_PROJECT = TOPIC.parent / "dbt" / "project"


@pytest.fixture(scope="module")
def work(tmp_path_factory):
    return tmp_path_factory.mktemp("dbt14")


@pytest.fixture(scope="module")
def bag(work):
    os.environ["LEARN_DBT_DB_COSMOS"] = str(work / "cosmos.duckdb")              # dbt_cosmos 는 파싱 때 경로를 읽는다
    b = DagBag(dag_folder=str(DAGS))                                               # dbt_packages 가 없으면 DAG 파일이 dbt deps 를 한 번 돈다
    assert b.import_errors == {}, b.import_errors
    return b


def xcom(run, task_id):
    return next(t for t in run.get_task_instances() if t.task_id == task_id).xcom_pull(task_ids=task_id)


def state(run, task_id):
    return next(t for t in run.get_task_instances() if t.task_id == task_id).state


def test_single_task_build_runs_the_whole_selection_and_archives_run_results(bag, work):
    run = bag.get_dag("dbt_single_task").test(run_conf={"workdir": str(work), "select": "+order_summary"})
    assert run.state == "success"
    out = xcom(run, "build")
    assert out["success"] and set(out["by_status"]) == {"success", "pass", "warn"}
    assert "model.learn_dbt.order_summary" in out["by_status"]["success"] and "seed.learn_dbt.raw_orders" in out["by_status"]["success"]
    assert xcom(run, "report")["counts"]["success"] == 5                            # seed 2 + model 3
    assert (work / "archive" / f"{run.run_id}.json").exists()


def test_single_task_failure_is_coarse_but_dbt_retry_reruns_only_the_failed_part(bag, work):
    duckdb.connect(str(work / "learn.duckdb")).execute("drop table if exists raw.flag")
    run = bag.get_dag("dbt_single_task").test(run_conf={"workdir": str(work), "select": "flaky+ hello"})
    assert run.state == "failed"
    out = xcom(run, "build")
    assert out["by_status"] == {"success": ["model.learn_dbt.hello"], "error": ["model.learn_dbt.flaky"], "skipped": ["model.learn_dbt.after_flaky"]}
    assert state(run, "build") == "success" and state(run, "report") == "failed"   # 어느 모델이 깨졌는지는 XCom/아티팩트로만 안다

    con = duckdb.connect(str(work / "learn.duckdb"))
    con.execute("create schema if not exists raw"); con.execute("create table raw.flag as select 1 as ok"); con.close()
    run = bag.get_dag("dbt_single_task").test(run_conf={"workdir": str(work), "retry": True})
    assert run.state == "success"
    out = xcom(run, "build")
    assert out["args"] == ["retry"] and sorted(out["by_status"]["success"]) == ["model.learn_dbt.after_flaky", "model.learn_dbt.flaky"]   # hello 는 안 돈다


def test_cosmos_renders_one_task_group_per_model_with_dbt_dependencies(bag):
    dag = bag.get_dag("dbt_cosmos")
    ids = sorted(dag.task_ids)
    rel = "relationships_orders_customer_id__customer_id__ref_customers__test"
    assert ids == ["customers.run", "customers.test", "order_summary.run", "order_summary.test", "orders.run", "orders.test",
                   "raw_customers_seed", "raw_orders_seed", rel]
    assert dag.get_task("orders.run").upstream_task_ids == {"raw_orders_seed"}
    assert dag.get_task("orders.test").upstream_task_ids == {"orders.run"}
    assert dag.get_task("order_summary.run").upstream_task_ids == {"orders.test", "customers.test"}   # 모델 → 그 테스트 → 하류 모델
    assert dag.get_task(rel).upstream_task_ids == {"orders.test", "customers.test"}                  # 부모가 둘인 테스트는 떼어내 둘 다 끝난 뒤
    assert dag.get_task(rel).downstream_task_ids == set()


def test_cosmos_runs_each_node_as_its_own_dbt_subprocess(bag, work):
    run = bag.get_dag("dbt_cosmos").test()
    assert run.state == "success"
    con = duckdb.connect(str(work / "cosmos.duckdb"))
    assert con.execute("select count(*) from order_summary").fetchone() == (3,)
    assert con.execute("select count(distinct invocation_id) from main.run_log").fetchone() == (9,)   # 태스크마다 dbt 프로세스 하나 (dbt 10장 on-run-end)
