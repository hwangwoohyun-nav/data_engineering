"""notes/01-dag-basics.md 의 증거."""
from airflow.models import DagBag

from conftest import DAGS


def load_dag(dag_id="hello"):
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}, bag.import_errors
    return bag.get_dag(dag_id)


def test_dag_file_parses_without_errors():
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    assert "hello" in bag.dag_ids


def test_taskflow_calls_define_dependencies():
    dag = load_dag()
    assert set(dag.task_ids) == {"extract", "transform", "load"}
    assert dag.get_task("extract").downstream_task_ids == {"transform"}
    assert dag.get_task("transform").downstream_task_ids == {"load"}
    assert dag.get_task("load").downstream_task_ids == set()


def test_dag_test_runs_all_tasks_in_order_and_passes_xcom():
    dag = load_dag()
    run = dag.test()
    assert run.state == "success"
    tis = {ti.task_id: ti for ti in run.get_task_instances()}
    assert all(ti.state == "success" for ti in tis.values())
    assert tis["transform"].xcom_pull(task_ids="transform") == 6      # sum([1,2,3]) 이 XCom 으로 전달됨
    assert tis["extract"].end_date <= tis["transform"].start_date      # 순서대로 실행
