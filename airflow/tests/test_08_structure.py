"""notes/08-structure.md 의 증거. 구조(task_id, 의존성, default_args)는 파싱 결과로, Param 검증은 dag.test() 로 본다."""
from datetime import timedelta

import pytest
from airflow.models import DagBag

from conftest import DAGS


@pytest.fixture(scope="module")
def bag():
    b = DagBag(dag_folder=str(DAGS))
    assert b.import_errors == {}, b.import_errors
    return b


@pytest.fixture(scope="module")
def etl(bag):
    return bag.get_dag("structured_etl")


def test_task_group_prefixes_task_ids_and_nests(etl):
    assert etl.task_ids == ["extract.fetch", "extract.validate", "transform.clean", "transform.enrich.lookup", "load"]
    top = etl.task_group.children
    assert {k: type(v).__name__ for k, v in top.items()} == {
        "extract": "TaskGroup", "transform": "TaskGroup", "load": "_PythonDecoratedOperator"}
    assert list(top["transform"].children) == ["transform.clean", "transform.enrich"]   # 그룹 안의 그룹


def test_group_return_value_wires_the_edge_between_groups(etl):
    up = {t: sorted(etl.get_task(t).upstream_task_ids) for t in etl.task_ids}
    assert up == {"extract.fetch": [], "extract.validate": ["extract.fetch"],
                  "transform.clean": ["extract.validate"],                   # 그룹 경계를 넘는 의존성은 반환값/인자로 생겼다
                  "transform.enrich.lookup": ["transform.clean"], "load": ["transform.enrich.lookup"]}


def test_default_args_apply_to_every_task_unless_overridden(etl):
    assert {t: etl.get_task(t).retries for t in etl.task_ids} == {
        "extract.fetch": 3, "extract.validate": 3, "transform.clean": 0, "transform.enrich.lookup": 3, "load": 3}
    assert etl.get_task("transform.clean").retry_delay == timedelta(seconds=1)   # 덮어쓰지 않은 키는 그대로 상속


def test_chain_and_cross_downstream_expand_to_edges(bag):
    d = bag.get_dag("dependency_helpers")
    assert {t: sorted(d.get_task(t).downstream_task_ids) for t in d.task_ids} == {
        "t1": ["t2", "t3"], "t2": ["t4"], "t3": ["t4"],                     # chain(t1, [t2, t3], t4)
        "t4": ["t6", "t7"], "t5": ["t6", "t7"], "t6": [], "t7": []}         # cross_downstream([t4, t5], [t6, t7])


def test_params_declare_defaults_and_schema(etl):
    assert {k: (p.value, p.schema) for k, p in etl.params.items()} == {
        "n": (5, {"type": "integer", "minimum": 1, "maximum": 100}),
        "label": ("daily", {"enum": ["daily", "weekly"]})}


def test_run_uses_param_defaults_and_conf_overrides(etl):
    run = etl.test()
    assert run.state == "success"
    assert {ti.task_id: ti for ti in run.get_task_instances()}["load"].xcom_pull(task_ids="load") == 100   # sum(0..4)*10

    run = etl.test(run_conf={"n": 3, "label": "weekly"})
    tis = {ti.task_id: ti for ti in run.get_task_instances()}
    assert tis["extract.fetch"].xcom_pull(task_ids="extract.fetch") == [0, 1, 2]
    assert tis["load"].xcom_pull(task_ids="load") == 210                                                  # (0+1+2)*70


def test_invalid_conf_is_rejected_before_any_task_runs(etl):
    from airflow.exceptions import ParamValidationError
    with pytest.raises(ParamValidationError, match="less than the minimum"):
        etl.test(run_conf={"n": 0})
    with pytest.raises(ParamValidationError, match="not one of"):
        etl.test(run_conf={"label": "monthly"})
