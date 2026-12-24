"""notes/13-delta-pipeline.md (deltalake/notes/14-airflow.md) 의 증거. 생산 DAG → Asset 이벤트(버전 범위) → 소비 DAG 가 CDF 로 증분 읽기."""
import pytest
from airflow import settings
from airflow.models import DagBag
from airflow.models.asset import AssetEvent, AssetModel
from deltalake import DeltaTable

from conftest import DAGS


@pytest.fixture(scope="module")
def bag():
    b = DagBag(dag_folder=str(DAGS))
    assert b.import_errors == {}, b.import_errors
    return b


def events():
    with settings.Session() as s:
        return [e.extra for e in s.query(AssetEvent).join(AssetModel, AssetEvent.asset_id == AssetModel.id)
                .filter(AssetModel.name == "delta_orders").order_by(AssetEvent.timestamp).all()]


def xcom(run, task_id):
    return next(t for t in run.get_task_instances() if t.task_id == task_id).xcom_pull(task_ids=task_id)


def produce(bag, table, batch, rows):
    run = bag.get_dag("delta_producer").test(run_conf={"table": table, "batch": batch, "rows": rows})
    assert run.state == "success"
    return xcom(run, "upsert_batch")


def test_producer_creates_the_table_and_announces_the_version_range(bag, tmp_path):
    table = str(tmp_path / "orders")
    n = len(events())
    out = produce(bag, table, 1, [{"id": 1, "amount": 10}, {"id": 2, "amount": 20}])
    assert out == {"batch": 1, "from_version": 0, "to_version": 0}
    assert DeltaTable(table).count() == 2 and DeltaTable(table).transaction_version("orders_loader") == 1
    assert events()[n:] == [{"table": table, "from_version": 0, "to_version": 0}]


def test_consumer_reads_only_the_announced_cdf_range(bag, tmp_path):
    table = str(tmp_path / "orders")
    produce(bag, table, 1, [{"id": 1, "amount": 10}, {"id": 2, "amount": 20}])
    produce(bag, table, 2, [{"id": 2, "amount": 25}, {"id": 3, "amount": 30}])          # update 2, insert 3
    assert events()[-1] == {"table": table, "from_version": 1, "to_version": 1}
    run = bag.get_dag("delta_consumer").test()
    assert run.state == "success"
    out = xcom(run, "apply_changes")
    assert out == {"changes": 3, "range": [1, 1], "state": {"2": 25, "3": 30}}         # pre/post image + insert, v0 은 안 읽는다. 키가 str 인 것은 XCom 이 JSON 이라서


def test_rerunning_a_batch_writes_nothing_but_still_emits_an_event(bag, tmp_path):
    table = str(tmp_path / "orders")
    produce(bag, table, 1, [{"id": 1, "amount": 10}])
    produce(bag, table, 2, [{"id": 1, "amount": 11}])
    v = DeltaTable(table).version()
    out = produce(bag, table, 2, [{"id": 1, "amount": 11}])                             # 같은 배치 재실행 (Airflow retry 상황)
    assert out == {"batch": 2, "from_version": v + 1, "to_version": v} and DeltaTable(table).version() == v   # 쓰지 않았다
    assert events()[-1] == {"table": table, "from_version": v + 1, "to_version": v}     # 그래도 이벤트는 난다 (빈 범위)
    run = bag.get_dag("delta_consumer").test()
    assert xcom(run, "apply_changes") == {"changes": 0, "state": {}}


def test_consumer_is_scheduled_by_the_asset_not_by_time(bag):
    dag = bag.get_dag("delta_consumer")
    assert type(dag.timetable).__name__ == "AssetTriggeredTimetable"
    assert [a.name for a in dag.timetable.asset_condition.objects] == ["delta_orders"]
