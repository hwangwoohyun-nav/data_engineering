"""notes/05-assets.md 의 증거. dag.test() 가 남기는 Asset/AssetEvent 를 메타데이터 DB 에서 직접 확인한다."""
import pytest
from airflow import settings
from airflow.models import DagBag
from airflow.models.asset import AssetDagRunQueue, AssetEvent, AssetModel, DagScheduleAssetReference

from conftest import DAGS


@pytest.fixture(scope="module")
def bag():
    b = DagBag(dag_folder=str(DAGS))
    assert b.import_errors == {}, b.import_errors
    return b


def raw_events():
    with settings.Session() as s:
        return [(e.extra, e.source_dag_id, e.source_task_id)
                for e in s.query(AssetEvent).join(AssetModel, AssetEvent.asset_id == AssetModel.id).filter(AssetModel.name == "raw_orders")
                .order_by(AssetEvent.timestamp).all()]


def test_schedule_with_assets_becomes_an_asset_triggered_timetable(bag):
    kinds = {d: type(bag.get_dag(d).timetable).__name__
             for d in ("produce_raw", "clean_on_raw", "report_when_both", "report_when_any", "daily_summary")}
    assert kinds == {"produce_raw": "NullTimetable", "clean_on_raw": "AssetTriggeredTimetable",
                     "report_when_both": "AssetTriggeredTimetable", "report_when_any": "AssetTriggeredTimetable",
                     "daily_summary": "NullTimetable"}


def test_and_or_conditions_become_asset_all_and_asset_any(bag):
    both = bag.get_dag("report_when_both").timetable.asset_condition
    any_ = bag.get_dag("report_when_any").timetable.asset_condition
    single = bag.get_dag("clean_on_raw").timetable.asset_condition
    assert type(both).__name__ == "AssetAll"                                     # raw & clean
    assert type(any_).__name__ == "AssetAny"                                     # raw | clean
    assert (type(single).__name__, [a.name for a in single.objects]) == ("AssetAll", ["raw_orders"])   # [raw] 도 AssetAll
    assert [a.name for a in both.objects] == [a.name for a in any_.objects] == ["raw_orders", "clean_orders"]


def test_asset_decorator_makes_dag_task_and_asset_share_one_name(bag):
    dag = bag.get_dag("daily_summary")
    assert dag.task_ids == ["daily_summary"]
    outlets = dag.get_task("daily_summary").outlets
    assert [(a.name, a.uri) for a in outlets] == [("daily_summary", "daily_summary")]


def test_producer_run_records_an_asset_event_with_extra(bag, tmp_path):
    before = len(raw_events())
    run = bag.get_dag("produce_raw").test(run_conf={"state_dir": str(tmp_path)})
    assert run.state == "success"
    events = raw_events()
    assert len(events) == before + 1
    assert events[-1] == ({"rows": 3, "path": str(tmp_path)}, "produce_raw", "write_raw")   # outlet_events[raw].extra
    with settings.Session() as s:
        names = {a.name for a in s.query(AssetModel).all()}
    assert {"raw_orders", "clean_orders", "daily_summary"} <= names                        # Asset 자체도 DB 에 등록된다


def test_consumer_reads_the_latest_producer_extra_via_inlet_events(bag, tmp_path):
    run = bag.get_dag("clean_on_raw").test(run_conf={"state_dir": str(tmp_path)})
    assert run.state == "success"
    ti = next(t for t in run.get_task_instances() if t.task_id == "clean_rows")
    result = ti.xcom_pull(task_ids="clean_rows")
    assert result["rows"] == 3                                 # 생산자가 실은 extra 를 inlet_events[raw][-1] 로 읽었다
    assert result["n_events"] == len(raw_events())             # inlet_events 는 DB 의 전체 이벤트 이력이다
    with settings.Session() as s:                              # 소비자도 outlets=[clean] 이라 clean 이벤트를 남긴다
        clean_sources = [e.source_dag_id for e in s.query(AssetEvent).join(AssetModel, AssetEvent.asset_id == AssetModel.id).filter(AssetModel.name == "clean_orders")]
    assert "clean_on_raw" in clean_sources


def test_dag_test_registers_dependencies_but_only_the_scheduler_queues_consumers(bag):
    with settings.Session() as s:
        raw_id = s.query(AssetModel).filter_by(name="raw_orders").one().id
        consumers = {r.dag_id for r in s.query(DagScheduleAssetReference).filter_by(asset_id=raw_id)}
        queued = [q.target_dag_id for q in s.query(AssetDagRunQueue).all()]
    assert consumers == {"clean_on_raw", "report_when_both", "report_when_any"}   # "raw 가 바뀌면 누가 도는가" 가 DB 에 있다
    assert queued == []                                        # 실제 트리거(큐 적재 → DagRun 생성)는 스케줄러가 한다
