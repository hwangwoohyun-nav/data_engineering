"""notes/05-partitions.md 의 증거. 파티션 정의/키, 파티션 materialize 와 run 태그, 범위 run, 파티션 간 의존, 동적 파티션, op job 파티션."""
import datetime as dt
import os

import dagster as dg
import pytest

from .conftest import chapter

m = chapter("05_partitions.partitions")
RANGE_START, RANGE_END = "dagster/asset_partition_range_start", "dagster/asset_partition_range_end"


# ---- 정의와 키 ----
def test_time_partition_keys_and_windows():
    assert m.daily.get_partition_keys() == ["2026-12-20", "2026-12-21", "2026-12-22"]   # end_date 배타
    assert m.daily.get_last_partition_key() == "2026-12-22"
    w = m.daily.time_window_for_partition_key("2026-12-21")
    assert (w.start, w.end) == (dt.datetime(2026, 12, 21, tzinfo=dt.timezone.utc), dt.datetime(2026, 12, 22, tzinfo=dt.timezone.utc))
    assert m.daily.has_partition_key("2026-12-21") and not m.daily.has_partition_key("2026-12-26")
    assert m.daily.get_partition_key_for_timestamp(dt.datetime(2026, 12, 21, 15, tzinfo=dt.timezone.utc).timestamp()) == "2026-12-21"
    assert m.daily.get_partition_keys_in_range(dg.PartitionKeyRange("2026-12-21", "2026-12-22")) == ["2026-12-21", "2026-12-22"]

    open_ended = dg.DailyPartitionsDefinition(start_date="2026-12-20")
    assert open_ended.get_partition_keys(current_time=dt.datetime(2026, 12, 28, 10))[-1] == "2026-12-27"   # 끝나지 않은 오늘 창은 없다
    assert m.hourly.get_partition_keys()[:2] == ["2026-12-20-00:00", "2026-12-20-01:00"] and len(m.hourly.get_partition_keys()) == 72
    assert dg.WeeklyPartitionsDefinition(start_date="2026-12-01", end_date="2026-12-28").get_partition_keys() == ["2026-12-06", "2026-12-13", "2026-12-20"]   # 일요일 시작
    assert dg.MonthlyPartitionsDefinition(start_date="2026-10-01", end_date="2027-01-01").get_partition_keys() == ["2026-10-01", "2026-11-01"]
    assert dg.DailyPartitionsDefinition(start_date="20261220", end_date="20261223", fmt="%Y%m%d").get_partition_keys() == ["20261220", "20261221", "20261222"]
    seoul = dg.DailyPartitionsDefinition(start_date="2026-12-20", timezone="Asia/Seoul", hour_offset=9)
    w = seoul.time_window_for_partition_key("2026-12-21")
    assert (w.start.hour, str(w.start.tzinfo)) == (9, "Asia/Seoul")


def test_static_and_multi_partition_keys():
    assert m.regions.get_partition_keys() == ["us", "eu", "jp"] and not m.regions.has_partition_key("kr")
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Partition keys must be unique"):
        dg.StaticPartitionsDefinition(["us", "us"])
    assert dg.StaticPartitionsDefinition(["north america", "a-b", "a/b"]).get_partition_keys() == ["north america", "a-b", "a/b"]   # 키 문자 제한 없음
    assert len(m.daily_region.get_partition_keys()) == 9                                  # 3 일 × 3 지역
    assert m.daily_region.get_partition_keys()[:3] == ["2026-12-20|us", "2026-12-20|eu", "2026-12-20|jp"]
    key = dg.MultiPartitionKey({"date": "2026-12-21", "region": "eu"})
    assert str(key) == "2026-12-21|eu" and key.keys_by_dimension == {"date": "2026-12-21", "region": "eu"}
    assert m.daily_region.has_partition_key("2026-12-21|eu") and not m.daily_region.has_partition_key("eu|2026-12-21")   # 차원 이름 알파벳 순


# ---- materialize ----
def test_materialize_one_partition_tags_the_run_and_stores_per_partition(instance):
    for h in m.hourly.get_partition_keys():
        assert dg.materialize([m.ch05_hourly_events], partition_key=h, instance=instance).success
    r = dg.materialize([m.ch05_hourly_events, m.ch05_daily_events], partition_key="2026-12-21", instance=instance, selection=[m.ch05_daily_events])
    assert r.dagster_run.tags["dagster/partition"] == "2026-12-21"
    assert r.asset_value("ch05_daily_events") == [f"2026-12-21-{h:02d}:00" for h in range(24)]        # daily ← hourly 24 개
    assert sorted(os.listdir(os.path.join(instance.storage_directory(), "ch05_hourly_events")))[:2] == ["2026-12-20-00:00", "2026-12-20-01:00"]
    with pytest.raises(dg.DagsterInvariantViolationError, match="Cannot access partition_key for a non-partitioned run"):
        dg.materialize([m.ch05_hourly_events], instance=instance)
    with pytest.raises(dg.DagsterUnknownPartitionError, match="Could not find a partition with key `2026-12-26-00:00`"):
        dg.materialize([m.ch05_hourly_events], partition_key="2026-12-26-00:00", instance=instance)
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Failed to resolve asset job"):
        dg.materialize([m.ch05_daily_range, m.ch05_sales], partition_key="2026-12-21", instance=instance)   # 한 run 에 다른 partitions_def 불가

    short_hourly = dg.HourlyPartitionsDefinition(start_date="2026-12-20-00:00", end_date="2026-12-21-00:00")

    @dg.asset(partitions_def=short_hourly)
    def ch05_short(context):
        return 1

    @dg.asset(partitions_def=m.daily)
    def ch05_daily_of_short(ch05_short):
        return 1

    with pytest.raises(dg.DagsterInvariantViolationError, match="depends on invalid partitions"):
        dg.materialize([ch05_short, ch05_daily_of_short], partition_key="2026-12-21", instance=instance, selection=[ch05_daily_of_short])   # 상류 범위 밖


def test_partition_mappings_decide_which_upstream_partitions_load(instance):
    for d in m.daily.get_partition_keys():
        dg.materialize([m.ch05_hourly_events, m.ch05_daily_events], partition_key=d, instance=instance, selection=[m.ch05_daily_events])
    assert sorted(instance.get_materialized_partitions(dg.AssetKey("ch05_daily_events"))) == m.daily.get_partition_keys()
    assets = [m.ch05_hourly_events, m.ch05_daily_events, m.ch05_yesterday_count, m.ch05_all_days, m.ch05_latest_day]   # 입력 asset 은 목록에 있어야 한다 (selection 으로 실행 범위만 좁힌다)
    r = dg.materialize(assets, partition_key="2026-12-22", instance=instance, selection=[m.ch05_yesterday_count])
    assert r.asset_value("ch05_yesterday_count") == {"date": "2026-12-22", "upstream": ["2026-12-21"], "count": 24}
    r = dg.materialize(assets, partition_key="2026-12-20", instance=instance, selection=[m.ch05_yesterday_count])
    assert r.asset_value("ch05_yesterday_count") == {"date": "2026-12-20", "upstream": [], "count": None}   # 시작 전 날짜는 입력 None, 실패 아님
    assert dg.materialize(assets, instance=instance, selection=[m.ch05_all_days]).asset_value("ch05_all_days") == m.daily.get_partition_keys()
    assert dg.materialize(assets, instance=instance, selection=[m.ch05_latest_day]).asset_value("ch05_latest_day") == [f"2026-12-22-{h:02d}:00" for h in range(24)]

    @dg.asset
    def ch05_lookup():
        return {"x": 1}

    @dg.asset(partitions_def=m.daily)
    def ch05_uses_lookup(context, ch05_lookup):
        return (context.partition_key, ch05_lookup)

    assert dg.materialize([ch05_lookup, ch05_uses_lookup], partition_key="2026-12-22", instance=instance).asset_value("ch05_uses_lookup") == ("2026-12-22", {"x": 1})

    continents = dg.StaticPartitionsDefinition(["america", "europe", "asia"])

    @dg.asset(partitions_def=m.regions)
    def ch05_region(context):
        return context.partition_key

    @dg.asset(partitions_def=continents, ins={"ch05_region": dg.AssetIn(partition_mapping=dg.StaticPartitionMapping({"us": "america", "eu": "europe", "jp": "asia"}))})
    def ch05_continent(ch05_region):
        return ch05_region

    for k in m.regions.get_partition_keys():
        dg.materialize([ch05_region], partition_key=k, instance=instance)
    assert dg.materialize([ch05_region, ch05_continent], partition_key="asia", instance=instance, selection=[ch05_continent]).asset_value("ch05_continent") == "jp"


def test_multi_partitions_tag_each_dimension_and_map_to_single(instance):
    for region in m.regions.get_partition_keys():
        r = dg.materialize([m.ch05_sales], partition_key=dg.MultiPartitionKey({"date": "2026-12-21", "region": region}), instance=instance)
    assert r.asset_value("ch05_sales") == {"date": "2026-12-21", "region": "jp"}
    assert r.dagster_run.tags["dagster/partition"] == "2026-12-21|jp" and r.dagster_run.tags["dagster/partition/region"] == "jp"
    assert dg.materialize([m.ch05_sales], partition_key="2026-12-21|us", instance=instance).success          # 문자열 키도 된다
    assert sorted(os.listdir(os.path.join(instance.storage_directory(), "ch05_sales", "2026-12-21"))) == ["eu", "jp", "us"]
    r = dg.materialize([m.ch05_sales, m.ch05_sales_by_day], partition_key="2026-12-21", instance=instance, selection=[m.ch05_sales_by_day])
    assert r.asset_value("ch05_sales_by_day") == ["2026-12-21|eu", "2026-12-21|jp", "2026-12-21|us"]


def test_range_run_materializes_many_partitions_in_one_run(instance):
    r = dg.materialize([m.ch05_daily_range], instance=instance, tags={RANGE_START: "2026-12-21", RANGE_END: "2026-12-22"})
    assert [e.event_specific_data.materialization.partition for e in r.get_asset_materialization_events()] == ["2026-12-21", "2026-12-22"]
    assert sorted(instance.get_materialized_partitions(dg.AssetKey("ch05_daily_range"))) == ["2026-12-21", "2026-12-22"]
    assert dg.BackfillPolicy.multi_run(max_partitions_per_run=2).max_partitions_per_run == 2 and dg.BackfillPolicy.single_run().max_partitions_per_run is None

    @dg.asset(partitions_def=m.daily, backfill_policy=dg.BackfillPolicy.single_run())
    def ch05_range_key(context: dg.AssetExecutionContext) -> None:
        context.partition_key

    @dg.asset(partitions_def=m.daily, backfill_policy=dg.BackfillPolicy.single_run())
    def ch05_range_value(context: dg.AssetExecutionContext):
        return 1

    @dg.asset(partitions_def=m.daily)
    def ch05_range_no_policy(context: dg.AssetExecutionContext) -> None:
        assert context.partition_keys == ["2026-12-21", "2026-12-22"]

    tags = {RANGE_START: "2026-12-21", RANGE_END: "2026-12-22"}
    r = dg.materialize([ch05_range_key], instance=instance, tags=tags, raise_on_error=False)
    assert "Cannot access partition_key for a partitioned run with a range of partitions" in r.get_step_failure_events()[0].event_specific_data.error.message
    r = dg.materialize([ch05_range_value], instance=instance, tags=tags, raise_on_error=False)
    assert "does not support persisting an output associated with multiple partitions" in r.get_step_failure_events()[0].event_specific_data.error.cause.message
    r = dg.materialize([ch05_range_no_policy], instance=instance, tags=tags)
    assert r.success and len(r.get_asset_materialization_events()) == 2                   # 정책 없이도 범위 run 자체는 된다 (정책은 backfill 분할 규칙)


def test_dynamic_partitions_live_in_the_instance(instance):
    assert m.dynamic_regions.get_partition_keys(dynamic_partitions_store=instance) == []
    instance.add_dynamic_partitions("ch05_regions", ["kr", "us"])
    assert m.dynamic_regions.get_partition_keys(dynamic_partitions_store=instance) == ["kr", "us"]
    assert instance.has_dynamic_partition("ch05_regions", "kr")
    assert dg.materialize([m.ch05_dynamic_region], partition_key="kr", instance=instance).asset_value("ch05_dynamic_region") == "kr"
    with pytest.raises(dg.DagsterUnknownPartitionError, match="Could not find a partition with key `jp`"):
        dg.materialize([m.ch05_dynamic_region], partition_key="jp", instance=instance)
    instance.delete_dynamic_partition("ch05_regions", "us")
    assert m.dynamic_regions.get_partition_keys(dynamic_partitions_store=instance) == ["kr"]
    assert m.dynamic_regions.build_add_request(["jp"]).partition_keys == ["jp"]          # 센서가 돌려주는 요청 (07장)


def test_partitioned_op_job_maps_key_to_run_config_and_asset_job_infers_partitions(instance):
    r = m.ch05_partitioned_job.execute_in_process(partition_key="2026-12-22", instance=instance)
    assert r.output_for_node("ch05_process_date") == "2026-12-22"
    assert r.dagster_run.tags["dagster/partition"] == "2026-12-22" and r.dagster_run.tags["dagster/partition_set"] == "ch05_partitioned_job_partition_set"
    assert m.ch05_daily_config.get_run_config_for_partition_key("2026-12-22") == {"ops": {"ch05_process_date": {"config": {"date": "2026-12-22"}}}}
    assert m.ch05_partitioned_job.partitions_def.get_partition_keys()[:2] == ["2026-12-20", "2026-12-21"]
    mixed = dg.define_asset_job("ch05_mixed_job", selection=[m.ch05_hourly_events, m.ch05_daily_events])
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Failed to resolve asset job ch05_mixed_job"):
        dg.Definitions(assets=[m.ch05_hourly_events, m.ch05_daily_events], jobs=[mixed]).resolve_job_def("ch05_mixed_job")   # hourly + daily 를 한 job 에 → 해석 실패 (코드 위치 로드도 실패)
    defs = dg.Definitions(assets=[m.ch05_hourly_events, m.ch05_daily_events], jobs=[m.ch05_daily_job])
    assert defs.resolve_job_def("ch05_daily_job").partitions_def.get_partition_keys() == m.daily.get_partition_keys()


def test_rematerializing_a_partition_appends_an_event_but_overwrites_storage(instance):
    def count():
        return len(instance.get_event_records(dg.EventRecordsFilter(dg.DagsterEventType.ASSET_MATERIALIZATION, asset_key=dg.AssetKey("ch05_hourly_events"), asset_partitions=["2026-12-20-05:00"])))

    before = count()
    dg.materialize([m.ch05_hourly_events], partition_key="2026-12-20-05:00", instance=instance)
    dg.materialize([m.ch05_hourly_events], partition_key="2026-12-20-05:00", instance=instance)
    assert count() == before + 2                                                          # 이벤트는 쌓이고
    assert instance.get_latest_materialization_event(dg.AssetKey("ch05_hourly_events")).asset_materialization.partition == "2026-12-20-05:00"
    assert instance.get_materialized_partitions(dg.AssetKey("ch05_hourly_events")) == set(m.hourly.get_partition_keys())   # 파티션 상태는 집합
