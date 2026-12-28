"""notes/06-schedules.md 의 증거. 스케줄 정의, cron/timezone 검증, 평가(RunRequest/SkipReason), 파티션 스케줄, 리소스."""
import datetime as dt

import dagster as dg
import pytest

from .conftest import chapter

m = chapter("06_schedules.schedules")
UTC = dt.timezone.utc


def defs():
    return dg.Definitions(assets=[m.ch06_daily_report, m.ch06_cleanup, m.ch06_daily_sales], jobs=[m.ch06_sales_job],
                          schedules=[m.ch06_basic_schedule, m.ch06_report_schedule, m.ch06_fanout_schedule, m.ch06_sales_schedule, m.ch06_sales_late_schedule],
                          resources={"formatter": m.DateFormatter()})


def tick(schedule, at, instance):
    repo = defs().get_repository_def()
    sd = repo.get_schedule_def(schedule.name)                       # 파티션 스케줄은 Definitions 안에서 해석된 뒤에야 cron 이 있다
    ctx = dg.build_schedule_context(instance=instance, scheduled_execution_time=at, repository_def=repo, resources={"formatter": m.DateFormatter()})   # 리소스는 테스트가 직접 준다
    return sd.evaluate_tick(ctx)


def test_schedule_definition_validates_cron_and_timezone_at_definition_time():
    s = m.ch06_basic_schedule
    assert (s.cron_schedule, s.execution_timezone, s.job_name, s.default_status) == ("0 3 * * *", "Asia/Seoul", "__anonymous_asset_job_ch06_basic_schedule", dg.DefaultScheduleStatus.STOPPED)
    auto = dg.ScheduleDefinition(job=m.ch06_sales_job, cron_schedule="@daily")
    assert (auto.name, auto.cron_schedule, auto.execution_timezone) == ("ch06_sales_job_schedule", "@daily", None)      # tz 없으면 UTC
    assert dg.ScheduleDefinition(name="x", cron_schedule=["0 9 * * 1", "0 18 * * 5"], target="*").cron_schedule == ["0 9 * * 1", "0 18 * * 5"]
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Found invalid cron schedule '0 9 \\* \\*'"):
        dg.ScheduleDefinition(name="x", cron_schedule="0 9 * *", target="*")
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Invalid execution timezone Asia/Nowhere"):
        dg.ScheduleDefinition(name="x", cron_schedule="0 9 * * *", target="*", execution_timezone="Asia/Nowhere")
    assert sorted(j.name for j in defs().resolve_all_job_defs()) == ["__ASSET_JOB", "__anonymous_asset_job_ch06_basic_schedule", "__anonymous_asset_job_ch06_fanout_schedule", "__anonymous_asset_job_ch06_report_schedule", "ch06_sales_job"]


def test_schedule_function_can_be_called_directly_with_a_built_context():
    ctx = dg.build_schedule_context(scheduled_execution_time=dt.datetime(2026, 12, 22, 1, 0))
    rr = m.ch06_report_schedule(ctx, formatter=m.DateFormatter(fmt="%d/%m"))
    assert isinstance(rr, dg.RunRequest) and rr.run_key == "22/12" and rr.tags == {"date": "22/12"}
    assert rr.run_config["ops"] == {"ch06_daily_report": {"config": {"day": "22/12"}}}
    assert dg.validate_run_config(defs().resolve_job_def(m.ch06_report_schedule.job_name), rr.run_config)
    skip = m.ch06_report_schedule(dg.build_schedule_context(scheduled_execution_time=dt.datetime(2026, 12, 27, 1, 0)), formatter=m.DateFormatter())
    assert isinstance(skip, dg.SkipReason) and skip.skip_message == "일요일은 건너뜀"


def test_evaluate_tick_resolves_resources_and_the_run_request_executes(instance):
    res = tick(m.ch06_report_schedule, dt.datetime(2026, 12, 22, 1, 0), instance)
    assert [r.run_key for r in res.run_requests] == ["2026-12-22"] and res.skip_message is None
    rr = res.run_requests[0]
    r = defs().resolve_job_def(m.ch06_report_schedule.job_name).execute_in_process(run_config=rr.run_config, tags=rr.tags, instance=instance)
    assert r.success and r.asset_value("ch06_daily_report") == "report for 2026-12-22" and r.dagster_run.tags["date"] == "2026-12-22"
    res = tick(m.ch06_report_schedule, dt.datetime(2026, 12, 27, 1, 0), instance)
    assert res.run_requests == [] and res.skip_message == "일요일은 건너뜀"
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Resource with key 'formatter' required by schedule 'ch06_report_schedule' was not provided"):
        m.ch06_report_schedule.evaluate_tick(dg.build_schedule_context(instance=instance, scheduled_execution_time=dt.datetime(2026, 12, 22),
                                                                       repository_def=dg.Definitions(assets=[m.ch06_daily_report], schedules=[m.ch06_report_schedule]).get_repository_def()))
    res = tick(m.ch06_fanout_schedule, dt.datetime(2026, 12, 22, 2, 0), instance)
    assert [(r.run_key, r.tags["region"]) for r in res.run_requests] == [("2026-12-22-kr", "kr"), ("2026-12-22-us", "us")]


def test_should_execute_and_default_status():
    s = dg.ScheduleDefinition(name="ch06_gated", cron_schedule="* * * * *", target=[m.ch06_cleanup], should_execute=lambda ctx: False)
    with dg.DagsterInstance.ephemeral() as inst:
        res = s.evaluate_tick(dg.build_schedule_context(instance=inst, repository_def=dg.Definitions(assets=[m.ch06_cleanup], schedules=[s]).get_repository_def()))
    assert res.run_requests == [] and res.skip_message == "should_execute function for ch06_gated returned false."
    assert dg.ScheduleDefinition(name="ch06_on", cron_schedule="* * * * *", target="*", default_status=dg.DefaultScheduleStatus.RUNNING).default_status == dg.DefaultScheduleStatus.RUNNING


def test_partitioned_schedule_takes_cron_and_timezone_from_the_partitions_and_requests_the_last_closed_partition(instance):
    repo = defs().get_repository_def()
    assert type(m.ch06_sales_schedule).__name__ == "UnresolvedPartitionedAssetScheduleDefinition"       # Definitions 밖에선 cron 이 없다
    sd = repo.get_schedule_def("ch06_sales_job_schedule")
    assert (sd.cron_schedule, sd.execution_timezone, sd.job_name) == ("0 6 * * *", "Asia/Seoul", "ch06_sales_job")
    assert repo.get_schedule_def("ch06_sales_late_schedule").cron_schedule == "30 8 * * *"

    kst = dt.timezone(dt.timedelta(hours=9))
    res = tick(m.ch06_sales_schedule, dt.datetime(2026, 12, 22, 6, 0, tzinfo=kst), instance)
    assert [(r.partition_key, r.run_key, r.tags["dagster/partition"]) for r in res.run_requests] == [("2026-12-21", "2026-12-21", "2026-12-21")]   # 방금 닫힌 창
    res = tick(m.ch06_sales_late_schedule, dt.datetime(2026, 12, 22, 8, 30, tzinfo=kst), instance)
    assert [r.partition_key for r in res.run_requests] == ["2026-12-21"]
    res = tick(m.ch06_sales_schedule, dt.datetime(2026, 12, 20, 6, 0, tzinfo=kst), instance)
    assert res.run_requests == [] and res.skip_message == "The job's PartitionsDefinition has no partitions"   # 첫 창이 아직 안 닫힘
    assert m.daily_kst.get_partition_keys() == ["2026-12-20", "2026-12-21"]                                # 12-22 창은 end_date(12-23 00:00) 를 넘어 제외
    res = tick(m.ch06_sales_schedule, dt.datetime(2026, 12, 25, 6, 0, tzinfo=kst), instance)
    assert [r.partition_key for r in res.run_requests] == ["2026-12-21"]                                  # end_date 뒤엔 마지막 파티션을 또 요청

    rr = tick(m.ch06_sales_schedule, dt.datetime(2026, 12, 22, 6, 0, tzinfo=kst), instance).run_requests[0]
    r = defs().resolve_job_def("ch06_sales_job").execute_in_process(partition_key=rr.partition_key, instance=instance)
    assert r.asset_value("ch06_daily_sales") == "2026-12-21"

    hourly = dg.HourlyPartitionsDefinition(start_date="2026-12-20-00:00", minute_offset=15)

    @dg.asset(partitions_def=hourly)
    def ch06_hourly(context):
        return 1

    hj = dg.define_asset_job("ch06_hourly_job", selection=[ch06_hourly])
    hs = dg.build_schedule_from_partitioned_job(hj)
    rh = dg.Definitions(assets=[ch06_hourly], jobs=[hj], schedules=[hs]).get_repository_def().get_schedule_def(hs.name)
    assert (rh.cron_schedule, rh.execution_timezone) == ("15 * * * *", "UTC")


def test_partitioned_op_job_schedule_fills_run_config_from_the_partition():
    class DateConfig(dg.Config):
        date: str

    @dg.op
    def ch06_op(config: DateConfig):
        return config.date

    @dg.daily_partitioned_config(start_date="2026-12-20", hour_offset=2)
    def ch06_config(start, _end):
        return {"ops": {"ch06_op": {"config": {"date": start.strftime("%Y-%m-%d")}}}}

    @dg.job(config=ch06_config)
    def ch06_op_job():
        ch06_op()

    s = dg.build_schedule_from_partitioned_job(ch06_op_job)
    assert isinstance(s, dg.ScheduleDefinition) and (s.cron_schedule, s.execution_timezone) == ("0 2 * * *", "UTC")   # op job 은 바로 해석된다
    with dg.DagsterInstance.ephemeral() as inst:
        res = s.evaluate_tick(dg.build_schedule_context(instance=inst, scheduled_execution_time=dt.datetime(2026, 12, 22, 2, 0, tzinfo=UTC),
                                                        repository_def=dg.Definitions(jobs=[ch06_op_job], schedules=[s]).get_repository_def()))
    assert [(r.partition_key, r.run_config) for r in res.run_requests] == [("2026-12-21", {"ops": {"ch06_op": {"config": {"date": "2026-12-21"}}}})]


def test_cron_iterator_shows_next_ticks_in_the_schedule_timezone():
    from dagster._utils.schedules import cron_string_iterator

    start = dt.datetime(2026, 12, 22, tzinfo=UTC).timestamp()
    nxt = [t.isoformat() for t, _ in zip(cron_string_iterator(start, "0 9 * * *", "Asia/Seoul"), range(2))]
    assert nxt == ["2026-12-22T09:00:00+09:00", "2026-12-23T09:00:00+09:00"]
