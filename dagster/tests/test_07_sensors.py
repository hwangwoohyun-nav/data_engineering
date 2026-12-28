"""notes/07-sensors.md 의 증거. 폴링 센서(cursor/run_key), asset/multi-asset 센서, run status/failure 센서, 동적 파티션 센서."""
import dagster as dg
import pytest

from .conftest import chapter

m = chapter("07_sensors.sensors")
FS = m.FileSystem(files={"a.csv": 1.0, "b.csv": 2.0})


def defs(**extra):
    return dg.Definitions(assets=[m.ch07_processed, m.ch07_report, m.ch07_other, m.ch07_per_file],
                          jobs=[m.ch07_process_job, m.ch07_report_job, m.ch07_per_file_job],
                          sensors=[m.ch07_file_sensor, m.ch07_on_processed, m.ch07_when_both, m.ch07_after_process, m.ch07_alert_on_failure, m.ch07_new_file_partition],
                          resources={"fs": FS}, **extra)


def tick(sensor, instance, cursor=None):
    return sensor.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=defs().get_repository_def(), cursor=cursor, resources={"fs": FS}))


def process(instance, filename):
    return dg.materialize([m.ch07_processed], instance=instance, run_config=dg.RunConfig({"ch07_processed": m.FileConfig(filename=filename)}))


def test_sensor_definition_props_and_direct_invocation():
    s = m.ch07_file_sensor
    assert (s.minimum_interval_seconds, s.job_name, s.default_status, s.sensor_type.value) == (10, "ch07_process_job", dg.DefaultSensorStatus.STOPPED, "STANDARD")
    @dg.sensor(target=m.ch07_process_job)
    def ch07_default():
        return None

    assert ch07_default.minimum_interval_seconds == 30                                                # 기본 30초
    ctx = dg.build_sensor_context(cursor=None)
    reqs = list(m.ch07_file_sensor(ctx, fs=FS))
    assert [(r.run_key, r.tags) for r in reqs] == [("a.csv:1.0", {"file": "a.csv"}), ("b.csv:2.0", {"file": "b.csv"})]
    assert ctx.cursor is None                                                                         # 리소스를 넘기면 context 복사본에서 돌아 원본 cursor 는 그대로

    @dg.sensor(target=m.ch07_process_job)
    def ch07_cursor_only(context):
        context.update_cursor("5")
        return dg.SkipReason("x")

    ctx = dg.build_sensor_context(cursor=None)
    ch07_cursor_only(ctx)
    assert ctx.cursor == "5"                                                                          # 리소스 없이 호출하면 원본에 반영
    assert dg.validate_run_config(defs().resolve_job_def("ch07_process_job"), reqs[0].run_config)
    ctx = dg.build_sensor_context(cursor="2.0")
    assert [type(r).__name__ for r in m.ch07_file_sensor(ctx, fs=FS)] == ["SkipReason"]

    @dg.sensor()
    def ch07_no_target(context):
        return dg.SkipReason("x")                                                                    # 정의는 되지만

    with pytest.raises(dg.DagsterInvalidDefinitionError, match="No job was provided to SensorDefinition"):
        ch07_no_target.job_name                                                                       # job 을 물을 때 실패 (알림만 하는 센서는 RunRequest 를 안 내면 된다)


def test_evaluate_tick_returns_requests_cursor_and_skip(instance):
    res = tick(m.ch07_file_sensor, instance)
    assert [r.run_key for r in res.run_requests] == ["a.csv:1.0", "b.csv:2.0"] and res.cursor == "2.0" and res.skip_message is None
    assert res.run_requests[0].tags["dagster/sensor_name"] == "ch07_file_sensor"                    # tick 이 붙이는 태그
    res = tick(m.ch07_file_sensor, instance, cursor=res.cursor)
    assert res.run_requests == [] and res.skip_message == "새 파일 없음" and res.cursor == "2.0"
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Resource with key 'fs' required by sensor 'ch07_file_sensor' was not provided"):
        m.ch07_file_sensor.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=defs().get_repository_def()))   # 리소스는 직접 준다

    @dg.sensor(target=m.ch07_process_job)
    def ch07_bad(context):
        return dg.RunRequest(run_config={"ops": {"ch07_processed": {"config": {"nope": 1}}}})

    res = ch07_bad.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=defs(sensors=[ch07_bad]).get_repository_def() if False else dg.Definitions(assets=[m.ch07_processed], jobs=[m.ch07_process_job], sensors=[ch07_bad]).get_repository_def()))
    assert len(res.run_requests) == 1                                                                 # run config 검증은 run 생성 때 (tick 은 통과)

    @dg.sensor(target=m.ch07_process_job)
    def ch07_none():
        return None

    res = ch07_none.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=dg.Definitions(assets=[m.ch07_processed], jobs=[m.ch07_process_job], sensors=[ch07_none]).get_repository_def()))
    assert res.run_requests == [] and res.skip_message == "Sensor function returned an empty result"


def test_sensor_with_several_jobs_must_name_the_job(instance):
    @dg.sensor(jobs=[m.ch07_process_job, m.ch07_report_job])
    def ch07_two(context):
        yield dg.RunRequest(job_name="ch07_report_job")
        yield dg.RunRequest(job_name="ch07_process_job", run_config=dg.RunConfig({"ch07_processed": m.FileConfig(filename="m")}))

    @dg.sensor(jobs=[m.ch07_process_job, m.ch07_report_job])
    def ch07_two_bad(context):
        yield dg.RunRequest()

    repo = dg.Definitions(assets=[m.ch07_processed, m.ch07_report], jobs=[m.ch07_process_job, m.ch07_report_job], sensors=[ch07_two, ch07_two_bad]).get_repository_def()
    assert [r.job_name for r in ch07_two.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=repo)).run_requests] == ["ch07_report_job", "ch07_process_job"]
    with pytest.raises(Exception, match="did not specify job_name for the requested run. Expected one of: \\['ch07_process_job', 'ch07_report_job'\\]"):
        ch07_two_bad.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=repo))


def test_asset_sensor_fires_once_per_new_materialization(instance):
    res = tick(m.ch07_on_processed, instance)
    assert res.run_requests == [] and res.skip_message == "No new materialization events found for asset key AssetKey(['ch07_processed'])"
    r = process(instance, "x.csv")
    res = tick(m.ch07_on_processed, instance)
    assert len(res.run_requests) == 1 and res.run_requests[0].tags["source_run"] == r.run_id
    assert res.run_requests[0].job_name is None and m.ch07_on_processed.job_name == "ch07_report_job"   # job 은 센서 정의가 정한다
    assert res.cursor.isdigit()                                                                       # cursor = 이벤트 storage id
    assert tick(m.ch07_on_processed, instance, cursor=res.cursor).run_requests == []                 # 같은 이벤트는 다시 안 본다
    assert (m.ch07_on_processed.sensor_type.value, m.ch07_after_process.sensor_type.value) == ("ASSET", "RUN_STATUS")


def test_multi_asset_sensor_waits_for_every_monitored_asset(instance):
    res = tick(m.ch07_when_both, instance)
    assert res.run_requests == [] and res.skip_message == "기다리는 중: ['ch07_other']"                # processed 는 앞 테스트에서 materialize 됨
    dg.materialize([m.ch07_other], instance=instance)
    res = tick(m.ch07_when_both, instance)
    assert len(res.run_requests) == 1 and res.skip_message is None
    res = tick(m.ch07_when_both, instance, cursor=res.cursor)
    assert res.run_requests == [] and res.skip_message == "기다리는 중: ['ch07_processed', 'ch07_other']"   # advance_all_cursors 뒤엔 둘 다 새 것이어야


def test_run_status_sensor_starts_from_its_first_tick_and_sees_only_later_runs(instance):
    res = tick(m.ch07_after_process, instance)
    assert res.run_requests == [] and res.skip_message.startswith("Initiating ch07_after_process. Set cursor to RunStatusSensorCursor")   # 첫 tick 은 cursor 초기화
    cursor = res.cursor
    process(instance, "y.csv")                                                                        # __ephemeral_asset_job__ 이라 monitored_jobs 밖
    res = tick(m.ch07_after_process, instance, cursor=cursor)
    assert res.run_requests == [] and res.skip_message == "Sensor function returned an empty result"
    r = defs().resolve_job_def("ch07_process_job").execute_in_process(instance=instance, run_config=dg.RunConfig({"ch07_processed": m.FileConfig(filename="z.csv")}))
    res = tick(m.ch07_after_process, instance, cursor=cursor)
    assert [(rr.run_key, rr.tags["source_job"], rr.job_name) for rr in res.run_requests] == [(r.run_id, "ch07_process_job", None)]   # job 은 request_job 으로 정해짐
    assert tick(m.ch07_after_process, instance, cursor=res.cursor).run_requests == []

    ev = [e for e in instance.all_logs(r.run_id) if e.dagster_event and e.dagster_event.event_type == dg.DagsterEventType.RUN_SUCCESS][0]
    ctx = dg.build_run_status_sensor_context(sensor_name="ch07_after_process", dagster_instance=instance, dagster_run=r.dagster_run, dagster_event=ev.dagster_event)
    assert m.ch07_after_process(ctx).tags == {"source_job": "ch07_process_job"}                         # 직접 호출


def test_run_failure_sensor_gets_the_failure_event_and_step_failures(instance):
    @dg.asset
    def ch07_boom(config: m.FileConfig):
        raise ValueError("boom " + config.filename)

    boom_job = dg.define_asset_job("ch07_boom_job", selection=[ch07_boom])
    repo = dg.Definitions(assets=[ch07_boom], jobs=[boom_job], sensors=[m.ch07_alert_on_failure]).get_repository_def()
    res = m.ch07_alert_on_failure.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=repo))
    cursor = res.cursor
    rb = repo.get_job("ch07_boom_job").execute_in_process(instance=instance, run_config=dg.RunConfig({"ch07_boom": m.FileConfig(filename="f")}), raise_on_error=False)
    assert not rb.success
    m.ALERTS.clear()
    res = m.ch07_alert_on_failure.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=repo, cursor=cursor))
    assert m.ALERTS == ["ch07_boom_job: ['ch07_boom']"] and res.run_requests == []

    ev = [e for e in instance.all_logs(rb.run_id) if e.dagster_event and e.dagster_event.event_type == dg.DagsterEventType.RUN_FAILURE][0]
    ctx = dg.build_run_status_sensor_context(sensor_name="ch07_alert_on_failure", dagster_instance=instance, dagster_run=rb.dagster_run, dagster_event=ev.dagster_event).for_run_failure()
    assert ctx.failure_event.event_type_value == "PIPELINE_FAILURE"                                  # 옛 이름이 값에 남아 있다
    assert [e.step_key for e in ctx.get_step_failure_events()] == ["ch07_boom"]
    assert "boom f" in ctx.get_step_failure_events()[0].event_specific_data.error.cause.message


def test_sensor_result_can_add_dynamic_partitions_and_request_their_runs(instance):
    assert instance.get_dynamic_partitions("ch07_files") == []
    with pytest.raises(Exception, match="not available to load partitions"):
        tick(m.ch07_new_file_partition, instance)                                                     # evaluate_tick 은 파티션 추가를 적용하지 않고 run 요청의 키부터 검증한다
    res = m.ch07_new_file_partition(dg.build_sensor_context(instance=instance), fs=FS)              # 직접 호출 → SensorResult
    assert [r.partition_key for r in res.run_requests] == ["a.csv", "b.csv"]
    assert [(d.partitions_def_name, d.partition_keys) for d in res.dynamic_partitions_requests] == [("ch07_files", ["a.csv", "b.csv"])]
    for req in res.dynamic_partitions_requests:
        instance.add_dynamic_partitions(req.partitions_def_name, req.partition_keys)                # daemon 이 하는 일
    assert instance.get_dynamic_partitions("ch07_files") == ["a.csv", "b.csv"]
    assert defs().resolve_job_def("ch07_per_file_job").execute_in_process(partition_key="a.csv", instance=instance).asset_value("ch07_per_file") == "a.csv"
    res = tick(m.ch07_new_file_partition, instance)
    assert res.run_requests == [] and res.skip_message == "새 파티션 없음"

    @dg.sensor(target=m.ch07_process_job)
    def ch07_observe(context):
        return dg.SensorResult(skip_reason="관찰만", cursor="c1", asset_events=[dg.AssetObservation(asset_key="ch07_external", metadata={"rows": 5})])

    res = ch07_observe.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=dg.Definitions(assets=[m.ch07_processed], jobs=[m.ch07_process_job], sensors=[ch07_observe]).get_repository_def()))
    assert (res.skip_message, res.cursor, [type(e).__name__ for e in res.asset_events]) == ("관찰만", "c1", ["AssetObservation"])
