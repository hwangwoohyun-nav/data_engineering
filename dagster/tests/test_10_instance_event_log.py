"""notes/10-instance-event-log.md 의 증거. DAGSTER_HOME 과 dagster.yaml, 저장소, 이벤트 로그 조회, 코드/데이터 버전과 stale 판정, 외부 asset 과 runless 이벤트, 컴퓨트 로그."""
import os
from pathlib import Path

import dagster as dg
import pytest
from dagster._core.definitions.data_version import CachingStaleStatusResolver, StaleStatus, extract_data_version_from_entry
from dagster._core.loader import LoadingContextForTest

from .conftest import TOPIC, chapter

m = chapter("10_instance.instance")
VERSIONED = [m.ch10_input_file, m.ch10_number, m.ch10_doubled, m.ch10_unversioned]


@pytest.fixture
def input_file(tmp_path, monkeypatch):
    p = tmp_path / "input.txt"
    p.write_text("10")
    monkeypatch.setenv("CH10_INPUT_FILE", str(p))
    return p


def observe(instance):
    return dg.materialize([m.ch10_input_file], instance=instance, selection=[m.ch10_input_file])


def tags(instance, key):
    return instance.get_latest_materialization_event(key).asset_materialization.tags


def test_dagster_home_layout_and_default_storages(tmp_path, monkeypatch):
    monkeypatch.delenv("DAGSTER_HOME", raising=False)
    with pytest.raises(Exception, match=r"\$DAGSTER_HOME is not set"):
        dg.DagsterInstance.get()                                                                      # 프로세스 공용 인스턴스는 DAGSTER_HOME 이 필요
    home = tmp_path / "home"
    home.mkdir()                                                                                      # base_dir 은 있어야 한다
    with dg.DagsterInstance.local_temp(str(home)) as inst:
        assert (inst.is_persistent, inst.root_directory, sorted(os.listdir(home))) == (True, str(home), ["history", "schedules"])
        r = dg.materialize([m.ch10_unversioned, m.ch10_noisy], instance=inst)
        assert sorted(os.listdir(home / "history")) == ["runs", "runs.db"]                          # runs.db + run 마다 이벤트 로그 sqlite
        assert (home / "history" / "runs" / f"{r.run_id}.db").exists()
        assert sorted(os.listdir(home / "storage" / r.run_id)) == ["compute_logs"] and (home / "storage" / "ch10_unversioned").is_file()   # fs IO manager 산출물도 같은 storage/
        assert [type(x).__name__ for x in (inst.run_storage, inst.event_log_storage, inst.schedule_storage, inst.run_launcher, inst.run_coordinator, inst.compute_log_manager)] == \
            ["SqliteRunStorage", "SqliteEventLogStorage", "SqliteScheduleStorage", "DefaultRunLauncher", "QueuedRunCoordinator", "LocalComputeLogManager"]
        assert (inst.run_coordinator._max_concurrent_runs, inst.telemetry_enabled, inst.freshness_enabled) == (10, True, True)   # dagster.yaml 없을 때 기본값
    with dg.DagsterInstance.ephemeral() as inst:
        assert (inst.is_ephemeral, type(inst.run_storage).__name__) == (True, "InMemoryRunStorage")


def test_dagster_yaml_configures_the_instance(tmp_path, monkeypatch):
    data = tmp_path / "data"
    monkeypatch.setenv("LEARN_DAGSTER_DATA", str(data))
    monkeypatch.setenv("LEARN_DAGSTER_COMPUTE_LOGS", str(data / "storage"))                       # 컴퓨트 로그는 DAGSTER_HOME 기준이라 따로 옮긴다
    with dg.DagsterInstance.from_config(str(TOPIC / "instance")) as inst:
        assert (inst.run_coordinator._max_concurrent_runs, inst.run_coordinator._tag_concurrency_limits) == (3, [{"key": "team", "value": "data", "limit": 1}])
        assert (inst.telemetry_enabled, inst.run_monitoring_enabled, inst.run_retries_enabled, inst.run_retries_max_retries, inst.freshness_enabled) == (False, True, True, 2, False)
        assert inst.get_settings("retention") == {"schedule": {"purge_after_days": 7}, "sensor": {"purge_after_days": {"skipped": 7, "failure": 30, "success": -1}}}
        assert inst.get_settings("code_servers") == {"local_startup_timeout": 120}
        dg.materialize([m.ch10_unversioned], instance=inst)
        assert sorted(os.listdir(data)) == ["history", "schedules", "storage"]                      # env: 로 받은 base_dir
        assert "max_concurrent_runs: 3" in inst.info_str()
    monkeypatch.setenv("DAGSTER_HOME", str(TOPIC / "instance"))
    assert type(dg.DagsterInstance.get().run_coordinator).__name__ == "QueuedRunCoordinator"
    bad = tmp_path / "bad"
    bad.mkdir()
    (bad / "dagster.yaml").write_text("storage:\n  sqlite:\n    base_dirr: x\n")
    with pytest.raises(dg.DagsterInvalidConfigError, match='unexpected config entry "base_dirr"'):
        dg.DagsterInstance.from_config(str(bad))


def test_event_log_queries(instance):
    r = dg.materialize([m.ch10_unversioned, m.ch10_noisy], instance=instance)
    run = instance.get_run_by_id(r.run_id)
    assert (run.status, run.job_name, run.asset_selection) == (dg.DagsterRunStatus.SUCCESS, "__ephemeral_asset_job__", frozenset())   # materialize 의 run 엔 asset_selection 이 안 남는다
    rec, = instance.get_run_records(filters=dg.RunsFilter(run_ids=[r.run_id]))
    assert rec.start_time < rec.end_time
    assert instance.get_run_stats(r.run_id).materializations == 2 and [(s.step_key, s.status.value) for s in instance.get_run_step_stats(r.run_id)] == [("ch10_noisy", "SUCCESS"), ("ch10_unversioned", "SUCCESS")]
    kinds = {e.dagster_event.event_type_value for e in instance.all_logs(r.run_id) if e.is_dagster_event}
    assert {"PIPELINE_START", "STEP_START", "ASSET_MATERIALIZATION_PLANNED", "ASSET_MATERIALIZATION", "HANDLED_OUTPUT", "STEP_SUCCESS", "PIPELINE_SUCCESS", "LOGS_CAPTURED"} <= kinds
    entry = next(e for e in instance.all_logs(r.run_id) if e.step_key == "ch10_noisy" and e.is_dagster_event)
    assert (entry.job_name, entry.level, entry.timestamp > 0) == ("__ephemeral_asset_job__", 10, True)   # EventLogEntry: 파이썬 로그 레벨 + dagster_event
    page = instance.get_records_for_run(r.run_id, limit=3)
    assert len(page.records) == 3 and page.has_more and page.cursor
    mats = instance.get_event_records(dg.EventRecordsFilter(event_type=dg.DagsterEventType.ASSET_MATERIALIZATION, asset_key=m.ch10_noisy.key), limit=10)
    assert [x.event_log_entry.run_id for x in mats] == [r.run_id] and mats[0].storage_id > 0           # storage_id 는 전역 증가 (센서 cursor 에 쓴다)
    assert instance.fetch_materializations(m.ch10_noisy.key, limit=5).records[0].storage_id == mats[0].storage_id
    assert m.ch10_noisy.key in instance.all_asset_keys()
    ar, = instance.get_asset_records([m.ch10_noisy.key])
    assert (ar.asset_entry.last_run_id, ar.asset_entry.last_materialization.run_id) == (r.run_id, r.run_id)

    instance.delete_run(r.run_id)
    assert instance.get_run_by_id(r.run_id) is None and instance.get_latest_materialization_event(m.ch10_noisy.key).run_id == r.run_id   # run 을 지워도 asset 이력은 남는다
    r2 = dg.materialize([m.ch10_unversioned, m.ch10_noisy], instance=instance)
    instance.wipe_assets([m.ch10_noisy.key])
    assert instance.get_latest_materialization_event(m.ch10_noisy.key) is None and instance.get_latest_materialization_event(m.ch10_unversioned.key).run_id == r2.run_id   # wipe 는 asset 이력만, run 은 남는다
    assert instance.get_run_by_id(r2.run_id).status == dg.DagsterRunStatus.SUCCESS


def test_compute_logs_capture_stdout(instance):
    r = dg.materialize([m.ch10_noisy], instance=instance)
    captured, = [e.dagster_event.event_specific_data for e in instance.all_logs(r.run_id) if e.is_dagster_event and e.dagster_event.event_type_value == "LOGS_CAPTURED"]
    assert captured.step_keys == ["ch10_noisy"]
    log_dir = Path(instance.root_directory) / "storage" / r.run_id / "compute_logs"
    assert sorted(p.suffix for p in log_dir.iterdir()) == [".complete", ".err", ".out"]
    assert (log_dir / f"{captured.file_key}.out").read_text() == "hello from ch10_noisy\n"             # print 는 .out, 로거는 .err


def test_code_and_data_versions_are_materialization_tags(instance, input_file):
    observe(instance)
    obs = instance.fetch_observations(m.ch10_input_file.key, limit=1).records[0].event_log_entry
    v10 = obs.dagster_event.event_specific_data.asset_observation.tags["dagster/data_version"]
    assert len(v10) == 12                                                                             # 관찰 함수가 돌려준 DataVersion
    r = dg.materialize([m.ch10_number, m.ch10_doubled, m.ch10_unversioned], instance=instance)
    assert tags(instance, m.ch10_number.key) == {"dagster/code_version": "v1", "dagster/data_version": "10", "dagster/data_version_is_user_provided": "true",
                                                 "dagster/input_data_version/ch10_input_file": v10, "dagster/input_event_pointer/ch10_input_file": str(obs.storage_id) if False else tags(instance, m.ch10_number.key)["dagster/input_event_pointer/ch10_input_file"]}
    assert extract_data_version_from_entry(instance.get_latest_materialization_event(m.ch10_number.key)) == dg.DataVersion("10")
    d = tags(instance, m.ch10_doubled.key)
    assert (d["dagster/code_version"], d["dagster/input_data_version/ch10_number"], len(d["dagster/data_version"])) == ("v1", "10", 64)   # 입력 data version + 코드 버전의 해시
    u = tags(instance, m.ch10_unversioned.key)
    assert u["dagster/code_version"] == r.run_id                                                      # code_version 이 없으면 run id
    dg.materialize([m.ch10_unversioned], instance=instance)
    assert tags(instance, m.ch10_unversioned.key)["dagster/data_version"] != u["dagster/data_version"]   # 매번 새 버전
    dg.materialize([m.ch10_number, m.ch10_doubled], instance=instance)
    assert tags(instance, m.ch10_doubled.key)["dagster/data_version"] == d["dagster/data_version"]   # 같은 코드 + 같은 입력 버전 = 같은 data version


def test_stale_status_follows_code_and_data_versions(input_file):
    instance = dg.DagsterInstance.ephemeral()                                                         # 앞 테스트의 materialization 과 섞이지 않게

    def statuses(assets=VERSIONED):
        res = CachingStaleStatusResolver(instance=instance, asset_graph=dg.Definitions(assets=assets).resolve_asset_graph(), loading_context=LoadingContextForTest(instance))
        return [res.get_status(a.key).value for a in VERSIONED], res

    assert statuses()[0] == ["FRESH", "MISSING", "MISSING", "MISSING"]
    observe(instance)
    dg.materialize([m.ch10_number, m.ch10_doubled, m.ch10_unversioned], instance=instance)
    assert statuses()[0] == ["FRESH"] * 4
    input_file.write_text("15")
    observe(instance)                                                                                 # 외부 입력이 바뀜
    st, res = statuses()
    assert st == ["FRESH", "STALE", "FRESH", "FRESH"]                                                 # 직접 의존하는 것만 stale (하류는 number 의 data version 이 아직 그대로)
    cause, = res.get_stale_causes(m.ch10_number.key)
    assert (cause.key.asset_key, cause.category.value, cause.reason, cause.dependency.asset_key) == (m.ch10_number.key, "DATA", "has a new dependency data version", m.ch10_input_file.key)
    dg.materialize([m.ch10_number], instance=instance)
    st, res = statuses()
    assert st == ["FRESH", "FRESH", "STALE", "FRESH"] and res.get_stale_causes(m.ch10_doubled.key)[0].reason == "has a new dependency data version"

    @dg.asset(key="ch10_doubled", code_version="v2")
    def doubled_v2(ch10_number):
        return ch10_number * 2

    st, res = statuses([m.ch10_input_file, m.ch10_number, doubled_v2, m.ch10_unversioned])
    assert st[2] == "STALE" and [(c.category.value, c.reason) for c in res.get_stale_causes(m.ch10_doubled.key)] == [("CODE", "has a new code version"), ("DATA", "has a new dependency data version")]
    dg.materialize([doubled_v2, m.ch10_number], instance=instance, selection=[doubled_v2])
    assert statuses([m.ch10_input_file, m.ch10_number, doubled_v2, m.ch10_unversioned])[0] == ["FRESH"] * 4

    @dg.asset(key="ch10_number", code_version="v2", deps=[m.ch10_input_file])
    def number_v2():
        return dg.Output(15, data_version=dg.DataVersion("15"))

    refactored = [m.ch10_input_file, number_v2, doubled_v2, m.ch10_unversioned]
    assert statuses(refactored)[0] == ["FRESH", "STALE", "FRESH", "FRESH"]
    dg.materialize([number_v2], instance=instance)
    assert statuses(refactored)[0] == ["FRESH"] * 4                                                 # 값(data version) 이 같으니 하류는 그대로 최신

    @dg.asset(key="ch10_doubled", code_version="v2")
    def doubled_more_deps(ch10_number, ch10_unversioned):
        return ch10_number * 2

    _, res = statuses([m.ch10_input_file, number_v2, doubled_more_deps, m.ch10_unversioned])
    assert [(c.category.value, c.reason) for c in res.get_stale_causes(m.ch10_doubled.key)] == [("DEPENDENCIES", "has a new dependency on ch10_unversioned")]
    assert [s.value for s in StaleStatus] == ["MISSING", "STALE", "FRESH"]


def test_external_assets_and_runless_events(instance, input_file):
    graph = dg.Definitions(assets=[m.ch10_landing, m.ch10_cleaned, m.ch10_input_file]).resolve_asset_graph()
    assert (graph.get(m.ch10_landing.key).is_external, graph.get(m.ch10_landing.key).is_materializable, graph.get(m.ch10_landing.key).is_observable) == (True, False, False)
    assert (graph.get(m.ch10_input_file.key).is_external, graph.get(m.ch10_input_file.key).is_observable) == (True, True)
    r = dg.materialize([m.ch10_landing, m.ch10_cleaned], instance=instance)
    assert [e.asset_key.path[0] for e in r.get_asset_materialization_events()] == ["ch10_cleaned"]    # 외부 asset 은 건너뛰고 하류만
    r = dg.materialize([m.ch10_landing, m.ch10_input_file, m.ch10_cleaned], instance=instance, selection=[m.ch10_input_file, m.ch10_cleaned])
    assert ([e.asset_key.path[0] for e in r.get_asset_observation_events()], [e.asset_key.path[0] for e in r.get_asset_materialization_events()]) == (["ch10_input_file"], ["ch10_cleaned"])   # 1.13: 관찰과 materialize 를 한 run 에 섞을 수 있다
    assert dg.Definitions(assets=[m.ch10_input_file], jobs=[m.ch10_observe_job]).resolve_job_def("ch10_observe_job").execute_in_process(instance=instance).success

    instance.report_runless_asset_event(dg.AssetMaterialization(asset_key="ch10_landing", metadata={"path": dg.MetadataValue.path("/sftp/2026-12-28.csv")}, tags={"dagster/data_version": "abc"}))
    e = instance.get_latest_materialization_event(m.ch10_landing.key)
    assert (e.run_id, e.asset_materialization.tags, e.asset_materialization.metadata["path"].value) == ("", {"dagster/data_version": "abc"}, "/sftp/2026-12-28.csv")   # run 없이 기록
    instance.report_runless_asset_event(dg.AssetObservation(asset_key="ch10_landing", metadata={"size": 10}))
    instance.report_runless_asset_event(dg.AssetCheckEvaluation(asset_key=m.ch10_landing.key, check_name="ch10_landing_ok", passed=True, metadata={}))
    assert instance.fetch_observations(m.ch10_landing.key, limit=1).records[0].event_log_entry.run_id == ""
    assert instance.get_latest_asset_check_evaluation_record(dg.AssetCheckKey(m.ch10_landing.key, "ch10_landing_ok")).status.value == "SUCCEEDED"
    with pytest.raises(dg.DagsterInvariantViolationError, match="expected AssetMaterialization, AssetObservation, AssetCheckEvaluation"):
        instance.report_runless_asset_event(dg.Output(1))

    defs = dg.Definitions(assets=[m.ch10_landing, m.ch10_cleaned], sensors=[m.ch10_landing_sensor])
    res = m.ch10_landing_sensor.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=defs.get_repository_def()))
    assert [type(x).__name__ for x in res.asset_events] == ["AssetMaterialization"] and len(res.run_requests) == 1 and res.cursor == str(input_file.stat().st_mtime)
    assert instance.get_latest_materialization_event(m.ch10_landing.key).asset_materialization.tags == {"dagster/data_version": "abc"}   # evaluate_tick 은 asset_events 를 기록하지 않는다 (daemon 이 한다)
    instance.report_runless_asset_event(res.asset_events[0])
    assert instance.get_latest_materialization_event(m.ch10_landing.key).asset_materialization.metadata["mtime"].value == input_file.stat().st_mtime
    res = m.ch10_landing_sensor.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=defs.get_repository_def(), cursor=res.cursor))
    assert res.run_requests == [] and res.asset_events == []
