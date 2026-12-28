"""notes/08-declarative-automation.md 의 증거. AutomationCondition(eager/on_cron/on_missing/조합), 자동화 센서, FreshnessPolicy 와 freshness check."""
import asyncio
import datetime as dt
import time
import zoneinfo
from datetime import timedelta
from unittest import mock

import dagster as dg
import pytest
from dagster._core.definitions import freshness_evaluator as fe
from dagster._core.definitions.freshness import FreshnessState
from dagster._core.loader import LoadingContextForTest
from dagster._daemon.freshness import FreshnessDaemon

from .conftest import chapter

m = chapter("08_automation.automation")
f = chapter("08_automation.freshness")
AC = dg.AutomationCondition
UTC = dt.timezone.utc


def ev(instance, cursor, defs, **kw):
    return dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=cursor, **kw)


def requested(result, *assets):
    return {a.key.path[0]: result.get_num_requested(a.key) for a in assets}


def check_results(run):
    return [(e.passed, e.description or "") for e in run.get_asset_check_evaluations()]


def test_conditions_are_composable_and_evaluated_by_a_sensor():
    assert (AC.eager().get_label(), AC.on_cron("0 9 * * *").get_label(), AC.on_missing().get_label()) == ("eager", "on_cron(0 9 * * *, UTC)", "on_missing")
    assert [o.get_label() for o in AC.on_cron("0 9 * * *").operands][2] == "all_deps_updated_since_cron(0 9 * * *, UTC)"
    assert [o.get_label() or type(o).__name__ for o in AC.on_missing().operands] == ["InLatestTimeWindowCondition", "missing_since_last_handled", "NotAutomationCondition"]
    assert len(AC.on_missing().without(AC.in_latest_time_window()).operands) == 2                      # 부품을 빼거나(without) 바꿀(replace) 수 있다
    assert type(AC.missing() | AC.in_progress()).__name__ == "OrAutomationCondition" and type(~AC.missing()).__name__ == "NotAutomationCondition"
    assert m.rebuild_when_stale.get_label() == "ch08_rebuild_when_stale"
    with pytest.raises(Exception, match="Invalid cron schedule"):
        AC.on_cron("not a cron")

    @dg.asset(group_name="other", automation_condition=AC.eager())
    def ch08_other_team():
        return 1

    defs = dg.Definitions(assets=[m.ch08_source, m.ch08_eager, ch08_other_team], sensors=[m.ch08_automation_sensor])
    names = [(s.name, s.sensor_type.value) for s in defs.get_repository_def().sensor_defs]
    assert names == [("ch08_automation_sensor", "AUTO_MATERIALIZE"), ("default_automation_condition_sensor", "AUTO_MATERIALIZE")]   # 내 센서가 안 덮는 조건은 기본 센서가 맡는다
    assert [s.name for s in dg.Definitions(assets=[m.ch08_source, m.ch08_eager], sensors=[m.ch08_automation_sensor]).get_repository_def().sensor_defs] == ["ch08_automation_sensor"]   # 다 덮으면 기본 센서 없음
    assert [s.name for s in dg.Definitions(assets=[m.ch08_source, m.ch08_eager]).get_repository_def().sensor_defs] == ["default_automation_condition_sensor"]   # 조건이 하나라도 있으면 자동 생성
    assert (m.ch08_automation_sensor.run_tags, m.ch08_automation_sensor.minimum_interval_seconds, m.ch08_automation_sensor.default_status) == ({"team": "ch08"}, 60, dg.DefaultSensorStatus.STOPPED)
    with dg.DagsterInstance.ephemeral() as inst, pytest.raises(NotImplementedError, match="cannot be evaluated like regular user-space sensors"):
        m.ch08_automation_sensor.evaluate_tick(dg.build_sensor_context(instance=inst, repository_def=defs.get_repository_def()))   # 테스트는 evaluate_automation_conditions 로


def test_eager_follows_upstream_updates_and_groups_chains():
    A = [m.ch08_source, m.ch08_dim, m.ch08_eager, m.ch08_eager_chain, m.ch08_eager_lenient]
    with dg.DagsterInstance.ephemeral() as inst:
        r = ev(inst, None, A)
        assert r.total_requested == 0                                                                 # 상류가 없으면 eager 도 가만히
        dg.materialize([m.ch08_source], instance=inst)
        r = ev(inst, r.cursor, A)
        assert requested(r, *A) == {"ch08_source": 0, "ch08_dim": 0, "ch08_eager": 1, "ch08_eager_chain": 1, "ch08_eager_lenient": 1}   # 체인은 한 tick 에 같이 (will_be_requested)
        assert ev(inst, r.cursor, A).total_requested == 0                                            # 요청했으면 handled: 실행 전이라도 다시 요청하지 않는다
        r = ev(inst, r.cursor, A)
        dg.materialize([m.ch08_dim], instance=inst)
        r = ev(inst, r.cursor, A)
        assert requested(r, *A)["ch08_eager_lenient"] == 1 and requested(r, *A)["ch08_eager"] == 0    # dim 은 lenient 의 상류일 뿐
        dg.materialize([m.ch08_source, m.ch08_eager], instance=inst, selection=[m.ch08_eager])
        r = ev(inst, r.cursor, A)
        assert requested(r, *A) == {"ch08_source": 0, "ch08_dim": 0, "ch08_eager": 0, "ch08_eager_chain": 1, "ch08_eager_lenient": 0}


def test_eager_waits_for_missing_deps_unless_ignored_and_does_not_retry_failures():
    @dg.asset(deps=[m.ch08_source, m.ch08_dim], automation_condition=AC.eager())
    def ch08_strict():
        return 1

    calls = []

    @dg.asset(deps=[m.ch08_source], automation_condition=AC.eager())
    def ch08_flaky():
        calls.append(1)
        raise RuntimeError("boom")

    A = [m.ch08_source, m.ch08_dim, ch08_strict, m.ch08_eager_lenient, ch08_flaky]
    with dg.DagsterInstance.ephemeral() as inst:
        r = ev(inst, None, A)
        dg.materialize([m.ch08_source], instance=inst)
        r = ev(inst, r.cursor, A)
        assert requested(r, ch08_strict, m.ch08_eager_lenient, ch08_flaky) == {"ch08_strict": 0, "ch08_eager_lenient": 1, "ch08_flaky": 1}   # dim 이 missing: strict 는 대기
        assert not dg.materialize([m.ch08_source, ch08_flaky], instance=inst, selection=[ch08_flaky], raise_on_error=False).success
        r = ev(inst, r.cursor, A)
        assert r.get_num_requested(ch08_flaky.key) == 0                                               # 실패해도 재시도하지 않는다 (상류가 또 갱신돼야)
        dg.materialize([m.ch08_source], instance=inst)
        r = ev(inst, r.cursor, A)
        assert r.get_num_requested(ch08_flaky.key) == 1 and len(calls) == 1


def test_on_cron_needs_an_observed_tick_and_all_deps_updated_after_it():
    A = [m.ch08_source, m.ch08_dim, m.ch08_daily_report, m.ch08_daily_report_lenient]
    strict, lenient = m.ch08_daily_report, m.ch08_daily_report_lenient
    with dg.DagsterInstance.ephemeral() as inst:
        d1 = dt.datetime(2026, 12, 22, 8, 50, tzinfo=UTC)
        r = ev(inst, None, A, evaluation_time=d1)
        r = ev(inst, r.cursor, A, evaluation_time=d1.replace(hour=9, minute=1))
        assert r.total_requested == 0                                                                 # tick 은 지났지만 상류가 갱신된 적 없음
        dg.materialize([m.ch08_source], instance=inst)
        r = ev(inst, r.cursor, A, evaluation_time=d1.replace(hour=9, minute=2))
        assert requested(r, strict, lenient) == {"ch08_daily_report": 0, "ch08_daily_report_lenient": 1}   # ignore(dim) 은 source 만 보면 된다
        dg.materialize([m.ch08_dim], instance=inst)
        r = ev(inst, r.cursor, A, evaluation_time=d1.replace(hour=9, minute=3))
        assert requested(r, strict, lenient) == {"ch08_daily_report": 1, "ch08_daily_report_lenient": 0}
        dg.materialize([m.ch08_source, m.ch08_dim], instance=inst)
        assert ev(inst, r.cursor, A, evaluation_time=d1.replace(hour=9, minute=4)).total_requested == 0   # 같은 cron 창 안에서는 한 번만
        r = ev(inst, r.cursor, A, evaluation_time=d1.replace(hour=9, minute=4))
        d2 = d1 + timedelta(days=1)
        r = ev(inst, r.cursor, A, evaluation_time=d2)
        dg.materialize([m.ch08_source, m.ch08_dim], instance=inst)                                     # 다음 tick 전에 갱신
        r = ev(inst, r.cursor, A, evaluation_time=d2.replace(minute=55))
        r = ev(inst, r.cursor, A, evaluation_time=d2.replace(hour=9, minute=1))
        assert r.total_requested == 0                                                                 # tick 뒤에 갱신된 것만 센다
        dg.materialize([m.ch08_source], instance=inst)
        r = ev(inst, r.cursor, A, evaluation_time=d2.replace(hour=9, minute=2))
        assert requested(r, strict, lenient) == {"ch08_daily_report": 0, "ch08_daily_report_lenient": 1}


def test_on_cron_initial_evaluation_does_not_count_a_passed_tick():
    A = [m.ch08_source, m.ch08_dim, m.ch08_daily_report]
    with dg.DagsterInstance.ephemeral() as inst:
        dg.materialize([m.ch08_source, m.ch08_dim], instance=inst)
        t = dt.datetime(2026, 12, 22, 9, 1, tzinfo=UTC)
        r = ev(inst, None, A, evaluation_time=t)                                                     # 첫 평가가 tick 직후
        dg.materialize([m.ch08_source, m.ch08_dim], instance=inst)
        r = ev(inst, r.cursor, A, evaluation_time=t + timedelta(minutes=1))
        assert r.total_requested == 0                                                                 # 이전 평가가 없으면 "tick 이 지났다" 가 성립하지 않는다
        r = ev(inst, r.cursor, A, evaluation_time=t + timedelta(days=1))
        dg.materialize([m.ch08_source, m.ch08_dim], instance=inst)
        assert ev(inst, r.cursor, A, evaluation_time=t + timedelta(days=1, minutes=1)).total_requested == 1


def test_on_missing_fills_only_newly_appearing_latest_partition():
    P = [m.ch08_daily_raw, m.ch08_daily_clean]
    clean = m.ch08_daily_clean
    with dg.DagsterInstance.ephemeral() as inst:
        t = dt.datetime(2026, 12, 23, 1, 0, tzinfo=UTC)                                              # 파티션 12-20..12-22 존재
        r = ev(inst, None, P, evaluation_time=t)
        for k in ["2026-12-20", "2026-12-21", "2026-12-22"]:
            dg.materialize([m.ch08_daily_raw], partition_key=k, instance=inst)
        r = ev(inst, r.cursor, P, evaluation_time=t + timedelta(minutes=1))
        assert r.get_requested_partitions(clean.key) == set()                                        # 조건을 켜기 전부터 missing 이던 파티션은 안 건드린다
        t2 = dt.datetime(2026, 12, 24, 0, 1, tzinfo=UTC)                                             # 새 파티션 12-23
        r = ev(inst, r.cursor, P, evaluation_time=t2)
        assert r.total_requested == 0                                                                 # 상류 파티션이 아직 없다
        dg.materialize([m.ch08_daily_raw], partition_key="2026-12-23", instance=inst)
        r = ev(inst, r.cursor, P, evaluation_time=t2 + timedelta(minutes=1))
        assert r.get_requested_partitions(clean.key) == {"2026-12-23"}
        assert ev(inst, r.cursor, P, evaluation_time=t2 + timedelta(minutes=2)).total_requested == 0

        catch_up = AC.on_missing().without(AC.in_latest_time_window()).replace("handled", AC.newly_requested() | AC.newly_updated())

        @dg.multi_asset(specs=[dg.AssetSpec("ch08_daily_clean", partitions_def=m.daily, deps=[m.ch08_daily_raw.key], automation_condition=catch_up)])
        def ch08_daily_clean_catch_up(context):
            return None

        r = ev(inst, None, [m.ch08_daily_raw, ch08_daily_clean_catch_up], evaluation_time=t2 + timedelta(minutes=3))
        assert r.get_requested_partitions(clean.key) == {"2026-12-20", "2026-12-21", "2026-12-22", "2026-12-23"}   # 최신 창 제한과 initial_evaluation 을 빼면 전부


def test_custom_condition_reacts_to_code_version_change():
    with dg.DagsterInstance.ephemeral() as inst:
        r = ev(inst, None, [m.ch08_versioned])
        assert r.total_requested == 1                                                                 # missing
        dg.materialize([m.ch08_versioned], instance=inst)
        r = ev(inst, r.cursor, [m.ch08_versioned])
        assert r.total_requested == 0

        @dg.multi_asset(specs=[dg.AssetSpec("ch08_versioned", code_version="v2", automation_condition=m.rebuild_when_stale)])
        def ch08_versioned_v2():
            return None

        r = ev(inst, r.cursor, [ch08_versioned_v2])
        assert r.total_requested == 1                                                                 # 코드 버전이 바뀌면 다시
        assert [type(c.condition).__name__ for c in r.results[0].child_results] == ["OrAutomationCondition", "NotAutomationCondition"]
        assert ev(inst, r.cursor, [ch08_versioned_v2]).total_requested == 0


def test_conditions_on_asset_checks_and_jobs():
    defs = dg.Definitions(assets=[m.ch08_source, m.ch08_eager, m.ch08_job_root, m.ch08_job_leaf], asset_checks=[m.ch08_eager_positive], jobs=[m.ch08_auto_job])
    with dg.DagsterInstance.ephemeral() as inst:
        r = ev(inst, None, defs)
        assert sorted(type(x.key).__name__ for x in r.results) == ["AssetCheckKey", "AssetJobKey", "AssetKey"]   # 평가 대상 세 종류
        dg.materialize([m.ch08_source], instance=inst)
        r = ev(inst, r.cursor, defs)
        assert {str(x.key): x.true_subset.size for x in r.results} == {"AssetJobKey(job_name='ch08_auto_job')": 1, "AssetKey(['ch08_eager'])": 1,
                                                                        "AssetCheckKey(asset_key=AssetKey(['ch08_eager']), name='ch08_eager_positive')": 1}   # 검사는 대상 asset 과 같은 tick 에
        assert r.total_requested == 3 and r.get_num_requested(m.ch08_eager_positive.check_key) == 0   # total 은 셋 다 세지만 get_num_requested 는 asset 키만
        r = ev(inst, r.cursor, defs)
        assert {str(x.key): x.true_subset.size for x in r.results}["AssetJobKey(job_name='ch08_auto_job')"] == 1   # job 조건은 실행될 때까지 매 tick 참 (preview)
        dg.materialize([m.ch08_source, m.ch08_job_root, m.ch08_job_leaf], instance=inst, selection=[m.ch08_job_root, m.ch08_job_leaf])
        r = ev(inst, r.cursor, defs)
        assert {str(x.key): x.true_subset.size for x in r.results}["AssetJobKey(job_name='ch08_auto_job')"] == 0


def test_freshness_policy_definition_and_daemon_state():
    assert type(f.ch08_hourly_metrics.specs_by_key[f.ch08_hourly_metrics.key].freshness_policy).__name__ == "TimeWindowFreshnessPolicy"
    with pytest.raises(Exception, match="fail_window cannot be less than 1 minute"):
        dg.FreshnessPolicy.time_window(fail_window=timedelta(seconds=30))
    with pytest.raises(Exception, match="warn_window must be less than fail_window"):
        dg.FreshnessPolicy.time_window(fail_window=timedelta(hours=1), warn_window=timedelta(hours=2))
    defs = f.freshness_defs()
    graph = defs.resolve_asset_graph()
    policies = {k.path[0]: graph.get(k).freshness_policy_or_from_metadata for k in [f.ch08_hourly_metrics.key, f.ch08_morning_snapshot.key, f.ch08_no_policy.key]}
    assert policies["ch08_no_policy"].fail_window.to_timedelta() == timedelta(hours=48)              # 기본 정책은 없는 asset 에만
    assert policies["ch08_hourly_metrics"].fail_window.to_timedelta() == timedelta(hours=24) and policies["ch08_morning_snapshot"].deadline_cron == "0 9 * * *"

    daemon = FreshnessDaemon()
    node = graph.get(f.ch08_hourly_metrics.key)
    with dg.DagsterInstance.ephemeral() as inst:
        assert inst.get_settings("freshness") == {} and inst.freshness_enabled                        # 1.13: 기본 켜짐
        assert inst.get_freshness_state_records([node.key]) == {}
        assert asyncio.run(daemon._evaluate_asset(LoadingContextForTest(inst), node)) is True        # 상태가 바뀌면 FreshnessStateChange 이벤트
        assert inst.get_freshness_state_records([node.key])[node.key].freshness_state == FreshnessState.UNKNOWN   # materialization 이 없으면 UNKNOWN (FAIL 아님)
        assert asyncio.run(daemon._evaluate_asset(LoadingContextForTest(inst), node)) is False
        dg.materialize([f.ch08_hourly_metrics], instance=inst)
        asyncio.run(daemon._evaluate_asset(LoadingContextForTest(inst), node))
        assert inst.get_freshness_state_records([node.key])[node.key].freshness_state == FreshnessState.PASS
        now = time.time()
        with mock.patch.object(fe, "get_current_timestamp", lambda: now + 13 * 3600):
            assert asyncio.run(fe.TimeWindowFreshnessPolicyEvaluator().evaluate_freshness(LoadingContextForTest(inst), node)) == FreshnessState.WARN
        with mock.patch.object(fe, "get_current_timestamp", lambda: now + 25 * 3600):
            asyncio.run(daemon._evaluate_asset(LoadingContextForTest(inst), node))
        assert inst.get_freshness_state_records([node.key])[node.key].freshness_state == FreshnessState.FAIL

        cron_node = graph.get(f.ch08_morning_snapshot.key)
        dg.materialize([f.ch08_morning_snapshot], instance=inst)
        assert asyncio.run(fe.CronFreshnessPolicyEvaluator().evaluate_freshness(LoadingContextForTest(inst), cron_node)) == FreshnessState.PASS   # 마지막 tick 의 창 시작 이후 갱신
        with mock.patch.object(fe, "get_current_datetime", lambda tz=None: dt.datetime.now(zoneinfo.ZoneInfo(tz or "UTC")) + timedelta(days=2)):
            assert asyncio.run(fe.CronFreshnessPolicyEvaluator().evaluate_freshness(LoadingContextForTest(inst), cron_node)) == FreshnessState.FAIL   # 다음 창을 놓치면 FAIL


def test_freshness_checks_run_as_asset_checks_and_the_sensor_schedules_them():
    checks = f.ch08_freshness_checks
    assert [k.to_user_string() for k in checks[0].check_keys] == ["ch08_hourly_metrics:freshness_check"]
    assert (f.ch08_freshness_sensor.name, f.ch08_freshness_sensor.sensor_type.value) == ("ch08_freshness_sensor", "STANDARD")
    defs = f.freshness_defs()
    with dg.DagsterInstance.ephemeral() as inst:
        tick = lambda: f.ch08_freshness_sensor.evaluate_tick(dg.build_sensor_context(instance=inst, repository_def=defs.get_repository_def()))
        res = tick()
        assert [rr.asset_check_keys for rr in res.run_requests] == [list(checks[0].check_keys)]      # 평가된 적 없는 검사는 바로 요청
        r = dg.materialize([f.ch08_hourly_metrics, *checks], instance=inst, selection=dg.AssetSelection.checks(*checks))
        assert check_results(r) == [(False, "Asset has never been observed/materialized.")]
        r = dg.materialize([f.ch08_hourly_metrics, *checks], instance=inst)
        (passed, desc), = check_results(r)
        assert passed and desc.startswith("Asset is currently fresh")
        meta = r.get_asset_check_evaluations()[0].metadata
        assert meta["dagster/freshness_params"].value == {"timezone": "UTC", "lower_bound_delta_seconds": 3600.0} and "dagster/fresh_until_timestamp" in meta
        assert "not yet overdue" in tick().skip_message                                               # 통과했고 fresh_until 전이면 skip

        quick = dg.build_last_update_freshness_checks(assets=[f.ch08_hourly_metrics], lower_bound_delta=timedelta(seconds=1))
        quick_sensor = dg.build_sensor_for_freshness_checks(freshness_checks=quick, name="ch08_quick")
        qdefs = dg.Definitions(assets=[f.ch08_hourly_metrics], asset_checks=quick, sensors=[quick_sensor])
        qtick = lambda: quick_sensor.evaluate_tick(dg.build_sensor_context(instance=inst, repository_def=qdefs.get_repository_def()))
        dg.materialize([f.ch08_hourly_metrics, *quick], instance=inst)
        time.sleep(1.5)
        res = qtick()
        assert [(rr.asset_check_keys, rr.asset_selection) for rr in res.run_requests] == [(list(quick[0].check_keys), [])]   # fresh_until 이 지나면 검사만 다시
        r = dg.materialize([f.ch08_hourly_metrics, *quick], instance=inst, selection=dg.AssetSelection.checks(*quick))
        assert check_results(r)[0][0] is False and "overdue" in check_results(r)[0][1]
        assert "have failed" in qtick().skip_message                                                  # 실패한 검사는 asset 이 갱신될 때까지 다시 돌리지 않는다


def test_freshness_checks_on_external_assets_use_observed_timestamp():
    ext = dg.AssetSpec("ch08_ext_table")
    stale = dg.build_last_update_freshness_checks(assets=[ext.key], lower_bound_delta=timedelta(hours=1))
    lenient = dg.build_last_update_freshness_checks(assets=["ch08_ext_table"], lower_bound_delta=timedelta(hours=4))
    with dg.DagsterInstance.ephemeral() as inst:
        with pytest.raises(Exception, match="Expected <class 'str'>. Got AssetKey"):
            dg.build_last_update_freshness_checks(assets=[ext], lower_bound_delta=timedelta(hours=1))   # AssetSpec 은 못 받는다 (키/문자열/AssetsDefinition)
        inst.report_runless_asset_event(dg.AssetObservation(asset_key="ch08_ext_table", metadata={
            "dagster/last_updated_timestamp": dg.MetadataValue.timestamp(dt.datetime.now(UTC) - timedelta(hours=3))}))   # 외부 시스템의 갱신 시각을 관찰로 보고
        r = dg.materialize([ext, *stale], instance=inst, selection=dg.AssetSelection.checks(*stale))
        assert check_results(r)[0][0] is False and "3 hours ago" in check_results(r)[0][1]
        r = dg.materialize([ext, *lenient], instance=inst, selection=dg.AssetSelection.checks(*lenient))
        assert check_results(r)[0][0] is True

        @dg.observable_source_asset
        def ch08_ext_feed():
            return dg.ObserveResult(metadata={"dagster/last_updated_timestamp": dg.MetadataValue.timestamp(dt.datetime.now(UTC) - timedelta(minutes=5))})

        feed_check = dg.build_last_update_freshness_checks(assets=[ch08_ext_feed], lower_bound_delta=timedelta(hours=1))
        assert len(dg.materialize([ch08_ext_feed], instance=inst).get_asset_observation_events()) == 0   # observable source asset 은 selection 에 넣어야 관찰을 낸다
        assert len(dg.materialize([ch08_ext_feed], instance=inst, selection=[ch08_ext_feed]).get_asset_observation_events()) == 1
        assert check_results(dg.materialize([ch08_ext_feed, *feed_check], instance=inst, selection=dg.AssetSelection.checks(*feed_check)))[0][0] is True


def test_time_partition_freshness_check_wants_the_latest_closed_partition():
    checks = dg.build_time_partition_freshness_checks(assets=[m.ch08_daily_raw], deadline_cron="0 9 * * *", timezone="UTC")
    keys = m.daily.get_partition_keys()
    with dg.DagsterInstance.ephemeral() as inst:
        r = dg.materialize([m.ch08_daily_raw, *checks], instance=inst, selection=dg.AssetSelection.checks(*checks))
        assert check_results(r)[0][0] is False and f"expect partition {keys[-1]}" in check_results(r)[0][1]   # 마감(09:00) 이 지난 가장 최근 파티션
        dg.materialize([m.ch08_daily_raw], partition_key=keys[-2], instance=inst)
        assert check_results(dg.materialize([m.ch08_daily_raw, *checks], instance=inst, selection=dg.AssetSelection.checks(*checks)))[0][0] is False   # 이전 파티션으로는 안 된다
        dg.materialize([m.ch08_daily_raw], partition_key=keys[-1], instance=inst)
        assert check_results(dg.materialize([m.ch08_daily_raw, *checks], instance=inst, selection=dg.AssetSelection.checks(*checks)))[0][0] is True
