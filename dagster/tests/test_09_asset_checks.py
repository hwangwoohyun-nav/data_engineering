"""notes/09-asset-checks.md 의 증거. @asset_check / multi_asset_check / 인라인 검사, severity 와 blocking, 선택과 job, 파티션 검사, 내장 팩토리."""
import dagster as dg
import pytest

from .conftest import chapter

m = chapter("09_asset_checks.checks")
ORDER_CHECKS = [m.ch09_orders_not_empty, m.ch09_orders_small, m.ch09_orders_even]
RES = {"threshold": m.Threshold(min_rows=1)}


def rows(n):
    return dg.RunConfig({"ch09_orders": m.OrdersConfig(rows=n)})


def evals(run):
    return {e.check_name: (e.passed, e.severity.value) for e in run.get_asset_check_evaluations()}


def steps(run):
    return [(e.step_key, e.event_type_value) for e in run.all_events if e.event_type_value in ("STEP_SUCCESS", "STEP_FAILURE", "STEP_SKIPPED")]


def failures(run):
    errors = [e.event_specific_data.error for e in run.all_events if e.event_type_value == "STEP_FAILURE"]
    return [err.message + (err.cause.message if err.cause else "") for err in errors]


def test_checks_run_after_their_asset_in_the_same_run(instance):
    c = m.ch09_orders_not_empty
    assert (c.check_key, c.node_def.name, [s.description for s in c.check_specs], [s.blocking for s in m.ch09_orders_even.check_specs]) == \
        (dg.AssetCheckKey(m.ch09_orders.key, "ch09_orders_not_empty"), "ch09_orders_ch09_orders_not_empty", ["주문이 비어 있지 않다"], [True])   # 검사마다 op 하나
    assert [s.value for s in dg.AssetCheckSeverity] == ["WARN", "ERROR"]
    r = dg.materialize([m.ch09_orders, m.ch09_summary, *ORDER_CHECKS], instance=instance)
    assert r.success and evals(r) == {"ch09_orders_not_empty": (True, "ERROR"), "ch09_orders_small": (True, "WARN"), "ch09_orders_even": (True, "ERROR")}
    assert [s for s, _ in steps(r)] == ["ch09_orders", "ch09_orders_ch09_orders_even", "ch09_orders_ch09_orders_not_empty", "ch09_orders_ch09_orders_small", "ch09_summary"]   # 검사는 asset 뒤, 하류 앞
    ev = {e.check_name: e for e in r.get_asset_check_evaluations()}
    assert ev["ch09_orders_not_empty"].metadata["rows"].value == 4 and ev["ch09_orders_small"].description == "4 rows"
    rec = instance.get_latest_asset_check_evaluation_record(c.check_key)
    assert (rec.status.value, rec.run_id, rec.evaluation.passed) == ("SUCCEEDED", r.run_id, True)   # 이벤트 로그에 검사 이력


def test_severity_and_blocking_decide_whether_the_run_and_downstream_continue(instance):
    r = dg.materialize([m.ch09_orders, m.ch09_summary, *ORDER_CHECKS], instance=instance, run_config=rows(0), raise_on_error=False)
    assert r.success and evals(r)["ch09_orders_not_empty"] == (False, "ERROR")                       # 비 blocking 은 ERROR 로 실패해도 run 성공
    assert instance.get_latest_materialization_event(m.ch09_summary.key).run_id == r.run_id
    assert instance.get_latest_asset_check_evaluation_record(m.ch09_orders_not_empty.check_key).status.value == "FAILED"

    r = dg.materialize([m.ch09_orders, m.ch09_summary, *ORDER_CHECKS], instance=instance, run_config=rows(200), raise_on_error=False)
    assert r.success and evals(r)["ch09_orders_small"] == (False, "WARN")

    r = dg.materialize([m.ch09_orders, m.ch09_summary, *ORDER_CHECKS], instance=instance, run_config=rows(3), raise_on_error=False)
    assert not r.success and evals(r)["ch09_orders_even"] == (False, "ERROR")                        # blocking + ERROR
    assert instance.get_run_by_id(r.run_id).status == dg.DagsterRunStatus.FAILURE
    assert ("ch09_orders_ch09_orders_even", "STEP_FAILURE") in steps(r) and not any(s == "ch09_summary" for s, _ in steps(r))   # 하류는 아예 안 돈다 (SKIPPED 이벤트도 없음)
    assert failures(r) == ["dagster._core.errors.DagsterAssetCheckFailedError: 1 blocking asset check failed with ERROR severity:\nch09_orders: ch09_orders_even\n"]
    assert instance.get_latest_materialization_event(m.ch09_summary.key).run_id != r.run_id

    r = dg.materialize([m.ch09_orders, m.ch09_summary, *ORDER_CHECKS], instance=instance, run_config=rows(5), raise_on_error=False)
    assert r.success and evals(r)["ch09_orders_even"] == (False, "WARN")                             # blocking 이라도 WARN 은 막지 않는다
    assert ("ch09_summary", "STEP_SUCCESS") in steps(r)


def test_crashing_or_silent_checks(instance):
    @dg.asset_check(asset=m.ch09_orders)
    def ch09_crash(ch09_orders):
        raise ValueError("check crashed")

    @dg.asset_check(asset=m.ch09_orders)
    def ch09_silent(ch09_orders):
        return None

    @dg.asset_check(asset=m.ch09_orders)
    def ch09_wrong_target(ch09_orders):
        return dg.AssetCheckResult(passed=True, asset_key="ch09_items")

    r = dg.materialize([m.ch09_orders, ch09_crash], instance=instance, raise_on_error=False)
    assert not r.success and r.get_asset_check_evaluations() == [] and "check crashed" in failures(r)[0]
    assert instance.get_latest_asset_check_evaluation_record(ch09_crash.check_key).status.value == "PLANNED"   # 계획만 남고 평가 없음
    r = dg.materialize([m.ch09_orders, ch09_silent], instance=instance, raise_on_error=False)
    assert r.success and r.get_asset_check_evaluations() == []                                        # None 을 돌려주면 조용히 아무 결과도 없다
    r = dg.materialize([m.ch09_orders, ch09_wrong_target], instance=instance, raise_on_error=False)
    assert "targets asset 'ch09_items' which is not targeted by any of the checks" in failures(r)[0]

    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Duplicate asset check key"):
        dg.Definitions(assets=[m.ch09_orders], asset_checks=[m.ch09_orders_small, dg.asset_check(asset=m.ch09_orders, name="ch09_orders_small")(lambda: dg.AssetCheckResult(passed=True))]).get_repository_def()


def test_selecting_checks_separately_and_in_jobs(instance):
    r = dg.materialize([m.ch09_orders, *ORDER_CHECKS], instance=instance, selection=dg.AssetSelection.assets(m.ch09_orders).without_checks())
    assert r.get_asset_check_evaluations() == [] and len(r.get_asset_materialization_events()) == 1
    r = dg.materialize([m.ch09_orders, *ORDER_CHECKS], instance=instance, selection=dg.AssetSelection.checks_for_assets(m.ch09_orders))
    assert sorted(evals(r)) == ["ch09_orders_even", "ch09_orders_not_empty", "ch09_orders_small"] and r.get_asset_materialization_events() == []   # 검사만 (asset 은 IO manager 로 읽는다)
    r = dg.materialize([m.ch09_orders, *ORDER_CHECKS], instance=instance, selection=dg.AssetSelection.checks(m.ch09_orders_small))
    assert list(evals(r)) == ["ch09_orders_small"]

    defs = dg.Definitions(assets=[m.ch09_orders, m.ch09_summary], asset_checks=ORDER_CHECKS, jobs=[m.ch09_orders_job, m.ch09_checks_job])
    assert sorted(n.name for n in defs.resolve_job_def("ch09_orders_job").graph.nodes) == ["ch09_orders", "ch09_summary"]   # without_checks 가 없으면 검사도 job 에 들어간다
    assert sorted(n.name for n in defs.resolve_job_def("ch09_checks_job").graph.nodes) == ["ch09_orders_ch09_orders_even", "ch09_orders_ch09_orders_not_empty", "ch09_orders_ch09_orders_small"]
    plain = dg.Definitions(assets=[m.ch09_orders, m.ch09_summary], asset_checks=ORDER_CHECKS, jobs=[dg.define_asset_job("ch09_all", selection=[m.ch09_orders])])
    assert len(plain.resolve_job_def("ch09_all").graph.nodes) == 4

    r = dg.materialize([m.ch09_orders, m.ch09_items, m.ch09_bulk], instance=instance)
    assert evals(r) == {"ch09_orders_ints": (True, "ERROR"), "ch09_items_ints": (True, "ERROR")} and ("ch09_bulk", "STEP_SUCCESS") in steps(r)   # 한 op
    r = dg.materialize([m.ch09_orders, m.ch09_items, m.ch09_bulk], instance=instance, selection=dg.AssetSelection.checks(dg.AssetCheckKey(m.ch09_items.key, "ch09_items_ints")))
    assert list(evals(r)) == ["ch09_items_ints"]                                                      # can_subset

    r = dg.materialize([m.ch09_external, m.ch09_external_registered], instance=instance)
    assert r.get_asset_check_evaluations() == []                                                      # 외부 asset 의 검사는 기본 선택에 안 들어간다
    r = dg.materialize([m.ch09_external, m.ch09_external_registered], instance=instance, selection=dg.AssetSelection.checks(m.ch09_external_registered))
    assert evals(r) == {"ch09_external_registered": (True, "ERROR")}


def test_inline_checks_live_in_the_asset_op(instance):
    r = dg.materialize([m.ch09_inline], instance=instance)
    assert evals(r) == {"ch09_inline_positive": (True, "ERROR")} and steps(r) == [("ch09_inline", "STEP_SUCCESS")]
    assert m.ch09_inline.check_keys == {dg.AssetCheckKey(m.ch09_inline.key, "ch09_inline_positive")}
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Failed to resolve asset job"):
        dg.materialize([m.ch09_inline], instance=instance, selection=dg.AssetSelection.assets(m.ch09_inline).without_checks())   # 같은 op 라 검사만 뺄 수 없다

    @dg.asset(check_specs=[dg.AssetCheckSpec("ch09_forgot", asset="ch09_forgetful")])
    def ch09_forgetful():
        return 1

    r = dg.materialize([ch09_forgetful], instance=instance, raise_on_error=False)
    assert not r.success and "has multiple outputs, but only one output was returned" in failures(r)[0]   # 선언한 검사 결과를 안 내면 실패

    r = dg.materialize([m.ch09_gate, m.ch09_after_gate], instance=instance, run_config=dg.RunConfig({"ch09_gate": m.OrdersConfig(rows=1)}))
    assert evals(r) == {"ch09_gate_ok": (True, "ERROR")} and ("ch09_after_gate", "STEP_SUCCESS") in steps(r)   # MaterializeResult(check_results=)
    r = dg.materialize([m.ch09_gate, m.ch09_after_gate], instance=instance, run_config=dg.RunConfig({"ch09_gate": m.OrdersConfig(rows=0)}), raise_on_error=False)
    assert not r.success and evals(r) == {"ch09_gate_ok": (False, "ERROR")} and steps(r) == [("ch09_gate", "STEP_FAILURE")]   # asset 은 materialize 됐지만 step 은 실패
    assert instance.get_latest_materialization_event(m.ch09_gate.key).run_id == r.run_id


def test_check_context_resources_and_partitions(instance):
    r = dg.materialize([m.ch09_orders, m.ch09_items, m.ch09_orders_enough], instance=instance, resources=RES)
    e, = r.get_asset_check_evaluations()
    assert (e.passed, e.description) == (True, "__ephemeral_asset_job__: ['ch09_orders_enough']")
    assert sorted(k.path[0] for k in m.ch09_orders_enough.keys_by_input_name.values()) == ["ch09_items", "ch09_orders"]   # additional_deps 도 입력
    assert [s for s, _ in steps(r)].index("ch09_items") < [s for s, _ in steps(r)].index("ch09_orders_ch09_orders_enough")

    r = dg.materialize([m.ch09_daily, m.ch09_daily_matches], instance=instance, partition_key="2026-12-21")
    e, = r.get_asset_check_evaluations()
    assert (e.passed, e.partition, e.metadata["partition"].value) == (True, "2026-12-21", "2026-12-21")
    assert instance.get_latest_asset_check_evaluation_record(m.ch09_daily_matches.check_key).evaluation.partition == "2026-12-21"


def test_builtin_schema_change_and_metadata_bounds_checks(instance):
    checks = [*m.ch09_schema_checks, *m.ch09_bounds_checks]
    assert [k.to_user_string() for c in checks for k in c.check_keys] == ["ch09_people:column_schema_change", "ch09_people:rows_bounds_check"]
    people = lambda **kw: dg.RunConfig({"ch09_people": m.PeopleConfig(**kw)})
    describe = lambda r: {e.check_name: (e.passed, e.severity.value, e.description) for e in r.get_asset_check_evaluations()}

    r = dg.materialize([m.ch09_people, *checks], instance=instance)
    assert describe(r) == {"column_schema_change": (True, "WARN", "The asset has been materialized fewer than 2 times"), "rows_bounds_check": (True, "ERROR", "Value `10` is within range")}
    r = dg.materialize([m.ch09_people, *checks], instance=instance, run_config=people(columns={"id": "int", "name": "string", "age": "int"}, rows=500), raise_on_error=False)
    assert r.success and describe(r) == {"column_schema_change": (False, "WARN", "Column schema changed between previous and latest materialization.\n\nAdded columns: age"),
                                         "rows_bounds_check": (False, "ERROR", "Value `500` is greater than 100")}
    r = dg.materialize([m.ch09_people, *checks], instance=instance, run_config=people(columns={"id": "bigint", "name": "string", "age": "int"}, rows=0), raise_on_error=False)
    assert describe(r)["column_schema_change"] == (False, "WARN", "Column schema changed between previous and latest materialization.\n\nColumn type changes:\n- id: int -> bigint")
    assert describe(r)["rows_bounds_check"] == (False, "ERROR", "Value `0` is less than 1")
    r = dg.materialize([m.ch09_people, *checks], instance=instance, run_config=people(columns={"id": "bigint", "name": "string", "age": "int"}, rows=50))
    assert describe(r)["column_schema_change"] == (True, "WARN", "No changes to column schema between previous and latest materialization")
