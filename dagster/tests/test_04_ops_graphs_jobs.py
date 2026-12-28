"""notes/04-ops-graphs-jobs.md 의 증거. op/graph/job 모델: 분기, fan-in, 동적 출력, 재시도, hook, asset job."""
import dagster as dg
import pytest

from .conftest import chapter

m = chapter("04_ops_graphs_jobs.ops_jobs")


def step_events(result):
    kinds = {"STEP_SUCCESS", "STEP_SKIPPED", "STEP_FAILURE", "STEP_UP_FOR_RETRY", "STEP_RESTARTED"}
    return [(e.event_type_value, e.step_key) for e in result.all_events if e.step_key and e.event_type_value in kinds]


@pytest.fixture(autouse=True)
def clear_logs():
    m.ATTEMPTS.clear()
    m.HOOK_LOG.clear()


def test_optional_outputs_skip_the_other_branch_and_hooks_fire_per_op():
    r = m.ch04_branching_job.execute_in_process()
    assert r.success
    assert step_events(r) == [("STEP_SUCCESS", "ch04_parse"), ("STEP_SUCCESS", "ch04_route"), ("STEP_SKIPPED", "ch04_handle_big"), ("STEP_SUCCESS", "ch04_handle_small")]
    assert r.output_for_node("ch04_handle_small") == "small:6"
    with pytest.raises(dg.DagsterInvariantViolationError, match="No outputs found for output 'result' from node 'ch04_handle_big'"):
        r.output_for_node("ch04_handle_big")
    assert m.HOOK_LOG == [("success", "ch04_parse"), ("success", "ch04_route"), ("success", "ch04_handle_small")]   # skip 된 op 엔 hook 없음
    assert r.dagster_run.tags == {"team": "learn"}

    r = m.ch04_branching_job.execute_in_process(run_config=dg.RunConfig({"ch04_parse": m.ParseConfig(text="5,6")}))
    assert r.output_for_node("ch04_handle_big") == "big:11"
    assert ("STEP_SKIPPED", "ch04_handle_small") in step_events(r)


def test_graph_fan_in_with_aliases_and_nested_config_path():
    assert m.ch04_graph_job.execute_in_process().output_for_node("ch04_squares_graph.ch04_total") == 3     # 모두 index 0 → 1+1+1
    r = m.ch04_graph_job.execute_in_process(run_config={"ops": {"ch04_squares_graph": {"ops": {"pick_1": {"config": {"index": 1}}, "pick_2": {"config": {"index": 2}}}}}})
    assert [e.step_key for e in r.get_step_success_events()] == [
        "ch04_parse", "ch04_squares_graph.pick_0", "ch04_squares_graph.pick_1", "ch04_squares_graph.pick_2",
        "ch04_squares_graph.sq_0", "ch04_squares_graph.sq_1", "ch04_squares_graph.sq_2", "ch04_squares_graph.ch04_total"]
    assert r.output_for_node("ch04_squares_graph") == 14                                    # 1+4+9, graph 의 출력 = 마지막 op 출력
    with pytest.raises(dg.DagsterInvalidConfigError, match='Received unexpected config entry "pick_1" at path root:ops'):
        m.ch04_graph_job.execute_in_process(run_config={"ops": {"pick_1": {"config": {"index": 1}}}})   # 중첩 graph 의 op 는 graph 이름 아래
    assert m.ch04_squares_graph.execute_in_process(input_values={"nums": [1, 2, 3]}).output_value() == 3   # graph 도 job 없이 바로 실행


def test_dynamic_outputs_clone_downstream_per_mapping_key():
    r = m.ch04_dynamic_job.execute_in_process(run_config=dg.RunConfig({"ch04_parse": m.ParseConfig(text="2,3,4,5")}))
    assert [e.step_key for e in r.get_step_success_events()] == ["ch04_parse", "ch04_fan_out", "ch04_square[0]", "ch04_square[1]", "ch04_square[2]", "ch04_square[3]", "ch04_total"]
    assert r.output_for_node("ch04_square") == {"0": 4, "1": 9, "2": 16, "3": 25}
    assert r.output_for_node("ch04_total") == 54

    @dg.op(out=dg.DynamicOut())
    def ch04_dup():
        yield dg.DynamicOutput(1, mapping_key="a")
        yield dg.DynamicOutput(2, mapping_key="a")

    @dg.op(out=dg.DynamicOut())
    def ch04_dash():
        yield dg.DynamicOutput(1, mapping_key="a-b")

    @dg.op(out=dg.DynamicOut())
    def ch04_empty():
        return []

    @dg.op
    def ch04_id(x):
        return x

    @dg.op
    def ch04_count(xs: list) -> int:
        return len(xs)

    @dg.job
    def dup_job():
        ch04_dup().map(ch04_id)

    @dg.job
    def dash_job():
        ch04_dash().map(ch04_id)

    @dg.job
    def empty_job():
        ch04_count(ch04_empty().map(ch04_id).collect())

    r = dup_job.execute_in_process(raise_on_error=False)
    assert not r.success and 'yielded a DynamicOutput with mapping_key "a" multiple times' in r.get_step_failure_events()[0].event_specific_data.error.message
    r = dash_job.execute_in_process(raise_on_error=False)
    assert not r.success and '"a-b" is not a valid name' in r.get_step_failure_events()[0].event_specific_data.error.message
    r = empty_job.execute_in_process()
    assert r.success and r.output_for_node("ch04_count") == 0                            # 동적 출력 0개여도 collect 는 빈 리스트로 돈다


def test_retry_policy_retries_in_the_same_run_and_job_policy_only_fills_gaps():
    r = m.ch04_retry_job.execute_in_process()
    assert r.success
    assert m.ATTEMPTS.count("flaky:0") == 1 and m.ATTEMPTS.count("flaky:1") == 1 and m.ATTEMPTS.count("flaky:2") == 1   # 3 회 시도
    assert m.ATTEMPTS.count("manual") == 2                                               # RetryRequested(max_retries=1)
    assert r.output_for_node("ch04_flaky") == 2 and r.output_for_node("ch04_manual_retry") == 1   # retry_number 는 0 부터
    assert ("STEP_UP_FOR_RETRY", "ch04_flaky") in step_events(r) and ("STEP_RESTARTED", "ch04_flaky") in step_events(r)

    m.ATTEMPTS.clear()
    r = m.ch04_retry_job.execute_in_process(run_config=dg.RunConfig({"ch04_flaky": m.FlakyConfig(succeed_on_attempt=4)}), raise_on_error=False)
    assert not r.success and m.ATTEMPTS.count("flaky:2") == 1 and "flaky:3" not in m.ATTEMPTS      # op 정책 max_retries=2 가 job 의 1 보다 우선
    assert step_events(r)[-1] == ("STEP_FAILURE", "ch04_flaky")


def test_failure_with_allow_retries_false_bypasses_the_policy_and_failure_hook_sees_it():
    r = m.ch04_fatal_job.execute_in_process(raise_on_error=False)
    assert not r.success and m.ATTEMPTS == ["fatal"]
    assert step_events(r) == [("STEP_FAILURE", "ch04_fatal")]
    assert m.HOOK_LOG == [("failure", "ch04_fatal", "Failure")]
    data = r.get_step_failure_events()[0].event_specific_data
    assert data.error.cls_name == "Failure" and data.user_failure_data.description == "bad input, retrying will not help"


def test_asset_retry_policy_works_the_same_way():
    calls = []

    @dg.asset(retry_policy=dg.RetryPolicy(max_retries=1, delay=0))
    def ch04_retry_asset():
        calls.append(1)
        if len(calls) < 2:
            raise RuntimeError("transient")
        return 1

    assert dg.materialize([ch04_retry_asset]).success and len(calls) == 2


def test_nothing_input_orders_ops_without_passing_data():
    @dg.op
    def ch04_first():
        m.ATTEMPTS.append("first")

    @dg.op(ins={"start": dg.In(dg.Nothing)})
    def ch04_second():
        m.ATTEMPTS.append("second")

    @dg.job
    def nothing_job():
        ch04_second(start=ch04_first())

    assert nothing_job.execute_in_process().success and m.ATTEMPTS == ["first", "second"]


def test_ops_can_be_called_directly_but_graphs_cannot():
    assert m.ch04_square(4) == 16
    assert m.ch04_parse(m.ParseConfig(text="9")) == [9]
    with pytest.raises(dg.DagsterInvariantViolationError, match="Attempted to call graph 'ch04_squares_graph' outside of a composition function"):
        m.ch04_squares_graph([1, 2, 3])


def test_op_context_exposes_run_job_and_tags():
    @dg.op
    def ch04_ctx(context: dg.OpExecutionContext):
        return {"job": context.job_name, "op": context.op_def.name, "retry": context.retry_number, "tags": dict(context.run.tags)}

    @dg.graph
    def ch04_g():
        ch04_ctx()

    job = ch04_g.to_job(name="ch04_g_job", tags={"x": "1"})
    assert job.execute_in_process(tags={"y": "2"}).output_for_node("ch04_ctx") == {"job": "ch04_g_job", "op": "ch04_ctx", "retry": 0, "tags": {"x": "1", "y": "2"}}


def test_asset_job_is_a_selection_resolved_against_definitions():
    defs = dg.Definitions(assets=[m.ch04_a, m.ch04_b, m.ch04_c], jobs=[m.ch04_all_job, m.ch04_tail_job])
    tail = defs.resolve_job_def("ch04_tail_job")
    assert {n.name for n in tail.graph.nodes} == {"ch04_b", "ch04_c"}                    # 상류 ch04_a 는 선택 밖 (노드 순서는 정의 순서가 아님)
    assert defs.resolve_job_def("ch04_all_job").tags == {"kind": "asset-job"}
    r = defs.resolve_job_def("ch04_all_job").execute_in_process()
    assert [e.step_key for e in r.get_step_success_events()] == ["ch04_a", "ch04_b", "ch04_c"] and r.asset_value("ch04_c") == 3
    with pytest.raises(FileNotFoundError, match="storage/ch04_a"):
        tail.execute_in_process()                                   # 선택 밖 상류는 실행하지 않고 저장된 값을 읽는다 (ephemeral 이라 없음)
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="Failed to resolve asset job bad"):
        dg.Definitions(assets=[m.ch04_a], jobs=[dg.define_asset_job("bad", selection="nope")]).resolve_job_def("bad")
