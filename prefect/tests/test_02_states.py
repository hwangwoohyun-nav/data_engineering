"""notes/02-states.md 의 증거. 상태 객체, 최종 상태 판정 규칙, 서버의 상태 이력/전이 규칙, Crashed."""
import os
import signal
import subprocess
import sys
import textwrap

import pytest
from prefect.states import Completed, Failed, State, StateType
from conftest import FLOWS, api, flow_run, flow_run_states, load_flows, task_runs, unique, wait_for

F = load_flows("02_states")


def test_state_object_name_vs_type():
    """State 는 type(오케스트레이션 논리) 과 name(표시용) 을 따로 가진다. Completed(name="Skipped") 처럼 이름만 바꿀 수 있다."""
    s = Completed(message="m", name="Skipped")
    assert s.type == StateType.COMPLETED and s.name == "Skipped" and s.is_completed() and s.is_final()
    assert Failed().name == "Failed" and Failed().is_failed() and not Failed().is_completed()
    assert State(type=StateType.RUNNING).name == "Running" and not State(type=StateType.RUNNING).is_final()
    assert {t.value for t in StateType} == {"SCHEDULED", "PENDING", "RUNNING", "COMPLETED", "FAILED", "CANCELLED", "CRASHED", "PAUSED", "CANCELLING"}


def test_exception_in_flow_body_fails_and_result_reraises():
    """플로우 본문 예외 → FAILED. 직접 호출은 예외를 그대로 던지고, return_state=True 면 상태를 돌려주며 .result() 가 다시 던진다."""
    with pytest.raises(RuntimeError, match="flow 본문 예외"):
        F.learn_flow_raises()
    state = F.learn_flow_raises(return_state=True)
    assert state.is_failed() and "flow 본문 예외" in state.message
    with pytest.raises(RuntimeError):
        state.result()
    exc = state.result(raise_on_failure=False)
    assert isinstance(exc, RuntimeError)
    fr = flow_run(state.state_details.flow_run_id)
    assert fr["state"]["type"] == "FAILED" and "RuntimeError" in fr["state"]["message"]
    assert flow_run_states(fr["id"]) == ["PENDING", "RUNNING", "FAILED"]
    (tr,) = task_runs(fr["id"], n=1)
    assert tr["state"]["type"] == "COMPLETED"                              # 태스크는 멀쩡히 끝났다


def test_returned_states_and_futures_decide_final_state():
    """반환값이 상태/future 의 컬렉션이면 하나라도 FAILED 일 때 FAILED. 상태를 받아 두기만 하고 반환하지 않으면 COMPLETED."""
    assert F.learn_returns_states(False, return_state=True).is_completed()
    s = F.learn_returns_states(True, return_state=True)
    assert s.is_failed() and "1/2 states failed" in s.message
    assert F.learn_returns_futures(False, return_state=True).is_completed()
    assert F.learn_returns_futures(True, return_state=True).is_failed()
    assert F.learn_swallows_failure(return_state=True).is_completed()
    r = F.learn_returns_futures(True)                                      # 직접 호출해도 예외가 안 난다: 반환값(State 리스트) 을 그대로 돌려준다
    assert [x.type for x in r] == [StateType.FAILED, StateType.COMPLETED] and isinstance(r[0].result(raise_on_failure=False), ValueError)
    r = F.learn_returns_states(True)
    assert isinstance(r, tuple) and r[0].is_failed()


def test_task_returning_failed_state():
    """태스크가 Failed() 를 반환하면 그 task run 은 FAILED 이고 직접 호출한 쪽에는 예외가 던져진다."""
    r = F.toggle(True)                                                     # 예외가 아니라 반환한 State 객체가 그대로 온다
    assert isinstance(r, State) and r.is_failed() and r.message == "시켜서 실패"
    s = F.toggle(True, return_state=True)
    assert s.is_failed() and s.message == "시켜서 실패" and s.result(raise_on_failure=False) is None
    assert F.toggle(False).message == "시켜서 성공"


def test_manual_and_custom_named_state():
    """플로우가 State 를 반환하면 그게 최종 상태. 이름만 바꾼 Completed(name="Skipped") 는 서버에도 그 이름으로 남는다."""
    s = F.learn_manual_state(False, return_state=True)
    assert s.name == "Skipped" and s.type == StateType.COMPLETED
    fr = flow_run(s.state_details.flow_run_id)
    assert fr["state"]["name"] == "Skipped" and fr["state"]["type"] == "COMPLETED" and fr["state_name"] == "Skipped"
    s = F.learn_manual_state(True, return_state=True)                      # 태스크가 실패해도 Completed 를 반환하면 성공
    assert s.is_completed() and s.message == "실패를 무시하고 성공 처리"
    (tr,) = task_runs(s.state_details.flow_run_id, n=1)
    assert tr["state"]["type"] == "FAILED"


def test_nested_state_collections_are_data_by_default():
    """중첩 컬렉션([[future]]) 은 기본적으로 데이터로 취급돼 COMPLETED. 실험 설정을 켜면 깊이와 무관하게 집계, quote() 는 항상 데이터."""
    from prefect.settings import PREFECT_EXPERIMENTS_AGGREGATE_NESTED_STATES, temporary_settings

    assert F.learn_nested_states(True, return_state=True).is_completed()
    with temporary_settings({PREFECT_EXPERIMENTS_AGGREGATE_NESTED_STATES: True}):
        assert F.learn_nested_states(True, return_state=True).is_failed()
        assert F.learn_nested_states(True, quoted=True, return_state=True).is_completed()
        assert F.learn_nested_states(False, return_state=True).is_completed()


def test_state_history_and_timestamps():
    """서버의 상태 이력: PENDING → RUNNING → COMPLETED, 각 상태에 timestamp. flow run 의 start_time/end_time/total_run_time 도 채워진다."""
    s = F.learn_returns_states(False, return_state=True)
    fr = flow_run(s.state_details.flow_run_id)
    hist = api("GET", f"/flow_run_states/?flow_run_id={fr['id']}")
    assert [h["type"] for h in hist] == ["PENDING", "RUNNING", "COMPLETED"]
    assert hist[0]["timestamp"] < hist[1]["timestamp"] < hist[2]["timestamp"]
    assert fr["start_time"] and fr["end_time"] and fr["total_run_time"] > 0 and fr["run_count"] == 1
    trs = task_runs(fr["id"], n=2)
    for t in trs:
        th = api("GET", f"/task_run_states/?task_run_id={t['id']}")
        assert [h["type"] for h in th] == ["PENDING", "RUNNING", "COMPLETED"], t["name"]


def test_server_orchestration_rejects_completed_to_pending():
    """상태 전이는 서버 오케스트레이션 규칙을 거친다: 끝난 런을 PENDING 으로 되돌리는 건 거부(ABORT/REJECT), force=true 면 통과."""
    s = F.learn_returns_states(False, return_state=True)
    fid = s.state_details.flow_run_id
    r = api("POST", f"/flow_runs/{fid}/set_state", json={"state": {"type": "PENDING", "name": "Pending"}})
    assert r["status"] in ("REJECT", "ABORT") and r["details"]["type"] in ("reject_details", "abort_details")
    assert flow_run(fid)["state"]["type"] == "COMPLETED"
    r = api("POST", f"/flow_runs/{fid}/set_state", json={"state": {"type": "PENDING", "name": "Pending"}, "force": True})
    assert r["status"] == "ACCEPT"
    assert flow_run(fid)["state"]["type"] == "PENDING"
    r = api("POST", f"/flow_runs/{fid}/set_state", json={"state": {"type": "COMPLETED", "name": "Completed"}, "force": True})
    assert r["status"] == "ACCEPT"


def test_sigint_makes_crashed():
    """실행 중인 프로세스가 SIGINT/SIGTERM 으로 죽으면 코드 예외가 아니므로 FAILED 가 아니라 CRASHED."""
    name = unique("crash")
    code = f"""
    import sys; sys.path.insert(0, {str(FLOWS.parent / 'tests')!r})
    from conftest import load_flows
    load_flows("02_states").learn_sleep_flow({name!r}, 60)
    """
    proc = subprocess.Popen([sys.executable, "-c", textwrap.dedent(code)], env=os.environ, cwd=FLOWS.parent,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        fr = wait_for(lambda: next(iter(api("POST", "/flow_runs/filter", json={"flow_runs": {"name": {"any_": [name]}, "state": {"type": {"any_": ["RUNNING"]}}}})), None),
                      timeout=60, what="running flow run")
        proc.send_signal(signal.SIGINT)
        out, _ = proc.communicate(timeout=60)
    finally:
        if proc.poll() is None:
            proc.kill()
    assert proc.returncode != 0
    def crashed():
        r = flow_run(fr["id"])
        return r if r["state"]["type"] == "CRASHED" else None

    fr = wait_for(crashed, timeout=30, what="crashed")
    assert fr["state"]["name"] == "Crashed" and "interrupt" in fr["state"]["message"].lower()
    assert flow_run_states(fr["id"]) == ["PENDING", "RUNNING", "CRASHED"]
