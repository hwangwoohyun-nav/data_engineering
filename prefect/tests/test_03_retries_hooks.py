"""notes/03-retries-hooks.md 의 증거. 재시도/지연/조건, 타임아웃, 상태 변경 훅, 수동 재시도."""
import os
import signal
import subprocess
import sys
import textwrap
import time
from datetime import datetime

import pytest
from conftest import FLOWS, ROOT, api, flow_run, flow_run_states, load_flows, prefect_cli, task_run, task_runs, unique, wait_for

F = load_flows("03_retries_hooks")


@pytest.fixture(autouse=True)
def _reset():
    F.reset()


def state_names(kind, run_id):
    return [(s["type"], s["name"]) for s in api("GET", f"/{kind}_states/?{kind}_id={run_id}")]


def test_task_retries_states_and_run_count():
    """실패 → AwaitingRetry(SCHEDULED) → Retrying(RUNNING) → … 재시도가 다 떨어지면 Failed. run_count 는 시도 횟수."""
    s = F.flaky_task("a", fail_times=1, return_state=True)
    assert s.is_completed() and s.result() == 2 and F.CALLS["a"] == 2
    tr = task_run(s.state_details.task_run_id)
    wait_for(lambda: api("GET", f"/task_runs/{tr['id']}")["run_count"] == 2, what="run_count 2")   # run_count 갱신도 비동기
    assert state_names("task_run", tr["id"]) == [("PENDING", "Pending"), ("RUNNING", "Running"), ("SCHEDULED", "AwaitingRetry"),
                                                 ("RUNNING", "Retrying"), ("COMPLETED", "Completed")]
    s = F.flaky_task("b", fail_times=5, return_state=True)
    assert s.is_failed() and F.CALLS["b"] == 3                                 # 1 + retries 2
    tr = task_run(s.state_details.task_run_id)
    wait_for(lambda: api("GET", f"/task_runs/{tr['id']}")["run_count"] == 3, what="run_count 3")
    wait_for(lambda: (api("GET", f"/task_runs/{tr['id']}")["state"] or {}).get("name") == "Failed", what="Failed")   # 상태 반영도 비동기


def test_retry_delays_list_backoff_jitter():
    """retry_delay_seconds 는 숫자/리스트/exponential_backoff(). AwaitingRetry 의 scheduled_time 에 지연이 들어간다."""
    t0 = time.time()
    s = F.listed_delays("c", return_state=True)
    assert s.result() == 3 and time.time() - t0 >= 0.6                         # 0.2 + 0.4
    tr = task_run(s.state_details.task_run_id)
    hist = api("GET", f"/task_run_states/?task_run_id={tr['id']}")
    waits = [h for h in hist if h["name"] == "AwaitingRetry"]
    gaps = [(datetime.fromisoformat(h["state_details"]["scheduled_time"]) - datetime.fromisoformat(h["timestamp"])).total_seconds() for h in waits]
    assert [round(g, 1) for g in gaps] == [0.2, 0.4]

    from prefect.tasks import exponential_backoff
    assert exponential_backoff(backoff_factor=2)(retries=4) == [2, 4, 8, 16]
    assert F.backoff_task.retry_delay_seconds == [0.1, 0.2] and F.backoff_task.retry_jitter_factor == 0.5
    assert F.backoff_task("d") == 3


def test_retry_condition_fn():
    """retry_condition_fn(task, task_run, state) 가 False 면 남은 재시도가 있어도 바로 Failed."""
    assert F.conditional("k", "key") == 2 and F.CALLS["k"] == 2
    s = F.conditional("v", "value", return_state=True)
    assert s.is_failed() and F.CALLS["v"] == 1
    tr = task_run(s.state_details.task_run_id)
    assert tr["run_count"] == 1 and [n for _, n in state_names("task_run", tr["id"])] == ["Pending", "Running", "Failed"]


def test_global_default_retries_apply_at_definition_time():
    """PREFECT_TASKS_DEFAULT_RETRIES 는 @task 가 평가될 때 읽힌다. 이미 만든 태스크에는 영향이 없다."""
    from prefect import task
    from prefect.settings import PREFECT_TASKS_DEFAULT_RETRIES, PREFECT_TASKS_DEFAULT_RETRY_DELAY_SECONDS, temporary_settings

    assert F.counted.retries == 0
    with temporary_settings({PREFECT_TASKS_DEFAULT_RETRIES: 2, PREFECT_TASKS_DEFAULT_RETRY_DELAY_SECONDS: [0.05, 0.1]}):
        @task
        def t():
            F.CALLS["g"] += 1
            if F.CALLS["g"] < 3:
                raise ValueError("x")
            return F.CALLS["g"]

        assert t.retries == 2 and t.retry_delay_seconds == [0.05, 0.1] and F.counted.retries == 0
    assert t() == 3                                                              # 블록 밖에서 불러도 정의 때 값이 쓰인다


def test_timeouts():
    """(플로우 재시도 테스트보다 먼저 둔다: 같은 프로세스에서 플로우 재시도 직후의 첫 플로우는 timeout 이 sleep 을 못 끊는 걸 봤다.)
    timeout_seconds 초과 → 이름 TimedOut, 타입 FAILED. 메인 스레드의 동기 태스크는 시그널로 바로 끊지만
    ThreadPool 에 submit 한 동기 태스크는 블로킹 호출을 끊지 못해 다 끝난 뒤에야 TimedOut 이 된다."""
    t0 = time.time()
    s = F.learn_flow_timeout(3, return_state=True)
    assert s.is_failed() and s.name == "TimedOut" and "exceeded timeout of 1.0 second" in s.message and time.time() - t0 < 4.0
    assert flow_run(s.state_details.flow_run_id)["state"]["name"] == "TimedOut"

    r = F.learn_task_timeout_direct()
    assert r["name"] == "TimedOut" and r["elapsed"] < 2.5                                 # 전체 스위트 부하에서 여유
    r = F.learn_task_timeout_submit()
    assert r["name"] == "TimedOut" and r["elapsed"] >= 2.0


def test_flow_retry_reruns_tasks():
    """플로우 재시도(retries=1): 같은 flow run id 로 본문을 다시 돈다. 결과를 영속화하지 않은 태스크는 다시 실행된다."""
    s = F.learn_flow_retry("f", return_state=True)
    assert s.result() == {"a": 2, "b": 2, "attempt": 2}                          # counted/flaky_task 모두 두 번 돌았다
    fr = flow_run(s.state_details.flow_run_id)
    assert fr["run_count"] == 2
    assert [n for _, n in state_names("flow_run", fr["id"])] == ["Pending", "Running", "AwaitingRetry", "Running", "Completed"]   # 플로우 재시도 상태 이름은 Retrying 이 아니라 Running
    trs = task_runs(fr["id"], n=4)
    assert sorted(t["name"].split("-")[0] for t in trs) == ["counted", "counted", "flaky_task", "flaky_task"]   # 시도마다 새 task run


def test_state_change_hooks():
    """on_running 은 시도마다, on_failure 는 재시도가 다 떨어진 뒤 한 번, on_completion 은 성공 때. 훅 예외는 삼켜진다."""
    assert F.learn_hooked_flow("h1") == "ok"
    kinds = [e[0] for e in F.EVENTS]
    assert kinds == ["flow-running", "task-running", "task-completion", "flow-completion", "decorated"]
    assert F.EVENTS[0][1:] == ("learn-hooked-flow", F.EVENTS[0][2], "Running") and F.EVENTS[2][1] == "hooked_task"

    F.reset()
    assert F.learn_hooked_flow("h2", task_fail_times=1) == "ok"
    assert [e[0] for e in F.EVENTS] == ["flow-running", "task-running", "task-running", "task-completion", "flow-completion", "decorated"]

    F.reset()
    s = F.learn_hooked_flow("h3", flow_fail=True, return_state=True)
    assert s.is_failed()
    assert [e[0] for e in F.EVENTS] == ["flow-running", "task-running", "task-completion",            # 1차 시도
                                        "flow-running", "task-running", "task-completion",            # 재시도 (태스크도 다시 돈다)
                                        "flow-failure", "bad"]                                        # Failed 는 마지막에 한 번, bad_hook 예외는 삼켜진다
    assert F.EVENTS[-1][3] == "Failed"


def test_on_crashed_hook_runs_on_sigint(tmp_path):
    """SIGINT 로 죽는 프로세스 안에서도 on_crashed 훅이 (클라이언트 쪽에서) 실행된다."""
    marker = tmp_path / "crashed.txt"
    code = f"""
    import sys; sys.path.insert(0, {str(ROOT / 'tests')!r})
    from conftest import load_flows
    load_flows("03_retries_hooks").learn_crash_hooked({str(marker)!r}, 60)
    """
    proc = subprocess.Popen([sys.executable, "-c", textwrap.dedent(code)], env=os.environ, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        wait_for(lambda: api("POST", "/flow_runs/filter", json={"flows": {"name": {"any_": ["learn-crash-hooked"]}}, "flow_runs": {"state": {"type": {"any_": ["RUNNING"]}}}}),
                 timeout=60, what="running")
        proc.send_signal(signal.SIGINT)
        proc.communicate(timeout=60)
    finally:
        if proc.poll() is None:
            proc.kill()
    assert marker.read_text().startswith("Crashed:")


def test_manual_flow_run_retry_keeps_id(tmp_path):
    """`prefect flow-run retry <id>`: 같은 id/파라미터로 다시 실행. 배포 없는 런은 --entrypoint 가 필요하고 CLI 프로세스에서 바로 돈다."""
    marker = tmp_path / "marker"
    s = F.learn_marker_flow(str(marker), return_state=True)
    assert s.is_failed() and marker.exists()
    fid = str(s.state_details.flow_run_id)
    r = prefect_cli("flow-run", "retry", fid, check=False)
    assert r.returncode != 0 and "entrypoint" in (r.stdout + r.stderr).lower()
    r = prefect_cli("flow-run", "retry", fid, "--entrypoint", f"flows/03_retries_hooks.py:learn_marker_flow")
    fr = flow_run(fid)
    assert fr["state"]["type"] == "COMPLETED" and fr["run_count"] == 2 and fr["parameters"] == {"marker": str(marker)}
    assert [n for _, n in state_names("flow_run", fid)][-3:] == ["Failed", "Running", "Completed"] or "Scheduled" in [n for _, n in state_names("flow_run", fid)]
