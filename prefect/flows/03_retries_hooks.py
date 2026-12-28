"""03장: 재시도, 타임아웃, 상태 변경 훅. CALLS/EVENTS 는 같은 프로세스(스레드 포함) 에서만 보인다."""
import time
from collections import defaultdict
from pathlib import Path

from prefect import flow, task
from prefect.tasks import exponential_backoff

CALLS = defaultdict(int)
EVENTS = []


def reset():
    CALLS.clear()
    EVENTS.clear()


@task(retries=2, retry_delay_seconds=0.1)
def flaky_task(key: str, fail_times: int = 1) -> int:
    CALLS[key] += 1
    if CALLS[key] <= fail_times:
        raise ValueError(f"{key} 실패 {CALLS[key]}")
    return CALLS[key]


@task(retries=3, retry_delay_seconds=[0.2, 0.4, 0.8])
def listed_delays(key: str) -> int:
    CALLS[key] += 1
    if CALLS[key] < 3:
        raise ValueError("again")
    return CALLS[key]


@task(retries=2, retry_delay_seconds=exponential_backoff(backoff_factor=0.1), retry_jitter_factor=0.5)
def backoff_task(key: str) -> int:
    CALLS[key] += 1
    if CALLS[key] < 3:
        raise ValueError("again")
    return CALLS[key]


def retry_only_key_error(task, task_run, state) -> bool:
    exc = state.result(raise_on_failure=False)
    return isinstance(exc, KeyError)


@task(retries=2, retry_delay_seconds=0.05, retry_condition_fn=retry_only_key_error)
def conditional(key: str, exc: str) -> int:
    CALLS[key] += 1
    if CALLS[key] == 1:
        raise (KeyError if exc == "key" else ValueError)(key)
    return CALLS[key]


@task
def counted(key: str) -> int:
    CALLS[key] += 1
    return CALLS[key]


@flow(retries=1, retry_delay_seconds=0.1)
def learn_flow_retry(key: str) -> dict:
    a = counted(f"{key}-task")                      # 플로우가 재시도되면 이 태스크도 다시 돈다?
    b = flaky_task(f"{key}-flaky", fail_times=0)
    CALLS[key] += 1
    if CALLS[key] == 1:
        raise RuntimeError("첫 시도 실패")
    return {"a": a, "b": b, "attempt": CALLS[key]}


@flow(timeout_seconds=1)
def learn_flow_timeout(seconds: float = 3):
    time.sleep(seconds)
    return "finished"


@task(timeout_seconds=0.5)
def slow_task(seconds: float = 2) -> str:
    time.sleep(seconds)
    return "finished"


@flow
def learn_task_timeout_direct() -> dict:
    t0 = time.time()
    s = slow_task(2, return_state=True)
    return {"name": s.name, "elapsed": time.time() - t0}


@flow
def learn_task_timeout_submit() -> dict:
    t0 = time.time()
    f = slow_task.submit(2)
    f.wait()
    return {"name": f.state.name, "elapsed": time.time() - t0}


def record(kind):
    def hook(obj, run, state):
        EVENTS.append((kind, obj.name, run.name, state.name))
    hook.__name__ = f"hook_{kind}"
    return hook


def bad_hook(flow, flow_run, state):
    EVENTS.append(("bad", flow.name, flow_run.name, state.name))
    raise RuntimeError("훅 안의 예외")


@task(retries=1, retry_delay_seconds=0.05, on_completion=[record("task-completion")], on_failure=[record("task-failure")], on_running=[record("task-running")])
def hooked_task(key: str, fail_times: int) -> int:
    CALLS[key] += 1
    if CALLS[key] <= fail_times:
        raise ValueError("fail")
    return CALLS[key]


@flow(retries=1, retry_delay_seconds=0.05, on_completion=[record("flow-completion")], on_failure=[record("flow-failure"), bad_hook], on_running=[record("flow-running")])
def learn_hooked_flow(key: str, task_fail_times: int = 0, flow_fail: bool = False):
    hooked_task(f"{key}-t", task_fail_times)
    if flow_fail:
        raise RuntimeError("플로우 실패")
    return "ok"


@learn_hooked_flow.on_completion
def decorated_hook(flow, flow_run, state):
    EVENTS.append(("decorated", flow.name, flow_run.name, state.name))


@flow
def learn_crash_hooked(marker: str, seconds: int = 60):
    time.sleep(seconds)


@learn_crash_hooked.on_crashed
def write_marker(flow, flow_run, state):
    Path(flow_run.parameters["marker"]).write_text(f"{state.name}:{flow_run.id}")


@flow
def learn_marker_flow(marker: str) -> str:
    """marker 파일이 없으면 만들고 실패, 있으면 성공 (수동 재시도 실습)."""
    p = Path(marker)
    if not p.exists():
        p.write_text("first")
        raise RuntimeError("첫 실행은 실패")
    return "second run ok"
