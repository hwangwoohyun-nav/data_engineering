"""02장: 상태(State) 모델과 최종 상태 판정."""
import time

from prefect import flow, task
from prefect.states import Completed, Failed
from prefect.utilities.annotations import quote


@task
def ok(x: int = 1) -> int:
    return x


@task
def boom(msg: str = "boom") -> int:
    raise ValueError(msg)


@task
def toggle(fail: bool):
    return Failed(message="시켜서 실패") if fail else Completed(message="시켜서 성공")


@flow
def learn_flow_raises():
    ok()
    raise RuntimeError("flow 본문 예외")


@flow
def learn_returns_states(fail: bool):
    return toggle(fail, return_state=True), ok(return_state=True)      # 상태 튜플 → 하나라도 FAILED 면 FAILED


@flow
def learn_returns_futures(fail: bool):
    f1 = boom.submit() if fail else ok.submit()
    f2 = ok.submit()
    return [f1, f2]                                                      # future 리스트도 상태로 해석


@flow
def learn_swallows_failure():
    boom(return_state=True)                                              # 상태를 받아 두기만 하면 플로우는 성공
    return "done"


@flow
def learn_manual_state(work: bool):
    if not work:
        return Completed(message="할 일 없음", name="Skipped")            # 이름만 다른 COMPLETED
    boom.submit().result(raise_on_failure=False)
    return Completed(message="실패를 무시하고 성공 처리")


@flow
def learn_nested_states(fail: bool, quoted: bool = False):
    inner = [boom.submit() if fail else ok.submit()]
    return quote([inner]) if quoted else [inner]                         # 중첩 컬렉션


@flow(flow_run_name="{run_name}")
def learn_sleep_flow(run_name: str, seconds: int = 60):
    time.sleep(seconds)
    return "woke"
