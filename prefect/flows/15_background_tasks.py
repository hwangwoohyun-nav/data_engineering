"""15장: 백그라운드 태스크. `python flows/15_background_tasks.py` 로 실행하면 태스크 워커(serve) 가 되고, 다른 프로세스가 .delay() 로 일을 보낸다."""
import os
import time
from pathlib import Path

from prefect import get_run_logger, task
from prefect.task_worker import serve


@task(persist_result=True, log_prints=True)
def add(a: int, b: int) -> int:
    print(f"{a} + {b} = {a + b}")
    return a + b


@task(persist_result=True)
def slow(seconds: float) -> dict:
    start = time.time()
    time.sleep(seconds)
    return {"start": start, "end": time.time(), "pid": os.getpid()}


@task(persist_result=True)
def boom(msg: str) -> None:
    raise ValueError(msg)


@task(persist_result=True, retries=1, retry_delay_seconds=0)
def flaky(marker: str) -> int:
    """marker 파일이 없으면 만들고 실패, 있으면 성공 (워커 프로세스에서 돌아도 상태를 파일로 공유)."""
    p = Path(marker)
    if not p.exists():
        p.write_text("tried")
        raise RuntimeError("first attempt fails")
    return 2


@task
def unpersisted(x: int) -> int:
    """persist_result 를 켜지 않은 태스크: 워커에서 돌지만 결과를 돌려받을 수 없다."""
    get_run_logger().info("unpersisted %s", x)
    return x


if __name__ == "__main__":
    port = os.environ.get("LEARN_STATUS_PORT")                      # 3.9.9 에선 status_server_port 를 주면 uvicorn 로깅 설정 충돌로 죽는다 (노트 참고)
    serve(add, slow, boom, flaky, unpersisted, limit=int(os.environ.get("LEARN_TASK_LIMIT", "2")),
          status_server_port=int(port) if port else None, timeout=float(os.environ["LEARN_TIMEOUT"]) if os.environ.get("LEARN_TIMEOUT") else None)
