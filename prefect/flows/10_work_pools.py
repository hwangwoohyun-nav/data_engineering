"""10장: 워크 풀과 워커. process 워커가 서브프로세스로 돌리는 플로우들."""
import os
import time

from prefect import flow
from prefect.runtime import deployment, flow_run


@flow(persist_result=True, log_prints=True)
def hello(name: str = "world") -> dict:
    """워커 환경(env/cwd/pid) 을 돌려준다."""
    print(f"hello {name}")
    return {"name": name, "pid": os.getpid(), "cwd": os.getcwd(), "env": os.environ.get("LEARN_ENV"),
            "extra": os.environ.get("LEARN_EXTRA"), "deployment": deployment.name, "job_variables": flow_run.job_variables,
            "work_pool": os.environ.get("PREFECT__FLOW_RUN_ID") is not None}


@flow(persist_result=True)
def slow(seconds: float = 3) -> float:
    time.sleep(seconds)
    return seconds
