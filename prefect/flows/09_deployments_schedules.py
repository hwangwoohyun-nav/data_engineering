"""09장: 배포와 스케줄. `python flows/09_deployments_schedules.py` 로 실행하면 serve() 로 배포 두 개를 등록하고 런을 기다린다."""
import os
import time

from prefect import flow, serve
from prefect.client.schemas.objects import ConcurrencyLimitConfig, ConcurrencyLimitStrategy
from prefect.runtime import deployment, flow_run
from prefect.schedules import Cron


@flow(persist_result=True, log_prints=True)
def greet(name: str = "world", goodbye: bool = False) -> dict:
    """인사하는 플로우 (배포 설명은 이 docstring 이 기본값)."""
    print(f"Hello {name}!")
    return {"name": name, "goodbye": goodbye, "pid": os.getpid(), "deployment": deployment.name,
            "deployment_id": str(deployment.id), "deployment_version": deployment.version,
            "deployment_parameters": deployment.parameters, "run_name": flow_run.name, "tags": sorted(flow_run.tags),
            "parent": flow_run.parent_flow_run_id}


@flow(persist_result=True)
def slow(seconds: float = 3) -> float:
    time.sleep(seconds)
    return seconds


@flow(persist_result=True)
def parent_runs_deployment(dep_name: str, as_subflow: bool = True) -> dict:
    from prefect.deployments import run_deployment
    fr = run_deployment(dep_name, parameters={"name": "child"}, timeout=90, as_subflow=as_subflow)
    return {"child_run_id": str(fr.id), "child_state": fr.state.type.value, "my_id": str(flow_run.id)}


def deployments(suffix: str):
    """테스트가 serve 하는 배포 목록. 이름은 실행마다 고유(suffix) 하게."""
    return [
        greet.to_deployment(name=f"serve-{suffix}", tags=["learn", "09"], parameters={"goodbye": True},
                            schedules=[Cron("0 9 * * MON-FRI", timezone="Asia/Seoul", slug="weekday-9am",
                                            parameters={"name": "cron-run"}, active=False)]),
        slow.to_deployment(name=f"enqueue-{suffix}", concurrency_limit=1),
        slow.to_deployment(name=f"cancel-new-{suffix}",
                           concurrency_limit=ConcurrencyLimitConfig(limit=1, collision_strategy=ConcurrencyLimitStrategy.CANCEL_NEW)),
        parent_runs_deployment.to_deployment(name=f"parent-{suffix}"),
    ]


if __name__ == "__main__":
    serve(*deployments(os.environ["LEARN_SUFFIX"]), limit=4, print_starting_message=False)
