"""12장: 이벤트와 자동화. `python flows/12_events_automations.py` 로 실행하면 serve() 로 배포를 등록한다 (자동화의 run-deployment 대상)."""
import os
import time

from prefect import flow, serve
from prefect.events import DeploymentEventTrigger, emit_event
from prefect.flow_runs import pause_flow_run, suspend_flow_run
from prefect.runtime import flow_run


@flow(persist_result=True, log_prints=True)
def notify(customer: str = "nobody", source: str = "manual") -> dict:
    """자동화가 run-deployment 로 띄우는 플로우."""
    print(f"notify {customer} from {source}")
    return {"customer": customer, "source": source, "run_name": flow_run.name}


@flow(persist_result=True)
def slow(seconds: float = 40) -> float:
    time.sleep(seconds)
    return seconds


@flow(persist_result=True)
def emitting(order_id: str, resource: str) -> str:
    """플로우 안에서 커스텀 이벤트를 낸다. 런 안에서 내면 flow-run 이 related 로 붙는다."""
    e = emit_event(event="learn.order.created", resource={"prefect.resource.id": resource, "learn.kind": "order"},
                   payload={"order_id": order_id, "amount": 3})
    return str(e.id)


@flow(persist_result=True)
def pausable(tag: str) -> dict:
    """pause_flow_run: 같은 프로세스에서 Paused 로 멈췄다가 resume 되면 이어서 간다."""
    before = flow_run.run_count
    pause_flow_run(timeout=120, poll_interval=1)
    return {"tag": tag, "run_count_before": before, "run_count_after": flow_run.run_count, "pid": os.getpid()}


@flow(persist_result=True)
def suspendable(tag: str) -> dict:
    """suspend_flow_run: 프로세스를 끝내고 Suspended 로 두었다가 resume 되면 처음부터 다시 돈다(배포 필요)."""
    if flow_run.run_count == 1:
        suspend_flow_run(timeout=120)
    return {"tag": tag, "run_count": flow_run.run_count, "pid": os.getpid()}


def deployments(suffix: str):
    return [
        notify.to_deployment(name=f"notify-{suffix}"),
        notify.to_deployment(name=f"triggered-{suffix}", triggers=[
            DeploymentEventTrigger(expect={"learn.ping"}, match={"prefect.resource.id": f"learn.ping.{suffix}"},
                                   parameters={"customer": "{{ event.resource.id }}", "source": "deployment-trigger"})]),
        slow.to_deployment(name=f"slow-{suffix}"),
        suspendable.to_deployment(name=f"suspendable-{suffix}"),
    ]


if __name__ == "__main__":
    serve(*deployments(os.environ["LEARN_SUFFIX"]), limit=4, print_starting_message=False)
