"""notes/12-events-automations.md 의 증거. 이벤트(자동/커스텀) 조회, 자동화(반응/선제/복합, 액션, 템플릿), 배포 트리거, 일시정지/중단."""
import os
import subprocess
import sys
import threading
import time
from datetime import timedelta

import pytest
from conftest import ROOT, api, flow_run, load_flows, prefect_cli, unique, wait_for
from prefect.automations import Automation
from prefect.deployments import run_deployment
from prefect.events import emit_event
from prefect.events.actions import CancelFlowRun, DoNothing, PauseDeployment, RunDeployment
from prefect.events.schemas.automations import CompoundTrigger, EventTrigger, Posture, SequenceTrigger
from prefect.flow_runs import resume_flow_run

F = load_flows("12_events_automations")
SUFFIX = unique("e").removeprefix("learn-")


def events(name=None, resource_id=None, n=1, timeout=30, **kw):
    """/events/filter 로 이벤트를 읽는다. n 개 이상 보일 때까지 기다린다 (EventPersister 는 비동기)."""
    def fetch():
        f = {}
        if name:
            f["event"] = {"name": [name] if isinstance(name, str) else name}
        if resource_id:
            f["resource"] = {"id": [resource_id]}
        f.update(kw)
        rows = api("POST", "/events/filter", json={"filter": f, "limit": 50})["events"]      # limit 최대 50
        return rows if len(rows) >= n else None
    return wait_for(fetch, timeout=timeout, what=f"{n} events {name} {resource_id}")


def automation_events(automation_id, name="prefect.automation.triggered", n=1, timeout=30):
    return events(name, f"prefect.automation.{automation_id}", n=n, timeout=timeout)


@pytest.fixture(scope="module")
def served():
    env = {**os.environ, "LEARN_SUFFIX": SUFFIX, "PREFECT_RUNNER_POLL_FREQUENCY": "1"}
    log = open(ROOT / ".prefect" / "logs" / f"serve-{SUFFIX}.log", "w")
    proc = subprocess.Popen([sys.executable, "flows/12_events_automations.py"], cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
    names = {"notify": f"notify/notify-{SUFFIX}", "triggered": f"notify/triggered-{SUFFIX}", "slow": f"slow/slow-{SUFFIX}",
             "suspendable": f"suspendable/suspendable-{SUFFIX}"}
    try:
        wait_for(lambda: proc.poll() is None and all(api("GET", f"/deployments/name/{n}", ok=(200, 404)).get("id") for n in names.values()) or None,
                 timeout=60, what="served deployments")
        ids = {k: api("GET", f"/deployments/name/{n}")["id"] for k, n in names.items()}
        yield {"proc": proc, "names": names, "ids": ids}
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()
        for a in api("POST", "/automations/filter", json={"automations": {"name": {"any_": None}}}) if False else api("POST", "/automations/filter", json={}):
            if SUFFIX in a["name"]:
                api("DELETE", f"/automations/{a['id']}", ok=(204, 404))
        for d in api("POST", "/deployments/filter", json={"deployments": {"name": {"like_": SUFFIX}}}):
            api("DELETE", f"/deployments/{d['id']}", ok=(204, 404))


@pytest.fixture
def automation():
    """테스트가 만든 자동화를 끝나면 지운다."""
    made = []
    yield lambda a: made.append(a) or a
    for a in made:
        api("DELETE", f"/automations/{a.id}", ok=(204, 404))


def test_flow_run_state_events_are_emitted():
    """플로우/태스크 런의 상태 전이는 prefect.flow-run.<State>/prefect.task-run.<State> 이벤트로 남는다. resource 는 런(prefect.resource.id/name,
    prefect.state-type 등 라벨), related 에 flow(role flow) 와 tag 가 붙고 payload 에 initial_state/validated_state 가 있다."""
    s = F.emitting(unique("o"), f"learn.shop.{SUFFIX}", return_state=True)
    rid = f"prefect.flow-run.{s.state_details.flow_run_id}"
    evs = {e["event"]: e for e in events(resource_id=rid, n=3)}
    assert {"prefect.flow-run.Pending", "prefect.flow-run.Running", "prefect.flow-run.Completed"} <= set(evs)
    done = evs["prefect.flow-run.Completed"]
    assert done["resource"]["prefect.state-type"] == "COMPLETED" and done["resource"]["prefect.run-count"] == "1"
    assert [r["prefect.resource.role"] for r in done["related"]] == ["flow"] and done["related"][0]["prefect.resource.name"] == "emitting"
    assert done["payload"]["initial_state"]["type"] == "RUNNING" and done["payload"]["validated_state"]["type"] == "COMPLETED"
    assert done["follows"] == evs["prefect.flow-run.Running"]["id"]                       # 엔진이 상태 전이 이벤트에 follows 를 단다


def test_custom_events_emit_event_and_cli():
    """emit_event(event, resource, payload) 는 즉시 Event 객체를 돌려주고 서버에 저장된다. 런 안에서 내면 flow-run/flow 가 related 로 붙는다.
    follows 로 순서를 선언할 수 있다. prefect event emit CLI 도 있다. 이름의 prefect. 접두사는 "예약" 이지만 실제로 거부되진 않는다.
    함정: 같은 프로세스에서 플로우가 한 번 돌고 나면 런 밖에서 낸 이벤트에도 그 런이 related 로 계속 붙는다(이벤트 워커가 컨텍스트를 캐시)."""
    resource = f"learn.shop.{SUFFIX}.custom"
    s = F.emitting("o-1", resource, return_state=True)
    eid = s.result()
    (e,) = events("learn.order.created", resource, n=1)
    assert e["id"] == eid
    assert e["payload"] == {"order_id": "o-1", "amount": 3} and e["resource"]["learn.kind"] == "order"
    roles = {r["prefect.resource.role"]: r["prefect.resource.id"] for r in e["related"]}
    assert roles["flow-run"] == f"prefect.flow-run.{s.state_details.flow_run_id}" and "flow" in roles

    first = emit_event("learn.order.shipped", resource={"prefect.resource.id": resource}, payload={"order_id": "o-1"})
    second = emit_event("learn.order.delivered", resource={"prefect.resource.id": resource}, follows=first)
    (d,) = [x for x in events("learn.order.delivered", resource) if x["id"] == str(second.id)]
    assert d["follows"] == str(first.id)
    assert {r["prefect.resource.role"] for r in d["related"]} == {"flow-run", "flow"}       # 런 밖인데도 같은 프로세스에서 방금 끝난 런이 related 로 붙는다 (함정)
    prefect_cli("event", "emit", "learn.order.returned", "--resource-id", resource, "--payload", '{"why": "cli"}')
    assert events("learn.order.returned", resource)[0]["payload"] == {"why": "cli"}
    e = emit_event("prefect.fake.event", resource={"prefect.resource.id": resource})          # 예약 접두사라지만 막지 않는다 (저장된다)
    assert e is not None and events("prefect.fake.event", resource)[0]["id"] == str(e.id)


def test_reactive_automation_runs_deployment_with_templated_parameters(served, automation):
    """EventTrigger(Reactive, expect, match) + RunDeployment(source=selected, parameters 에 Jinja) : 이벤트가 오면 배포 런이 만들어지고
    parameters 가 event 로 렌더링된다. 자동화 자신도 prefect.automation.triggered / action.triggered / action.executed 이벤트를 낸다."""
    resource = f"learn.shop.{SUFFIX}.react"
    a = automation(Automation(
        name=f"react-{SUFFIX}",
        trigger=EventTrigger(expect={"learn.order.created"}, match={"prefect.resource.id": resource}, posture=Posture.Reactive, threshold=1, within=timedelta(0)),
        actions=[RunDeployment(source="selected", deployment_id=served["ids"]["notify"],
                               parameters={"customer": "{{ event.payload.order_id }}", "source": "automation:{{ automation.name }}"})],
    ).create())
    got = Automation.read(id=a.id)
    assert got.enabled and got.trigger.expect == {"learn.order.created"} and got.actions[0].type == "run-deployment"
    emit_event("learn.order.created", resource={"prefect.resource.id": resource}, payload={"order_id": "ord-7"})
    trig = automation_events(a.id)[0]
    assert trig["resource"]["prefect.resource.name"] == f"react-{SUFFIX}" and trig["resource"]["prefect.posture"] == "Reactive"
    assert [r["prefect.resource.role"] for r in trig["related"]] and trig["payload"]["triggering_event"]["payload"] == {"order_id": "ord-7"}
    automation_events(a.id, "prefect.automation.action.executed")

    def created():
        rs = api("POST", "/flow_runs/filter", json={"flow_runs": {"deployment_id": {"any_": [served["ids"]["notify"]]}}, "limit": 10})
        rs = [r for r in rs if r["parameters"].get("customer") == "ord-7"]
        return rs or None
    (fr,) = wait_for(created, timeout=30, what="automation-created run")
    assert fr["parameters"] == {"customer": "ord-7", "source": f"automation:react-{SUFFIX}"}
    assert fr["auto_scheduled"] is False and fr["idempotency_key"]
    wait_for(lambda: flow_run(fr["id"])["state"]["type"] == "COMPLETED" or None, timeout=60, what="run completed by serve")


def test_threshold_for_each_and_disable(served, automation):
    """threshold=2/within=60: 같은 for_each 값(resource id) 의 이벤트가 2개 모여야 한 번 fire. disable 하면 안 돈다. CLI ls/inspect/pause/resume."""
    base = f"learn.counter.{SUFFIX}"
    a = automation(Automation(
        name=f"count-{SUFFIX}",
        trigger=EventTrigger(expect={"learn.tick"}, match={"prefect.resource.id": f"{base}.*"}, for_each={"prefect.resource.id"},
                             posture=Posture.Reactive, threshold=2, within=timedelta(seconds=60)),
        actions=[DoNothing()],
    ).create())
    emit_event("learn.tick", resource={"prefect.resource.id": f"{base}.a"})
    emit_event("learn.tick", resource={"prefect.resource.id": f"{base}.b"})
    time.sleep(5)
    assert api("POST", "/events/filter", json={"filter": {"event": {"name": ["prefect.automation.triggered"]}, "resource": {"id": [f"prefect.automation.{a.id}"]}}})["events"] == []
    emit_event("learn.tick", resource={"prefect.resource.id": f"{base}.a"})
    (t,) = automation_events(a.id)
    assert t["payload"]["triggering_labels"] == {"prefect.resource.id": f"{base}.a"}

    prefect_cli("automation", "pause", f"count-{SUFFIX}")
    assert Automation.read(id=a.id).enabled is False
    emit_event("learn.tick", resource={"prefect.resource.id": f"{base}.b"})
    time.sleep(5)
    assert len(api("POST", "/events/filter", json={"filter": {"event": {"name": ["prefect.automation.triggered"]}, "resource": {"id": [f"prefect.automation.{a.id}"]}}})["events"]) == 1
    prefect_cli("automation", "resume", f"count-{SUFFIX}")
    assert Automation.read(id=a.id).enabled is True
    assert f"count-{SUFFIX}" in prefect_cli("automation", "ls").stdout and "learn.tick" in prefect_cli("automation", "inspect", f"count-{SUFFIX}").stdout


def test_proactive_trigger_cancels_stuck_run(served, automation):
    """Proactive: Running 뒤(after) within 10초 안에 Completed(expect) 가 안 오면 fire → CancelFlowRun(inferred). serve 가 Cancelling 을 보고
    서브프로세스를 죽여 Cancelled 로 만든다. match_related 로 특정 배포의 런만 본다."""
    a = automation(Automation(
        name=f"proactive-{SUFFIX}",
        trigger=EventTrigger(posture=Posture.Proactive, after={"prefect.flow-run.Running"}, expect={"prefect.flow-run.Completed"},
                             for_each={"prefect.resource.id"}, match={"prefect.resource.id": "prefect.flow-run.*"},
                             match_related={"prefect.resource.id": f"prefect.deployment.{served['ids']['slow']}"},
                             threshold=1, within=timedelta(seconds=10)),
        actions=[CancelFlowRun()],
    ).create())
    fr = run_deployment(served["names"]["slow"], parameters={"seconds": 60}, timeout=0)
    wait_for(lambda: flow_run(str(fr.id))["state"]["type"] == "CANCELLED" or None, timeout=90, what="cancelled by automation")
    names = [s["name"] for s in api("GET", f"/flow_run_states/?flow_run_id={fr.id}")]
    assert names[-2:] == ["Cancelling", "Cancelled"]
    t = automation_events(a.id)[0]
    assert t["resource"]["prefect.posture"] == "Proactive" and t["payload"]["triggering_labels"]["prefect.resource.id"] == f"prefect.flow-run.{fr.id}"
    ex = automation_events(a.id, "prefect.automation.action.executed")[0]
    assert {r["prefect.resource.role"] for r in ex["related"]} >= {"triggering-event", "automation-triggered-event"}   # 추적용 related


def test_compound_and_sequence_triggers(automation):
    """CompoundTrigger(require=all, within) 은 자식 트리거가 모두 fire 해야, SequenceTrigger 는 순서대로 fire 해야 한 번 fire 한다."""
    r = f"learn.pipe.{SUFFIX}"
    comp = automation(Automation(name=f"compound-{SUFFIX}", trigger=CompoundTrigger(require="all", within=timedelta(seconds=60), triggers=[
        EventTrigger(expect={"learn.a"}, match={"prefect.resource.id": r}, posture=Posture.Reactive, threshold=1, within=timedelta(0)),
        EventTrigger(expect={"learn.b"}, match={"prefect.resource.id": r}, posture=Posture.Reactive, threshold=1, within=timedelta(0))]),
        actions=[DoNothing()]).create())
    seq = automation(Automation(name=f"sequence-{SUFFIX}", trigger=SequenceTrigger(within=timedelta(seconds=60), triggers=[
        EventTrigger(expect={"learn.a"}, match={"prefect.resource.id": r}, posture=Posture.Reactive, threshold=1, within=timedelta(0)),
        EventTrigger(expect={"learn.b"}, match={"prefect.resource.id": r}, posture=Posture.Reactive, threshold=1, within=timedelta(0))]),
        actions=[DoNothing()]).create())
    b = emit_event("learn.b", resource={"prefect.resource.id": r})
    time.sleep(3)
    a = emit_event("learn.a", resource={"prefect.resource.id": r}, follows=b)
    automation_events(comp.id)                                                             # 순서 무관
    time.sleep(5)
    assert api("POST", "/events/filter", json={"filter": {"event": {"name": ["prefect.automation.triggered"]}, "resource": {"id": [f"prefect.automation.{seq.id}"]}}})["events"] == []
    emit_event("learn.b", resource={"prefect.resource.id": r}, follows=a)
    automation_events(seq.id)                                                              # a 다음 b


def test_deployment_trigger_creates_linked_automation(served):
    """to_deployment(triggers=[DeploymentEventTrigger(...)]) 는 serve/apply 때 배포에 연결된 자동화를 만든다(이름 <deployment>__automation_N,
    action run-deployment). 이벤트를 내면 그 배포의 런이 템플릿 파라미터로 생긴다. 배포를 지워도 자동화는 남는다."""
    dep_id = served["ids"]["triggered"]
    autos = [a for a in api("POST", "/automations/filter", json={}) if any(x.get("deployment_id") == dep_id for x in a["actions"])]
    assert len(autos) == 1 and autos[0]["name"].startswith(f"triggered-{SUFFIX}__automation_")
    assert autos[0]["trigger"]["expect"] == ["learn.ping"] and autos[0]["actions"][0]["parameters"]["customer"] == "{{ event.resource.id }}"
    emit_event("learn.ping", resource={"prefect.resource.id": f"learn.ping.{SUFFIX}"})
    (fr,) = wait_for(lambda: api("POST", "/flow_runs/filter", json={"flow_runs": {"deployment_id": {"any_": [dep_id]}}}) or None, timeout=30, what="triggered run")
    assert fr["parameters"] == {"customer": f"learn.ping.{SUFFIX}", "source": "deployment-trigger"}
    wait_for(lambda: flow_run(fr["id"])["state"]["type"] == "COMPLETED" or None, timeout=60, what="triggered run done")
    api("DELETE", f"/deployments/{dep_id}")
    assert api("GET", f"/automations/{autos[0]['id']}")["enabled"] is True                 # 배포를 지워도 자동화는 남는다 (직접 지워야 한다)
    api("DELETE", f"/automations/{autos[0]['id']}")


def test_pause_and_resume_in_process():
    """pause_flow_run(): 런이 Paused(PAUSED 타입) 가 되고 같은 프로세스가 폴링하며 기다린다. resume_flow_run(id) 또는 POST /flow_runs/{id}/resume 로
    이어가면 run_count 는 그대로 1 이고 같은 pid 에서 계속된다. timeout 을 넘기면 Failed."""
    holder = {}

    def resume_later():
        rs = wait_for(lambda: [r for r in api("POST", "/flow_runs/filter", json={"flow_runs": {"state": {"type": {"any_": ["PAUSED"]}}}})
                               if r["parameters"].get("tag") == SUFFIX] or None, timeout=60, what="paused run")
        holder["paused"] = rs[0]
        time.sleep(1)
        resume_flow_run(rs[0]["id"])

    t = threading.Thread(target=resume_later); t.start()
    s = F.pausable(SUFFIX, return_state=True)
    t.join()
    r = s.result()
    assert holder["paused"]["state"]["name"] == "Paused" and holder["paused"]["state"]["state_details"]["pause_timeout"]
    assert r["run_count_before"] == 1 and r["run_count_after"] == 1 and r["pid"] == os.getpid()
    names = [x["name"] for x in api("GET", f"/flow_run_states/?flow_run_id={s.state_details.flow_run_id}")]
    assert names == ["Pending", "Running", "Paused", "Running", "Completed"]


def test_suspend_and_resume_via_deployment(served):
    """suspend_flow_run(): 프로세스를 끝내고 런을 Suspended(PAUSED 타입) 로 둔다. resume 하면 Resuming→Pending 으로 돌아가 serve 가 **처음부터** 다시 돌린다
    (Running 두 번, run_count 는 그대로 1 — 재시도가 아니다). 두 번째 실행에서 같은 suspend_flow_run 에 닿으면 이미 resume 된 pause key 라 그냥 지나간다.
    배포가 아닌 런에선 suspend 를 할 수 없다."""
    fr = run_deployment(served["names"]["suspendable"], parameters={"tag": SUFFIX}, timeout=0)
    wait_for(lambda: flow_run(str(fr.id))["state"]["name"] == "Suspended" or None, timeout=60, what="suspended")
    got = flow_run(str(fr.id))
    assert got["state"]["type"] == "PAUSED" and got["run_count"] == 1
    api("POST", f"/flow_runs/{fr.id}/resume", json={})
    wait_for(lambda: flow_run(str(fr.id))["state"]["type"] == "COMPLETED" or None, timeout=90, what="resumed and completed")
    final = api("GET", f"/flow_runs/{fr.id}")
    names = [x["name"] for x in api("GET", f"/flow_run_states/?flow_run_id={fr.id}")]
    assert names == ["Scheduled", "Pending", "Submitting", "Running", "Suspended", "Resuming", "Pending", "Submitting", "Running", "Completed"]
    assert final["run_count"] == 1

    with pytest.raises(RuntimeError, match="deployment"):
        F.suspendable(SUFFIX)
