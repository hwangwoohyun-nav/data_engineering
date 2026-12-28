"""notes/09-deployments-schedules.md 의 증거. to_deployment/apply, serve 프로세스, run_deployment, 스케줄(cron/interval/rrule), 동시성 제한, Late."""
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

import pytest
from conftest import ROOT, api, flow_run, flow_run_states, load_flows, prefect_cli, task_runs, unique, wait_for
from prefect.deployments import run_deployment
from prefect.schedules import Cron, Interval, RRule

F = load_flows("09_deployments_schedules")
SUFFIX = unique("d").removeprefix("learn-")


def dep(flow_name, name):
    return api("GET", f"/deployments/name/{flow_name}/{name}")


def runs_of(deployment_id, state_types=None):
    f = {"deployment_id": {"any_": [deployment_id]}}
    if state_types:
        f["state"] = {"type": {"any_": state_types}}
    return api("POST", "/flow_runs/filter", json={"flow_runs": f, "limit": 200, "sort": "EXPECTED_START_TIME_ASC"})


@pytest.fixture(scope="module")
def served():
    """flows/09_deployments_schedules.py 를 serve 프로세스로 띄우고 배포 4개가 등록될 때까지 기다린다. 끝나면 내리고 배포를 지운다."""
    env = {**os.environ, "LEARN_SUFFIX": SUFFIX, "PREFECT_RUNNER_POLL_FREQUENCY": "1"}
    log = open(ROOT / ".prefect" / "logs" / f"serve-{SUFFIX}.log", "w")
    proc = subprocess.Popen([sys.executable, "flows/09_deployments_schedules.py"], cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
    names = {"greet": f"serve-{SUFFIX}", "slow": f"enqueue-{SUFFIX}", "slow2": f"cancel-new-{SUFFIX}", "parent": f"parent-{SUFFIX}"}
    full = [f"greet/{names['greet']}", f"slow/{names['slow']}", f"slow/{names['slow2']}", f"parent-runs-deployment/{names['parent']}"]
    try:
        wait_for(lambda: proc.poll() is None and all(api("GET", f"/deployments/name/{n}", ok=(200, 404)).get("id") for n in full) or None,
                 timeout=60, what="served deployments")
        yield {"proc": proc, "names": names}
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()
        for d in api("POST", "/deployments/filter", json={"deployments": {"name": {"like_": SUFFIX}}}):
            api("DELETE", f"/deployments/{d['id']}", ok=(204, 404))


def test_to_deployment_builds_object_and_apply_registers(tmp_path):
    """to_deployment 는 서버에 아무것도 안 만든다(RunnerDeployment 객체). apply() 가 등록한다. 등록된 배포의 필드:
    entrypoint 는 파일 경로:함수, path 는 ".", description 은 docstring, version 은 git 커밋 앞 8자, paused False,
    parameters/parameter_openapi_schema/enforce_parameter_schema, work_pool_name 은 None(serve 방식)."""
    name = unique("apply")
    d = F.greet.to_deployment(name=name, tags=["x"], parameters={"name": "bob"}, version="v1")
    assert type(d).__name__ == "RunnerDeployment" and d.entrypoint.endswith("flows/09_deployments_schedules.py:greet")
    assert api("GET", f"/deployments/name/greet/{name}", ok=(404,))
    dep_id = str(d.apply())
    try:
        got = api("GET", f"/deployments/{dep_id}")
        assert got["name"] == name and got["entrypoint"] == "flows/09_deployments_schedules.py:greet" and got["path"] == "."   # path 는 cwd 기준 상대(".")
        assert got["description"] == "인사하는 플로우 (배포 설명은 이 docstring 이 기본값)." and got["version"] == "v1"
        assert got["parameters"] == {"name": "bob"} and got["tags"] == ["x"] and got["paused"] is False and got["schedules"] == []
        assert got["work_pool_name"] is None and got["enforce_parameter_schema"] is True
        assert got["parameter_openapi_schema"]["properties"]["goodbye"]["default"] is False
        assert api("GET", f"/flows/{got['flow_id']}")["name"] == "greet"

        d2 = F.greet.to_deployment(name=name)
        assert str(d2.apply()) == dep_id                                                   # 같은 flow/이름이면 갱신(id 유지)
        got = api("GET", f"/deployments/{dep_id}")
        recent = subprocess.run(["git", "log", "-5", "--format=%H"], capture_output=True, text=True, cwd=ROOT).stdout.split()
        assert got["version"] in [h[:8] for h in recent]                                  # git 레포 안이면 HEAD 커밋 해시 앞 8자 (다른 세션이 동시에 커밋하므로 최근 5개)
        assert got["parameters"] == {} and got["tags"] == []
        out = prefect_cli("deployment", "inspect", f"greet/{name}").stdout
        assert name in out and "flows/09_deployments_schedules.py:greet" in out
        assert f"greet/{name}" in prefect_cli("deployment", "ls").stdout
    finally:
        prefect_cli("deployment", "delete", f"greet/{name}", input="y\n")
    assert api("GET", f"/deployments/{dep_id}", ok=(404,))


def test_schedules_cron_interval_rrule_and_scheduler_creates_runs():
    """스케줄은 배포에 여러 개(slug, timezone, parameters, active). 스케줄러가 min_runs(3) 개 이상의 SCHEDULED 런을 미리 만들고
    스케줄의 parameters 가 배포 기본값 위에 덮인다. 스케줄을 비활성화하면 그 스케줄의 예정 런이 사라진다. 잘못된 cron 은 422."""
    name = unique("sched")
    d = F.greet.to_deployment(name=name, parameters={"goodbye": True}, schedules=[
        Interval(60, slug="every-minute", parameters={"name": "interval"}),
        Cron("0 9 * * MON-FRI", timezone="Asia/Seoul", slug="weekday-9am", parameters={"name": "cron"}),
        RRule("FREQ=MONTHLY;BYDAY=-1FR", slug="last-friday", active=False)])
    dep_id = str(d.apply())
    try:
        scheds = {s["slug"]: s for s in api("GET", f"/deployments/{dep_id}/schedules")}
        assert set(scheds) == {"every-minute", "weekday-9am", "last-friday"}
        assert scheds["every-minute"]["schedule"] == {"interval": 60.0, "anchor_date": scheds["every-minute"]["schedule"]["anchor_date"], "timezone": "UTC"}
        assert scheds["weekday-9am"]["schedule"] == {"cron": "0 9 * * MON-FRI", "timezone": "Asia/Seoul", "day_or": True}
        assert scheds["last-friday"]["schedule"]["rrule"].endswith("\nFREQ=MONTHLY;BYDAY=-1FR") and scheds["last-friday"]["schedule"]["rrule"].startswith("DTSTART:")
        assert scheds["last-friday"]["schedule"]["timezone"] == "UTC" and scheds["last-friday"]["active"] is False
        assert scheds["every-minute"]["parameters"] == {"name": "interval"}

        runs = wait_for(lambda: (r := None) or (lambda rs: rs if len(rs) >= 6 else None)(runs_of(dep_id, ["SCHEDULED"])), timeout=30, what="scheduled runs")
        by_name = {}
        for r in runs:
            by_name.setdefault(r["parameters"]["name"], []).append(r)
        assert len(by_name["interval"]) >= 3 and len(by_name["cron"]) >= 3 and set(by_name) == {"interval", "cron"}
        assert all(r["parameters"]["goodbye"] is True and r["state"]["name"] == "Scheduled" and r["auto_scheduled"] for r in runs)
        starts = [datetime.fromisoformat(r["expected_start_time"]) for r in by_name["interval"]]
        assert all((b - a) == timedelta(seconds=60) for a, b in zip(starts, starts[1:]))
        assert all(datetime.fromisoformat(r["expected_start_time"]).astimezone(timezone(timedelta(hours=9))).hour == 9 for r in by_name["cron"])

        prefect_cli("deployment", "schedule", "pause", f"greet/{name}", scheds["every-minute"]["id"])
        wait_for(lambda: not [r for r in runs_of(dep_id, ["SCHEDULED"]) if r["parameters"]["name"] == "interval"] or None,
                 timeout=30, what="interval runs removed")
        wait_for(lambda: [r for r in runs_of(dep_id, ["SCHEDULED"]) if r["parameters"]["name"] == "cron"] or None,
                 timeout=30, what="cron runs recreated")                                   # 스케줄을 바꾸면 예정 런을 전부 지우고 스케줄러가 다시 만든다
        prefect_cli("deployment", "schedule", "create", f"greet/{name}", "--interval", "30", "--replace", input="y\n")
        scheds = api("GET", f"/deployments/{dep_id}/schedules")
        assert len(scheds) == 1 and scheds[0]["schedule"]["interval"] == 30.0 and scheds[0]["slug"] is None
        wait_for(lambda: not [r for r in runs_of(dep_id, ["SCHEDULED"]) if r["parameters"]["name"] == "cron"] or None,
                 timeout=30, what="cron runs removed after --replace")
        prefect_cli("deployment", "schedule", "clear", f"greet/{name}", input="y\n")
        assert api("GET", f"/deployments/{dep_id}/schedules") == []
        wait_for(lambda: not runs_of(dep_id, ["SCHEDULED"]) or None, timeout=30, what="all scheduled runs removed")

        r = api("POST", f"/deployments/{dep_id}/schedules", json=[{"schedule": {"cron": "not a cron"}, "active": True}], ok=(422,))
        assert "cron" in str(r).lower()
    finally:
        api("DELETE", f"/deployments/{dep_id}", ok=(204, 404))


def test_run_deployment_executes_in_serve_subprocess(served):
    """run_deployment 은 SCHEDULED 런을 만들고 serve 프로세스가 집어 자식 프로세스에서 돌린다(pid 가 serve 와 다르다).
    런은 배포의 parameters/tags 를 물려받고 runtime.deployment 로 자기 배포를 안다. 결과는 persist_result 로 읽는다."""
    names = served["names"]
    fr = run_deployment(f"greet/{names['greet']}", parameters={"name": "alice"}, timeout=90)
    assert fr.state.is_completed() and fr.deployment_id is not None
    r = fr.state.result()
    assert r["name"] == "alice" and r["goodbye"] is True                                       # 배포 기본값 + 호출 파라미터
    assert r["pid"] not in (os.getpid(), served["proc"].pid)
    assert r["deployment"] == names["greet"] and r["deployment_id"] == str(fr.deployment_id)
    assert r["tags"] == ["09", "learn"] and r["run_name"] == fr.name and r["parent"] is None
    assert len(r["deployment_version"]) == 8 and r["deployment_parameters"] == {"goodbye": True, "name": "alice"}   # runtime.deployment.parameters 는 이 런의 실제 파라미터
    states = api("GET", f"/flow_run_states/?flow_run_id={fr.id}")
    assert [(s["type"], s["name"]) for s in states] == [("SCHEDULED", "Scheduled"), ("PENDING", "Pending"), ("PENDING", "Submitting"),
                                                         ("RUNNING", "Running"), ("COMPLETED", "Completed")]   # runner 가 집으면 Pending → 프로세스 띄우며 Submitting
    assert api("GET", f"/flow_runs/{fr.id}")["infrastructure_pid"] is None                  # serve 의 서브프로세스는 infrastructure_pid 를 안 남긴다 (worker 와 다름)


def test_run_deployment_options_and_cli(served):
    """timeout=0 은 SCHEDULED 상태로 바로 돌아온다. scheduled_time 으로 예약. flow_run_name/tags 지정. idempotency_key 로 중복 방지.
    enforce_parameter_schema 라 타입이 틀린 파라미터는 422. CLI `prefect deployment run --param --watch`."""
    names = served["names"]
    name = f"greet/{names['greet']}"
    later = datetime.now(timezone.utc) + timedelta(hours=1)
    fr = run_deployment(name, timeout=0, scheduled_time=later, flow_run_name="later-run", tags=["extra"])
    assert fr.state.is_scheduled() and fr.name == "later-run" and abs((fr.expected_start_time - later).total_seconds()) < 1
    assert sorted(fr.tags) == ["09", "extra", "learn"]
    api("POST", f"/flow_runs/{fr.id}/set_state", json={"state": {"type": "CANCELLED"}, "force": True})

    a = run_deployment(name, timeout=0, idempotency_key="learn-idem-" + SUFFIX, scheduled_time=later)
    b = run_deployment(name, timeout=0, idempotency_key="learn-idem-" + SUFFIX, scheduled_time=later)
    assert a.id == b.id
    api("POST", f"/flow_runs/{a.id}/set_state", json={"state": {"type": "CANCELLED"}, "force": True})

    with pytest.raises(Exception) as e:
        run_deployment(name, timeout=0, parameters={"goodbye": "not-a-bool"})
    assert "422" in str(e.value) or "validation" in str(e.value).lower()

    out = prefect_cli("deployment", "run", name, "--param", f"name=cli-{SUFFIX}", "--flow-run-name", "run-{name}", "--watch").stdout
    assert "Completed" in out
    runs = api("POST", "/flow_runs/filter", json={"flow_runs": {"name": {"any_": [f"run-cli-{SUFFIX}"]}}})
    assert len(runs) == 1 and runs[0]["state"]["type"] == "COMPLETED" and runs[0]["parameters"]["name"] == f"cli-{SUFFIX}"


def test_run_deployment_inside_flow_links_as_subflow(served):
    """플로우 안에서 run_deployment 를 부르면(as_subflow=True 기본) 자식 런이 부모의 서브플로우로 연결된다(parent_task_run_id).
    as_subflow=False 면 독립 런."""
    names = served["names"]
    fr = run_deployment(f"parent-runs-deployment/{names['parent']}", parameters={"dep_name": f"greet/{names['greet']}"}, timeout=120)
    assert fr.state.is_completed()
    r = fr.state.result()
    child = api("GET", f"/flow_runs/{r['child_run_id']}")
    assert r["child_state"] == "COMPLETED" and child["parent_task_run_id"] is not None
    assert api("GET", f"/task_runs/{child['parent_task_run_id']}")["flow_run_id"] == r["my_id"]

    fr = run_deployment(f"parent-runs-deployment/{names['parent']}", parameters={"dep_name": f"greet/{names['greet']}", "as_subflow": False}, timeout=120)
    child = api("GET", f"/flow_runs/{fr.state.result()['child_run_id']}")
    assert child["parent_task_run_id"] is None


def test_deployment_concurrency_limit_enqueue_vs_cancel_new(served):
    """concurrency_limit=1: ENQUEUE(기본) 면 두 번째 런이 AwaitingConcurrencySlot 으로 기다렸다 돈다. CANCEL_NEW 면 두 번째가 취소된다."""
    names = served["names"]
    a = run_deployment(f"slow/{names['slow']}", parameters={"seconds": 4}, timeout=0)
    time.sleep(1.5)
    b = run_deployment(f"slow/{names['slow']}", parameters={"seconds": 0.5}, timeout=0)
    wait_for(lambda: api("GET", f"/flow_runs/{b.id}")["state"]["type"] == "COMPLETED" or None, timeout=60, what="second run done")
    names_b = [s["name"] for s in api("GET", f"/flow_run_states/?flow_run_id={b.id}")]
    assert "AwaitingConcurrencySlot" in names_b and names_b[-1] == "Completed"
    assert api("GET", f"/flow_runs/{b.id}")["start_time"] > api("GET", f"/flow_runs/{a.id}")["end_time"]

    a = run_deployment(f"slow/{names['slow2']}", parameters={"seconds": 4}, timeout=0)
    time.sleep(1.5)
    b = run_deployment(f"slow/{names['slow2']}", parameters={"seconds": 0.5}, timeout=0)
    wait_for(lambda: api("GET", f"/flow_runs/{b.id}")["state"]["type"] in ("CANCELLED", "COMPLETED") or None, timeout=60, what="second run final")
    assert api("GET", f"/flow_runs/{b.id}")["state"]["type"] == "CANCELLED"
    wait_for(lambda: api("GET", f"/flow_runs/{a.id}")["state"]["type"] == "COMPLETED" or None, timeout=60, what="first run done")
    d = dep("slow", names["slow2"])
    assert d["concurrency_limit"] is None and d["concurrency_options"]["collision_strategy"] == "CANCEL_NEW"
    assert d["global_concurrency_limit"]["limit"] == 1 and d["global_concurrency_limit"]["name"] == f"deployment:{d['id']}"   # 06장의 전역 제한으로 구현


def test_late_runs_and_serve_shutdown_pauses_schedules(served):
    """serve 를 내리면(pause_on_shutdown=True 기본) 배포가 paused=True 가 된다(스케줄의 active 는 그대로). 배포 자체는 남고,
    다음 serve 가 paused=False 로 되살린다. 아무도 집지 않는 SCHEDULED 런은 예정 시각 + late_runs.after_seconds(5s) 뒤 'Late' 상태 이름이 된다."""
    names = served["names"]
    greet_dep = dep("greet", names["greet"])
    assert greet_dep["paused"] is False and greet_dep["schedules"][0]["active"] is False and greet_dep["schedules"][0]["slug"] == "weekday-9am"

    proc = served["proc"]
    proc.terminate(); proc.wait(timeout=30)
    assert proc.returncode == 0
    greet_dep = dep("greet", names["greet"])
    assert greet_dep["id"] and greet_dep["paused"] is True and greet_dep["schedules"][0]["active"] is False

    fr = run_deployment(f"greet/{names['greet']}", timeout=0)
    assert fr.state.name == "Scheduled"
    wait_for(lambda: api("GET", f"/flow_runs/{fr.id}")["state"]["name"] == "Late" or None, timeout=30, what="Late")
    assert api("GET", f"/flow_runs/{fr.id}")["state"]["type"] == "SCHEDULED"
    api("POST", f"/flow_runs/{fr.id}/set_state", json={"state": {"type": "CANCELLED"}, "force": True})
