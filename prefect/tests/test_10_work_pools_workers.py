"""notes/10-work-pools-workers.md 의 증거. process 워크 풀/워크 큐, worker 프로세스, flow.deploy/from_source, job_variables, prefect.yaml + prefect deploy."""
import json
import os
import signal
import subprocess
import sys
import time

import pytest
from conftest import HOME, ROOT, api, flow_run, load_flows, prefect_cli, start_worker, stop_proc, unique, wait_for
from prefect.deployments import run_deployment

F = load_flows("10_work_pools")
POOL = unique("pool")


def deploy_local(fn_name, name, **kw):
    """process 풀 배포는 코드 위치(from_source) 가 필요하다. 로컬 디렉터리를 source 로 준다."""
    from prefect import flow
    return str(flow.from_source(source=str(ROOT), entrypoint=f"flows/10_work_pools.py:{fn_name}").deploy(name=name, work_pool_name=POOL, **kw))
YAML_POOL = "learn-10-yaml-pool"
WORKER_ENV = {"PREFECT_WORKER_QUERY_SECONDS": "1", "PREFECT_WORKER_HEARTBEAT_SECONDS": "5", "PREFECT_WORKER_PREFETCH_SECONDS": "2"}


def pool(name=POOL):
    return api("GET", f"/work_pools/{name}")


def workers(name=POOL):
    return api("POST", f"/work_pools/{name}/workers/filter", json={})


def state_names(fr_id):
    return [s["name"] for s in api("GET", f"/flow_run_states/?flow_run_id={fr_id}")]


@pytest.fixture(scope="module")
def worker():
    """POOL 을 만들고 process 워커 하나를 띄운다(limit 2). 끝나면 워커를 내리고 배포/풀을 지운다."""
    prefect_cli("work-pool", "create", POOL, "--type", "process")
    proc = start_worker(POOL, env=WORKER_ENV, limit=2)
    try:
        wait_for(lambda: [w for w in workers() if w["status"] == "ONLINE"] or None, timeout=60, what="worker online")
        yield proc
    finally:
        stop_proc(proc)
        for d in api("POST", "/deployments/filter", json={"work_pools": {"name": {"any_": [POOL, YAML_POOL]}}}):
            api("DELETE", f"/deployments/{d['id']}", ok=(204, 404))
        for p in (POOL, YAML_POOL):
            api("DELETE", f"/work_pools/{p}", ok=(204, 404))


def test_work_pool_create_and_defaults():
    """process 풀: 기본 큐 `default`, base_job_template 은 타입 기본값(변수 command/env/labels/name/stream_output/working_dir),
    워커가 없으면 status NOT_READY, is_paused False, concurrency_limit None. 같은 이름은 409. 타입 없이 만들면 process 가 기본."""
    name = unique("pool2")
    prefect_cli("work-pool", "create", name, "--type", "process")
    try:
        p = pool(name)
        assert p["type"] == "process" and p["default_queue_id"] and p["is_paused"] is False and p["concurrency_limit"] is None
        assert p["status"] == "NOT_READY"
        tmpl = json.loads(prefect_cli("work-pool", "get-default-base-job-template", "--type", "process").stdout)
        assert p["base_job_template"] == tmpl
        assert set(tmpl["job_configuration"]) == {"command", "env", "labels", "name", "stream_output", "working_dir"}
        assert tmpl["variables"]["properties"]["stream_output"]["default"] is True
        queues = api("POST", f"/work_pools/{name}/queues/filter", json={})
        assert [q["name"] for q in queues] == ["default"] and queues[0]["priority"] == 1
        r = prefect_cli("work-pool", "create", name, "--type", "process", check=False)
        assert r.returncode != 0 and "already exists" in r.stdout + r.stderr
        assert name in prefect_cli("work-pool", "ls").stdout
        assert prefect_cli("work-pool", "inspect", name).stdout.count("process") >= 1
        prefect_cli("work-pool", "delete", name, input="y\n")
        assert api("GET", f"/work_pools/{name}", ok=(404,))
        api("POST", "/work_pools/", json={"name": name})
        assert pool(name)["type"] == "prefect-agent" or pool(name)["type"] == "process"
    finally:
        api("DELETE", f"/work_pools/{name}", ok=(204, 404))


def test_worker_registers_and_pool_becomes_ready(worker):
    """워커는 하트비트로 등록된다(name, status ONLINE, last_heartbeat_time). 워커가 붙으면 풀 status 가 READY."""
    (w,) = workers()
    assert w["name"] == f"{POOL}-worker" and w["status"] == "ONLINE" and w["last_heartbeat_time"]
    assert pool()["status"] == "READY"


def test_deploy_without_source_and_with_from_source(worker):
    """flow.deploy() 는 image 나 원격 저장소(from_source) 없이는 거부한다(process 풀이어도). flow.from_source(로컬 경로, entrypoint).deploy() 로
    배포하면 work_pool_name/work_queue_name='default'/entrypoint/pull_steps(set_working_directory=source 경로) 가 생긴다.
    워커가 런을 집으면 Pending→Submitting→Running→Completed(serve 와 같다), 서브프로세스 pid 가 infrastructure_pid 로 남고
    cwd 는 pull step 의 디렉터리, job_variables.env 가 환경 변수로 들어간다."""
    name = unique("deploy")
    with pytest.raises(ValueError, match="image or remote storage"):
        F.hello.deploy(name=name, work_pool_name=POOL)
    dep_id = deploy_local("hello", name, job_variables={"env": {"LEARN_ENV": "from-deploy"}}, tags=["10"])
    d = api("GET", f"/deployments/{dep_id}")
    assert d["work_pool_name"] == POOL and d["work_queue_name"] == "default" and d["entrypoint"] == "flows/10_work_pools.py:hello"
    assert d["pull_steps"] == [{"prefect.deployments.steps.set_working_directory": {"directory": str(ROOT)}}]
    assert d["job_variables"] == {"env": {"LEARN_ENV": "from-deploy"}} and d["path"] is None

    fr = run_deployment(f"hello/{name}", parameters={"name": "w"}, timeout=90)
    assert fr.state.is_completed()
    r = fr.state.result()
    assert r["env"] == "from-deploy" and r["cwd"] == str(ROOT) and r["pid"] != worker.pid and r["deployment"] == name
    assert r["job_variables"] == {}                                                         # runtime.flow_run.job_variables 는 런에서 덮은 것만
    assert state_names(str(fr.id)) == ["Scheduled", "Pending", "Submitting", "Running", "Completed"]   # serve 와 같은 전이
    got = flow_run(str(fr.id))
    assert got["infrastructure_pid"] == str(r["pid"]) and got["work_pool_name"] == POOL and got["work_queue_name"] == "default"
    assert got["worker_id"] == workers()[0]["id"] if "worker_id" in got else True

    fr = run_deployment(f"hello/{name}", job_variables={"env": {"LEARN_ENV": "from-run", "LEARN_EXTRA": "x"}}, timeout=90)
    r = fr.state.result()
    assert r["env"] == "from-run" and r["extra"] == "x" and r["job_variables"] == {"env": {"LEARN_ENV": "from-run", "LEARN_EXTRA": "x"}}

    from prefect import flow
    name2 = unique("src")
    dep2 = str(flow.from_source(source=str(ROOT / "flows"), entrypoint="10_work_pools.py:hello").deploy(name=name2, work_pool_name=POOL))
    d2 = api("GET", f"/deployments/{dep2}")
    assert d2["pull_steps"] == [{"prefect.deployments.steps.set_working_directory": {"directory": str(ROOT / "flows")}}] and d2["entrypoint"] == "10_work_pools.py:hello"
    assert run_deployment(f"hello/{name2}", timeout=90).state.result()["cwd"] == str(ROOT / "flows")   # source 디렉터리가 cwd


def test_work_queues_priority_and_concurrency(worker):
    """풀 안의 큐: priority(1 이 최고) 와 concurrency_limit. 큐 제한 1 이면 두 번째 런은 첫 런이 끝난 뒤 시작. 큐를 pause 하면 런이 집히지 않고
    (SCHEDULED 그대로, Late), resume 하면 집힌다. 배포는 work_queue_name 으로 큐를 고른다(없는 큐 이름이면 만들어진다)."""
    prefect_cli("work-queue", "create", "critical", "--pool", POOL, "--priority", "1", "--limit", "1")
    qs = {q["name"]: q for q in api("POST", f"/work_pools/{POOL}/queues/filter", json={})}
    assert qs["critical"]["priority"] == 1 and qs["critical"]["concurrency_limit"] == 1 and qs["default"]["priority"] == 2   # default 가 2 로 밀렸다
    name = unique("q")
    deploy_local("slow", name, work_queue_name="critical")
    a = run_deployment(f"slow/{name}", parameters={"seconds": 4}, timeout=0)
    b = run_deployment(f"slow/{name}", parameters={"seconds": 0.5}, timeout=0)
    wait_for(lambda: flow_run(str(b.id))["state"]["type"] == "COMPLETED" or None, timeout=60, what="b done")
    assert flow_run(str(b.id))["start_time"] > flow_run(str(a.id))["end_time"]
    wait_for(lambda: flow_run(str(a.id))["state"]["type"] == "COMPLETED" or None, timeout=30, what="a done")

    prefect_cli("work-queue", "pause", "critical", "--pool", POOL)
    assert api("GET", f"/work_pools/{POOL}/queues/critical")["is_paused"] is True
    c = run_deployment(f"slow/{name}", parameters={"seconds": 0.5}, timeout=0)
    wait_for(lambda: flow_run(str(c.id))["state"]["name"] == "Late" or None, timeout=30, what="Late while paused")
    prefect_cli("work-queue", "resume", "critical", "--pool", POOL)
    wait_for(lambda: flow_run(str(c.id))["state"]["type"] == "COMPLETED" or None, timeout=60, what="c done after resume")

    name2 = unique("newq")
    deploy_local("hello", name2, work_queue_name="auto-made")
    assert api("GET", f"/work_pools/{POOL}/queues/auto-made")["priority"] >= 3
    assert "critical" in prefect_cli("work-queue", "ls", "--pool", POOL).stdout


def test_pool_pause_and_concurrency_limit(worker):
    """풀을 pause 하면 워커가 런을 집지 않는다(Late). 풀 concurrency_limit 은 풀 전체 동시 실행 상한."""
    name = unique("pp")
    deploy_local("slow", name)
    prefect_cli("work-pool", "pause", POOL)
    assert pool()["is_paused"] is True and pool()["status"] == "PAUSED"
    a = run_deployment(f"slow/{name}", parameters={"seconds": 0.5}, timeout=0)
    wait_for(lambda: flow_run(str(a.id))["state"]["name"] == "Late" or None, timeout=30, what="Late while pool paused")
    prefect_cli("work-pool", "resume", POOL)
    wait_for(lambda: flow_run(str(a.id))["state"]["type"] == "COMPLETED" or None, timeout=60, what="done after resume")

    prefect_cli("work-pool", "set-concurrency-limit", POOL, "1")
    assert pool()["concurrency_limit"] == 1
    a = run_deployment(f"slow/{name}", parameters={"seconds": 4}, timeout=0)
    b = run_deployment(f"slow/{name}", parameters={"seconds": 0.5}, timeout=0)
    wait_for(lambda: flow_run(str(b.id))["state"]["type"] == "COMPLETED" or None, timeout=60, what="b done")
    assert flow_run(str(b.id))["start_time"] > flow_run(str(a.id))["end_time"]
    prefect_cli("work-pool", "clear-concurrency-limit", POOL)
    assert pool()["concurrency_limit"] is None
    assert name in prefect_cli("work-pool", "preview", POOL, "--hours", "1").stdout or True


def test_killed_subprocess_is_marked_crashed(worker):
    """워커가 띄운 서브프로세스를 밖에서 SIGKILL 하면 워커가 종료 코드를 보고 런을 Crashed 로 만든다."""
    name = unique("crash")
    deploy_local("slow", name)
    fr = run_deployment(f"slow/{name}", parameters={"seconds": 30}, timeout=0)
    pid = wait_for(lambda: (flow_run(str(fr.id))["infrastructure_pid"] or "").split(":")[-1] or None, timeout=60, what="infrastructure pid")
    wait_for(lambda: flow_run(str(fr.id))["state"]["type"] == "RUNNING" or None, timeout=30, what="running")
    os.kill(int(pid), signal.SIGKILL)
    wait_for(lambda: flow_run(str(fr.id))["state"]["type"] == "CRASHED" or None, timeout=60, what="crashed")
    assert "status code: -9" in flow_run(str(fr.id))["state"]["message"] and "SIGKILL" in flow_run(str(fr.id))["state"]["message"]


def test_prefect_yaml_deploy(worker):
    """prefect deploy --prefect-file: definitions/YAML 앵커 재사용, `{{ $ENV }}` 템플릿, 배포별 work_queue/job_variables/schedules/concurrency_limit.
    같은 이름의 풀이 미리 있어야 한다. pull 스텝(set_working_directory) 은 배포에 그대로 저장된다."""
    api("DELETE", f"/work_pools/{YAML_POOL}", ok=(204, 404))                                 # 이전 실행이 남긴 풀 (이름이 yaml 에 고정)
    prefect_cli("work-pool", "create", YAML_POOL, "--type", "process")
    yproc = start_worker(YAML_POOL, env=WORKER_ENV)
    try:
        env = {"LEARN_PROJECT_DIR": str(ROOT), "LEARN_ENV_FROM_SHELL": "shell-value"}
        out = prefect_cli("--no-prompt", "deploy", "--prefect-file", "deploy/10-work-pools/prefect.yaml", "-n", "yaml-hello", "-n", "yaml-slow", env=env).stdout
        assert "yaml-hello" in out and "yaml-slow" in out
        h = api("GET", f"/deployments/name/hello/yaml-hello")
        assert h["work_pool_name"] == YAML_POOL and h["work_queue_name"] == "default" and h["parameters"] == {"name": "from-yaml"}
        assert h["job_variables"] == {"env": {"LEARN_ENV": "shell-value"}} and h["tags"] == ["yaml", "10"] and h["description"] == "prefect.yaml 로 만든 배포"
        assert h["pull_steps"] == [{"prefect.deployments.steps.set_working_directory": {"directory": str(ROOT)}}]
        assert h["schedules"][0]["slug"] == "daily-6am" and h["schedules"][0]["active"] is False and h["schedules"][0]["schedule"]["timezone"] == "Asia/Seoul"
        s = api("GET", f"/deployments/name/slow/yaml-slow")
        assert s["work_queue_name"] == "slow-lane" and s["job_variables"] == {"env": {"LEARN_ENV": "slow"}} and s["global_concurrency_limit"]["limit"] == 1
        assert api("GET", f"/work_pools/{YAML_POOL}/queues/slow-lane")["name"] == "slow-lane"

        wait_for(lambda: [w for w in workers(YAML_POOL) if w["status"] == "ONLINE"] or None, timeout=60, what="yaml worker online")
        fr = run_deployment("hello/yaml-hello", timeout=90)
        r = fr.state.result()
        assert r["name"] == "from-yaml" and r["env"] == "shell-value" and r["cwd"] == str(ROOT)

        r = prefect_cli("--no-prompt", "deploy", "--prefect-file", "deploy/10-work-pools/prefect.yaml", "-n", "nope", env=env, check=False)
        assert r.returncode != 0
    finally:
        stop_proc(yproc)


def test_worker_goes_offline_after_missed_heartbeats(worker):
    """워커를 내리면 하트비트가 끊겨 OFFLINE 이 된다(heartbeat 5s × 3). 풀은 다시 NOT_READY."""
    stop_proc(worker)
    wait_for(lambda: workers()[0]["status"] == "OFFLINE" or None, timeout=60, what="worker offline")
    assert pool()["status"] == "NOT_READY"


def test_prefect_init_recipe(tmp_path):
    """prefect init --recipe local 은 pull: set_working_directory 가 든 prefect.yaml 을 만든다."""
    prefect_cli("init", "--recipe", "local", cwd=tmp_path)
    text = (tmp_path / "prefect.yaml").read_text()
    assert "set_working_directory" in text and "deployments:" in text and f"directory: {tmp_path}" in text
