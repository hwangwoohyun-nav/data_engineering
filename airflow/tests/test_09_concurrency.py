"""notes/09-concurrency.md 의 증거. 이 모듈만 실제 스케줄러(api-server + dag-processor + scheduler, LocalExecutor)를 띄운다.
각 태스크는 시작/종료 시각을 파일로 남기고, 테스트는 그 겹침으로 '동시에 몇 개가 돌았나' 를 계산한다."""
import json
import os
import socket
import subprocess
import time
from pathlib import Path

import pytest
from airflow import settings
from airflow.models import DagBag, DagRun

from conftest import DAGS

DAG_IDS = ["pool_limited", "no_pool", "priority", "dag_serial", "one_run_at_a_time"]
POOLS = {"learn_pool": 2, "learn_serial": 1}


def cli(env, *args):
    r = subprocess.run(["airflow", *args], capture_output=True, text=True, env=env)
    assert r.returncode == 0, r.stderr[-800:]
    return r.stdout


def wait_for(pred, timeout, what, interval=1.0):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = pred()
        if v:
            return v
        time.sleep(interval)
    raise AssertionError(f"timeout {timeout}s: {what}")


def run_states(dag_id):
    with settings.Session() as s:
        return [(r.run_id, r.state, r.start_date, r.end_date)
                for r in s.query(DagRun).filter_by(dag_id=dag_id).order_by(DagRun.run_id).all()]


def max_concurrency(rows):
    """{task: {start, end}} 에서 동시에 실행 중이던 최대 개수."""
    events = sorted([(r["start"], 1) for r in rows.values()] + [(r["end"], -1) for r in rows.values()])
    cur = peak = 0
    for _, d in events:
        cur += d
        peak = max(peak, cur)
    return peak


@pytest.fixture(scope="module")
def stack(tmp_path_factory):
    """스케줄러 스택을 띄운다. 8080 은 이 머신에서 다른 서비스가 쓰므로 빈 포트를 잡아 실행 API URL 을 지정한다."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = {**os.environ,
           "AIRFLOW__CORE__EXECUTION_API_SERVER_URL": f"http://localhost:{port}/execution/",
           "AIRFLOW__API__PORT": str(port), "AIRFLOW__API__BASE_URL": f"http://localhost:{port}",
           "AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL": "5"}
    logs = tmp_path_factory.mktemp("logs")
    for name, slots in POOLS.items():
        cli(env, "pools", "set", name, str(slots), "learn")
    procs = {name: subprocess.Popen(["airflow", *cmd], env=env, stdout=open(logs / f"{name}.log", "w"), stderr=subprocess.STDOUT)
             for name, cmd in {"api": ["api-server", "--port", str(port)], "dagproc": ["dag-processor"], "sched": ["scheduler"]}.items()}
    try:
        wait_for(lambda: subprocess.run(["curl", "-sf", f"http://localhost:{port}/api/v2/version"], capture_output=True).returncode == 0,
                 60, "api-server 기동")
        wait_for(lambda: all(d in cli(env, "dags", "list", "-o", "plain") for d in DAG_IDS), 60, "DAG 등록")
        for d in DAG_IDS:
            cli(env, "dags", "unpause", d)
        yield env
    finally:
        for p in procs.values():
            p.terminate()
        for p in procs.values():
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                p.kill()
        for d in DAG_IDS:
            subprocess.run(["airflow", "dags", "pause", d], capture_output=True, env=env)
        for name in POOLS:
            subprocess.run(["airflow", "pools", "delete", name], capture_output=True, env=env)


@pytest.fixture(scope="module")
def runs(stack, tmp_path_factory):
    """DAG 5개를 한꺼번에 트리거하고(one_run_at_a_time 은 2번) 모두 끝날 때까지 기다린다. 기다리는 동안 상태 스냅샷을 모은다."""
    env = stack
    before = {d: len(run_states(d)) for d in DAG_IDS}
    dirs = {}
    for d in DAG_IDS + ["one_run_at_a_time"]:
        key = d if d not in dirs else d + "_2"
        dirs[key] = tmp_path_factory.mktemp(key)
        cli(env, "dags", "trigger", d, "--conf", json.dumps({"dir": str(dirs[key])}))
    snapshots = []

    def all_done():
        states = {d: [r[1] for r in run_states(d)[before[d]:]] for d in DAG_IDS}
        snapshots.append(states["one_run_at_a_time"])
        return all(st in ("success", "failed") for sts in states.values() for st in sts) and len(states["one_run_at_a_time"]) == 2

    wait_for(all_done, 150, "모든 DagRun 종료", interval=0.5)
    timings = {key: {p.stem: json.loads(p.read_text()) for p in path.glob("*.json")} for key, path in dirs.items()}
    return {"timings": timings, "snapshots": snapshots, "before": before}


def test_every_run_succeeded_under_the_real_scheduler(runs):
    assert {d: [r[1] for r in run_states(d)[runs["before"][d]:]] for d in DAG_IDS} == {
        "pool_limited": ["success"], "no_pool": ["success"], "priority": ["success"], "dag_serial": ["success"],
        "one_run_at_a_time": ["success", "success"]}


def test_pool_slots_cap_concurrency_across_the_pool(runs):
    assert max_concurrency(runs["timings"]["pool_limited"]) == 2           # learn_pool slots=2 → 4개 중 2개씩
    assert max_concurrency(runs["timings"]["no_pool"]) == 4                # default_pool(128) → 4개 동시


def test_priority_weight_decides_who_gets_the_single_slot_first(runs):
    t = runs["timings"]["priority"]
    assert max_concurrency(t) == 1                                         # learn_serial slots=1
    assert sorted(t, key=lambda k: t[k]["start"]) == ["high", "mid", "low"]   # 10 > 5 > 1, 선언 순서(low, high, mid)와 다르다


def test_max_active_tasks_limits_one_dag_even_with_free_pool_slots(runs):
    assert max_concurrency(runs["timings"]["dag_serial"]) == 1            # max_active_tasks=1


def test_max_active_runs_queues_the_second_run_until_the_first_ends(runs):
    assert ["running", "queued"] in runs["snapshots"]                      # 두 번째 run 은 큐에서 기다렸다
    first, second = run_states("one_run_at_a_time")[runs["before"]["one_run_at_a_time"]:]
    assert second[2] >= first[3]                                           # 두 번째 start ≥ 첫 번째 end


def test_pool_and_priority_are_task_attributes_seen_at_parse_time():
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}, bag.import_errors
    pr = bag.get_dag("priority")
    assert {t: (pr.get_task(t).pool, pr.get_task(t).priority_weight) for t in pr.task_ids} == {
        "low": ("learn_serial", 1), "high": ("learn_serial", 10), "mid": ("learn_serial", 5)}
    assert bag.get_dag("no_pool").get_task("w0").pool == "default_pool"    # 지정 안 하면 default_pool
    assert bag.get_dag("dag_serial").max_active_tasks == 1 and bag.get_dag("one_run_at_a_time").max_active_runs == 1
