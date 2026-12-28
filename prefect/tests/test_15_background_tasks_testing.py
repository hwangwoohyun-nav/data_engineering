"""notes/15-background-tasks-testing.md 의 증거. .delay()/task worker(serve) 와 테스트 도구(prefect_test_harness, .fn, caplog)."""
import json
from datetime import datetime, timezone
import logging
import os
import subprocess
import sys
import time

import pytest
import requests
from conftest import API_URL, HOME, ROOT, api, load_flows, prefect_cli, task_run, unique, wait_for
from prefect import flow, get_client, get_run_logger, task
from prefect.exceptions import MissingContextError
from prefect.logging import disable_run_logger
from prefect.task_worker import serve
from prefect.testing.utilities import assert_uses_result_serializer, assert_uses_result_storage, get_most_recent_flow_run
from prefect.utilities.asyncutils import run_coro_as_sync

F = load_flows("15_background_tasks")
WORKER_LOG = HOME / "logs" / "task-worker.log"


def states(task_run_id):
    return [s["name"] for s in api("GET", f"/task_run_states/?task_run_id={task_run_id}")]


@pytest.fixture(scope="module")
def task_worker():
    """flows/15_background_tasks.py 를 태스크 워커로 띄운다 (limit 2)."""
    env = {**os.environ, "LEARN_TASK_LIMIT": "2"}
    log = open(WORKER_LOG, "w")
    proc = subprocess.Popen([sys.executable, "flows/15_background_tasks.py"], cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        wait_for(lambda: "Subscribing to runs of task(s)" in WORKER_LOG.read_text() or None, timeout=60, what="task worker subscribed")
        yield proc
    finally:
        proc.terminate()
        proc.wait(timeout=30)
        log.close()


def test_status_server_port_crashes_in_3_9_9():
    """serve(..., status_server_port=) 는 uvicorn 이 logging.dictConfig 로 기존 핸들러를 닫으면서 Prefect 의 APILogWorker.flush 를
    이벤트 루프 안에서 불러 RuntimeError 로 죽는다 (3.9.9). 상태 서버 없이 쓴다."""
    out = subprocess.run([sys.executable, "flows/15_background_tasks.py"], cwd=ROOT, capture_output=True, text=True, timeout=120,
                         env={**os.environ, "LEARN_STATUS_PORT": "14215", "LEARN_TIMEOUT": "10"})
    assert out.returncode != 0 and "Cannot call `APILogWorker.flush` from the global event loop" in out.stderr


def test_delay_creates_deferred_task_run_without_worker():
    """.delay() 는 즉시 PrefectDistributedFuture 를 돌려준다. 서버엔 flow_run_id 없는 태스크 런이 Scheduled 상태(state_details.deferred=True) 로 생기고
    워커가 없으면 그대로 남는다. task_key 는 '<함수 이름>-<소스 해시 8자리>'. 워커가 serve 하지 않는 태스크(여기선 테스트 안 정의) 도 마찬가지."""
    @task(persist_result=True)
    def orphan(x: int) -> int:
        return x

    fut = orphan.delay(1)
    tr = task_run(str(fut.task_run_id))
    assert tr["flow_run_id"] is None and tr["state"]["name"] == "Scheduled" and tr["state"]["state_details"]["deferred"] is True
    assert tr["task_key"] == orphan.task_key and len(tr["task_key"]) == len("orphan-") + 8 and tr["task_key"].startswith("orphan-")
    assert tr["task_inputs"] == {"x": []} and tr["name"] == "orphan"
    time.sleep(3)
    assert task_run(str(fut.task_run_id))["state"]["name"] == "Scheduled"
    with pytest.raises(TimeoutError):
        fut.result(timeout=2)
    assert F.add.task_key.startswith("add-")


def test_worker_runs_delayed_task_and_future_returns_result(task_worker):
    """워커(serve) 는 /task_runs/subscriptions/scheduled 로 자기 task_key 의 런을 받아 실행한다. future.result() 는 결과 저장소(공유 로컬 경로) 에서 읽는다.
    상태: Scheduled → Pending → Running → Completed. log_prints 출력은 API 로그에 task_run_id 로 남고 flow_run_id 는 없다."""
    fut = F.add.delay(1, 2)
    assert fut.result(timeout=60) == 3
    tr = wait_for(lambda: (lambda t: t if t and t["state"]["type"] == "COMPLETED" else None)(api("GET", f"/task_runs/{fut.task_run_id}")),
                  timeout=20, what="completed in API")                                   # result() 가 API 상태 반영보다 먼저 온다
    assert tr["flow_run_id"] is None and tr["run_count"] == 1
    assert states(fut.task_run_id) == ["Scheduled", "Pending", "Running", "Completed"]
    logs = wait_for(lambda: api("POST", "/logs/filter", json={"logs": {"task_run_id": {"any_": [str(fut.task_run_id)]}}}) or None, timeout=20, what="task logs")
    assert any(l["message"] == "1 + 2 = 3" and l["flow_run_id"] is None for l in logs)
    log = WORKER_LOG.read_text()
    assert "Subscribing to runs of task(s): add | boom | flaky | slow | unpersisted" in log and "1 + 2 = 3" in log


def test_apply_async_wait_for_and_map_deferred(task_worker):
    """apply_async(args, kwargs, wait_for=[future]) 는 의존(task_inputs.wait_for) 을 걸어 앞 런이 끝난 뒤 돈다. map(..., deferred=True) 는 future 목록."""
    x = F.slow.apply_async((1.5,))
    y = F.add.apply_async(kwargs={"a": 3, "b": 4}, wait_for=[x])
    assert y.result(timeout=60) == 7
    ty = task_run(str(y.task_run_id))
    assert [i["id"] for i in ty["task_inputs"]["wait_for"]] == [str(x.task_run_id)]
    rx = wait_for(lambda: (lambda t: t if t.get("end_time") else None)(task_run(str(x.task_run_id))), timeout=60, what="x end_time")   # 상태 반영이 늦을 수 있다
    ry = wait_for(lambda: (lambda t: t if t.get("start_time") else None)(task_run(str(y.task_run_id))), timeout=60, what="y start_time")
    assert ry["start_time"] >= rx["end_time"]                                              # 의존 런이 끝난 뒤 시작
    futs = F.add.map([1, 2, 3], [10, 20, 30], deferred=True)
    assert [f.result(timeout=60) for f in futs] == [11, 22, 33]
    assert len({str(f.task_run_id) for f in futs}) == 3


def test_failure_retry_and_unpersisted_result(task_worker, tmp_dir):
    """실패하면 future.result() 가 예외를 다시 던진다(Failed). retries 는 워커 안에서 돈다(Running → Retrying → Completed, run_count 2).
    persist_result 를 안 켠 태스크도 .delay() 하면 결과가 저장된다(백그라운드 태스크는 결과 저장이 강제)."""
    f = F.boom.delay("bad")
    with pytest.raises(ValueError, match="bad"):
        f.result(timeout=60)
    wait_for(lambda: task_run(str(f.task_run_id))["state"]["type"] == "FAILED" or None, timeout=60, what="failed")   # result() 가 API 상태 반영보다 먼저 온다
    marker = tmp_dir / f"flaky-{unique('m')}"
    g = F.flaky.delay(str(marker))
    assert g.result(timeout=60) == 2
    wait_for(lambda: states(g.task_run_id)[-1] == "Completed" or None, timeout=60, what="states flushed")
    assert states(g.task_run_id) == ["Scheduled", "Pending", "Running", "Retrying", "Completed"]      # AwaitingRetry 없이 바로 Retrying
    assert task_run(str(g.task_run_id))["run_count"] == 2
    assert F.unpersisted.persist_result is None
    h = F.unpersisted.delay(5)
    assert h.result(timeout=60) == 5                                                       # .delay() 는 결과 저장을 강제한다


def test_worker_limit_bounds_concurrency(task_worker):
    """limit=2 인 워커에 3초짜리 3개를 보내면 2개씩 돈다: 세 번째는 앞 하나가 끝난 뒤 시작. 결과의 pid 는 모두 워커 프로세스."""
    futs = [F.slow.delay(3) for _ in range(3)]
    rs = sorted((f.result(timeout=90) for f in futs), key=lambda r: r["start"])
    assert rs[2]["start"] >= min(rs[0]["end"], rs[1]["end"]) - 0.2 and rs[1]["start"] - rs[0]["start"] < 2.5
    assert len({r["pid"] for r in rs}) == 1 and rs[0]["pid"] == task_worker.pid


def test_serve_in_process_with_timeout():
    """serve(*tasks, limit, timeout) 는 같은 프로세스에서도 되고 timeout 뒤 돌아온다 (TaskWorker 클래스는 async 컨텍스트 안에서만 만들 수 있다)."""
    @task(persist_result=True)
    def square(x: int) -> int:
        return x * x

    fut = square.delay(7)
    serve(square, limit=1, timeout=10)
    assert fut.result(timeout=10) == 49 and task_run(str(fut.task_run_id))["state"]["type"] == "COMPLETED"


# ---------------- 테스트 도구 ----------------

def test_fn_bypasses_engine_and_run_logger():
    """task.fn()/flow.fn() 은 엔진 없이 함수만 부른다(그 함수의 런은 없음). get_run_logger() 는 런 컨텍스트가 없어 MissingContextError → disable_run_logger().
    단 flow.fn() 안에서 부르는 태스크는 평소처럼 엔진을 거친다(플로우 없는 독립 태스크 런이 생긴다)."""
    @task
    def t(x: int) -> int:
        get_run_logger().info("x=%s", x)
        return x + 1

    @flow
    def f(x: int) -> int:
        return t(x) * 2

    since = datetime.now(timezone.utc).isoformat()
    with pytest.raises(MissingContextError):
        t.fn(1)
    with disable_run_logger():
        assert t.fn(1) == 2
    assert f.fn(1) == 4
    new = wait_for(lambda: [r for r in api("POST", "/task_runs/filter", json={"task_runs": {"name": {"any_": ["t"]}, "start_time": {"after_": since}}, "limit": 50})
                            if r["state"]["type"] == "COMPLETED"] or None,
                   timeout=60, what="standalone task run")                              # 독립 태스크 런은 백그라운드에서 만들어지고 갱신된다
    assert len(new) == 1                                                                   # 서버 기록의 flow_run_id 는 앞서 돈 플로우의 것이 붙을 수 있다(1장 함정)


def test_caplog_captures_run_logs(caplog):
    """prefect.flow_runs / prefect.task_runs 로거는 root 로 전파되므로 pytest caplog 로 잡힌다."""
    @task
    def t():
        get_run_logger().info("Logging from task")

    @flow
    def f():
        get_run_logger().info("Logging from flow")
        t()

    with caplog.at_level(logging.INFO):
        f()
    msgs = {(r.name, r.getMessage()) for r in caplog.records}
    assert ("prefect.flow_runs", "Logging from flow") in msgs and ("prefect.task_runs", "Logging from task") in msgs


def test_prefect_test_harness_runs_against_temporary_server():
    """prefect_test_harness(): 임시 디렉터리의 SQLite + 서브프로세스 API 서버(빈 포트) 를 띄우고 PREFECT_API_URL 을 덮는다.
    안에서 돈 플로우 런은 임시 서버에만 있고 우리 서버(14200) 엔 없다. 나가면 원래 설정으로 돌아온다."""
    code = f'''
import asyncio, json
from prefect import flow, get_client
from prefect.settings import PREFECT_API_URL
from prefect.testing.utilities import prefect_test_harness, get_most_recent_flow_run

@flow
def f():
    return 42

with prefect_test_harness(server_startup_timeout=60):
    url = PREFECT_API_URL.value()
    assert f() == 42
    run = asyncio.run(get_most_recent_flow_run(flow_name="f"))
    print(json.dumps({{"url": url, "run_id": str(run.id), "state": run.state.name, "after": PREFECT_API_URL.value()}}))
print(json.dumps({{"restored": PREFECT_API_URL.value()}}))
'''
    out = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True, timeout=180, env={**os.environ})
    lines = [l for l in out.stdout.splitlines() if l.startswith("{")]
    assert len(lines) == 2, out.stderr[-2000:]
    inside, after = json.loads(lines[0]), json.loads(lines[1])
    port = int(inside["url"].rsplit(":", 1)[1].split("/")[0])
    assert inside["url"].startswith("http://127.0.0.1:") and port != 14200 and inside["state"] == "Completed"   # 포트는 임의의 빈 포트 (문서의 8000~9000 아님)
    assert after["restored"] == API_URL
    assert api("GET", f"/flow_runs/{inside['run_id']}", ok=(404,))                          # 우리 서버엔 없다


def test_testing_utilities():
    """get_most_recent_flow_run(async) / assert_uses_result_storage / assert_uses_result_serializer."""
    from prefect.filesystems import LocalFileSystem

    name = unique("util")
    storage = LocalFileSystem(basepath=str(HOME / "storage" / name))
    storage.save(name)

    @flow(name=name, persist_result=True, result_storage=storage, result_serializer="json")
    def f():
        return {"a": 1}

    state = f(return_state=True)
    run = run_coro_as_sync(get_most_recent_flow_run(flow_name=name))                     # async 함수다
    assert str(run.id) == str(state.state_details.flow_run_id)
    async def check():                                                                    # 둘 다 async. storage 쪽은 client 를 주입받고 serializer 쪽은 직접 줘야 한다
        async with get_client() as c:
            await assert_uses_result_storage(state, storage)
            await assert_uses_result_serializer(state, "json", c)
    run_coro_as_sync(check())
    api("DELETE", f"/block_documents/{storage._block_document_id}")
