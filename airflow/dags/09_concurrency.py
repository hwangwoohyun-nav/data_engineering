"""09. 실행 구조: 누가 얼마나 동시에 도는가. pool / priority_weight / max_active_tasks / max_active_runs.
이 장의 DAG 는 dag.test() 가 아니라 실제 스케줄러(LocalExecutor)로 돌린다. 태스크는 시작/종료 시각을 파일에 남긴다."""
import json
import time
from pathlib import Path

import pendulum

from airflow.sdk import DAG, get_current_context, task

START = pendulum.datetime(2026, 1, 1, tz="UTC")
COMMON = dict(start_date=START, schedule=None, catchup=False, tags=["learn"])


def work(seconds: float = 2.0) -> None:
    """conf["dir"] 아래에 <task_id>.json 으로 시작·종료 시각을 남긴다."""
    ctx = get_current_context()
    d = Path(ctx["dag_run"].conf["dir"])
    t0 = time.time()
    time.sleep(seconds)
    (d / f"{ctx['task'].task_id}.json").write_text(json.dumps({"start": t0, "end": time.time()}))


with DAG(dag_id="pool_limited", **COMMON):
    for i in range(4):
        task(task_id=f"w{i}", pool="learn_pool")(work)()        # learn_pool 은 slots=2 로 만든다 (테스트/CLI)

with DAG(dag_id="no_pool", **COMMON):
    for i in range(4):
        task(task_id=f"w{i}")(work)()                            # default_pool(128) → 4개 동시

with DAG(dag_id="priority", **COMMON):
    for name, weight in (("low", 1), ("high", 10), ("mid", 5)):
        task(task_id=name, pool="learn_serial", priority_weight=weight)(work)()   # learn_serial 은 slots=1

with DAG(dag_id="dag_serial", max_active_tasks=1, **COMMON):
    for i in range(3):
        task(task_id=f"w{i}")(work)()                            # pool 은 넉넉해도 DAG 수준에서 1개씩

with DAG(dag_id="one_run_at_a_time", max_active_runs=1, **COMMON):
    task(task_id="only")(work)(seconds=4.0)
