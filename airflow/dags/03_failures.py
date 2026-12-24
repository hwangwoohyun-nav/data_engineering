"""03. 실패는 정상이다: retries / retry_delay / 콜백 / trigger_rule / Skip / Fail-fast / timeout / branch.
태스크가 밖에 흔적을 남기도록 dag_run.conf["state_dir"] 아래 파일을 쓴다 (테스트가 tmp_path 를 넘긴다)."""
import time
from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException   # 3.x: airflow.exceptions 쪽은 deprecated
from airflow.sdk import DAG, get_current_context, task

START = pendulum.datetime(2026, 1, 1, tz="UTC")
COMMON = dict(start_date=START, schedule=None, catchup=False, tags=["learn"])


def state_dir() -> Path:
    return Path(get_current_context()["dag_run"].conf["state_dir"])


def append(name: str, line: str) -> None:
    with (state_dir() / name).open("a") as f:
        f.write(line + "\n")


def log_callback(event: str):
    """콜백은 (context) 하나를 받는다. 어떤 태스크의 몇 번째 시도였는지 파일에 남긴다."""
    def _cb(context):
        ti = context["ti"]
        exc = context.get("exception")
        with (Path(context["dag_run"].conf["state_dir"]) / "callbacks.log").open("a") as f:
            f.write(f"{event} {ti.task_id} try={ti.try_number} exc={type(exc).__name__ if exc else '-'}\n")
    return _cb


# 1) 두 번 실패하고 세 번째에 성공하는 태스크. retries=2 면 결국 성공한다.
with DAG(dag_id="retry_then_succeed", **COMMON) as retry_dag:

    @task(retries=2, retry_delay=timedelta(seconds=1),
          on_retry_callback=log_callback("retry"), on_success_callback=log_callback("success"))
    def flaky() -> int:
        counter = state_dir() / "flaky.count"
        n = int(counter.read_text()) + 1 if counter.exists() else 1
        counter.write_text(str(n))
        if n < 3:
            raise RuntimeError(f"attempt {n} failed on purpose")
        return n

    flaky()


# 2) 하나가 실패했을 때 downstream 이 trigger_rule 에 따라 어떻게 갈리는지
with DAG(dag_id="trigger_rules", **COMMON) as rules_dag:

    @task
    def ok():
        append("order.log", "ok")

    @task(retries=0, on_failure_callback=log_callback("failure"))
    def boom():
        raise RuntimeError("boom")

    @task
    def after_default():          # 기본 all_success: upstream 하나라도 실패하면 upstream_failed
        append("order.log", "after_default")

    @task(trigger_rule="all_done")
    def cleanup():                # 성공/실패와 무관하게 끝나기만 하면 실행 (리소스 정리용)
        append("order.log", "cleanup")

    @task(trigger_rule="one_failed")
    def alert():                  # 하나라도 실패하면 실행 (알림용)
        append("order.log", "alert")

    @task
    def after_ok_only():
        append("order.log", "after_ok_only")

    o, b = ok(), boom()
    [o, b] >> after_default()
    [o, b] >> cleanup()
    [o, b] >> alert()
    o >> after_ok_only()


# 3) Skip 전파와 branch
with DAG(dag_id="skip_and_branch", **COMMON) as skip_dag:

    @task
    def maybe_skip():
        raise AirflowSkipException("nothing to do today")

    @task
    def after_skip():                               # all_success: upstream 이 skipped 면 나도 skipped
        append("order.log", "after_skip")

    @task(trigger_rule="none_failed")
    def after_skip_none_failed():                   # 실패만 없으면 실행 (skipped 는 괜찮음)
        append("order.log", "after_skip_none_failed")

    s = maybe_skip()
    s >> after_skip()
    s >> after_skip_none_failed()

    @task.branch
    def choose() -> str:
        return "path_a"                             # 실행할 task_id 를 돌려준다. 나머지는 skipped

    @task
    def path_a():
        append("order.log", "path_a")

    @task
    def path_b():
        append("order.log", "path_b")

    @task(trigger_rule="none_failed_min_one_success")
    def join():                                     # 분기 합류의 정석 trigger_rule
        append("order.log", "join")

    @task
    def join_default():                             # 기본 규칙이면 skipped 가 전파되어 실행되지 않는다
        append("order.log", "join_default")

    c = choose()
    a, b2 = path_a(), path_b()
    c >> [a, b2]
    [a, b2] >> join()
    [a, b2] >> join_default()


# 4) 재시도를 건너뛰는 실패와 시간 초과
with DAG(dag_id="fail_fast", **COMMON) as fail_fast_dag:

    @task(retries=2, retry_delay=timedelta(seconds=1))
    def fatal():
        raise AirflowFailException("config is wrong, retrying won't help")   # retries 가 있어도 즉시 failed

    @task(retries=0, execution_timeout=timedelta(seconds=1))
    def slow():
        time.sleep(5)

    fatal()
    slow()
