"""16장: prefect-dbt(PrefectDbtRunner) 와 Airflow 비교용 플로우."""
import os
from pathlib import Path

from prefect import flow, task
from prefect_dbt import DbtHookContext, PrefectDbtRunner, PrefectDbtSettings

PROJECT = Path(__file__).resolve().parent.parent / "dbt_project"


def make_runner(target_path: str, raise_on_failure: bool = True, **kw) -> PrefectDbtRunner:
    settings = PrefectDbtSettings(project_dir=PROJECT, profiles_dir=PROJECT, target_path=target_path)
    return PrefectDbtRunner(settings=settings, raise_on_failure=raise_on_failure, **kw)


@flow(persist_result=True)
def dbt_build(db_path: str, target_path: str, args: list[str] | None = None, break_fct: bool = False, raise_on_failure: bool = True,
              with_hooks: bool = False) -> dict:
    """플로우 안에서 dbt 를 돌린다: 노드마다 Prefect 태스크 런이 생기고 모델/seed 는 자산(materialize) 이 된다."""
    os.environ["LEARN_DUCKDB_PATH"] = db_path
    runner = make_runner(target_path, raise_on_failure=raise_on_failure)
    seen = {"run_start": [], "post_model": [], "run_end": [], "errors": 0}
    if with_hooks:
        @runner.on_run_start
        def _start(ctx: DbtHookContext):
            seen["run_start"].append({"event": ctx.event, "command": ctx.command, "node_ids": sorted(ctx.node_ids)})

        @runner.post_model(select="tag:critical")
        def _post(ctx: DbtHookContext):
            seen["post_model"].append({"node_id": ctx.node_id, "status": ctx.status, "error": ctx.error})
            raise RuntimeError("hook errors are swallowed")

        @runner.on_run_end
        def _end(ctx: DbtHookContext):
            seen["run_end"].append({"status": ctx.status, "results": sorted((ctx.run_results or {}).keys()), "error": str(ctx.error) if ctx.error else None})

    a = list(args or ["build"])
    if break_fct:
        a += ["--vars", "{break_fct: true}"]
    res = runner.invoke(a)
    return {"success": res.success, "exception": str(res.exception) if res.exception else None,
            "statuses": {r.node.unique_id: str(r.status) for r in getattr(res.result, "results", [])} if res.result is not None and hasattr(res.result, "results") else {},
            "hooks": seen}


# ---- Airflow 와 비교: 분기, 데이터 전달, 플로우 재시도 ----

@task
def extract() -> list[int]:
    return [1, 2, 3]


@task
def big_path(xs: list[int]) -> int:
    return sum(xs) * 100


@task
def small_path(xs: list[int]) -> int:
    return sum(xs)


@flow(persist_result=True)
def branching(threshold: int) -> int:
    """Airflow 의 BranchPythonOperator + skip 대신 그냥 if/else: 안 탄 가지는 태스크 런 자체가 없다. 반환값이 XCom 대신 데이터 전달."""
    xs = extract()
    return big_path(xs) if sum(xs) > threshold else small_path(xs)


@task
def square(x: int) -> int:
    return x * x


@flow(persist_result=True)
def fan_out(n: int) -> list[int]:
    """Airflow 의 expand() 에 해당하는 .map(): 결과를 파이썬 값으로 바로 쓴다."""
    return square.map(list(range(n))).result()


ATTEMPTS = {}


@flow(persist_result=True, retries=1, retry_delay_seconds=0)
def flaky_flow(key: str) -> int:
    """플로우 수준 재시도 (Airflow 는 태스크 재시도만 있고 DAG 재실행은 수동/clear)."""
    ATTEMPTS[key] = ATTEMPTS.get(key, 0) + 1
    if ATTEMPTS[key] == 1:
        raise RuntimeError("first attempt fails")
    return ATTEMPTS[key]
