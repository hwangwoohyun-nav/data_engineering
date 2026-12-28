"""11장: 실행 모델. executor(프로세스 모델), 동시성(executor 한도/태그/pool), run queue 와 daemon, 재시도."""
import os
import time

import dagster as dg

GROUP = "ch11"


def _mark(name: str) -> dict:
    return {"pid": os.getpid(), "start": time.time()}


@dg.asset(group_name=GROUP)
def ch11_a():
    time.sleep(0.3)
    return _mark("a")


@dg.asset(group_name=GROUP)
def ch11_b():
    time.sleep(0.3)
    return _mark("b")


@dg.asset(group_name=GROUP)
def ch11_c():
    time.sleep(0.3)
    return _mark("c")


@dg.asset(group_name=GROUP, deps=[ch11_a, ch11_b, ch11_c])
def ch11_join(ch11_a, ch11_b, ch11_c):
    return {"pids": sorted({ch11_a["pid"], ch11_b["pid"], ch11_c["pid"]}), "starts": sorted([ch11_a["start"], ch11_b["start"], ch11_c["start"]])}


PARALLEL = [ch11_a, ch11_b, ch11_c, ch11_join]

ch11_inprocess_job = dg.define_asset_job("ch11_inprocess_job", selection=PARALLEL, executor_def=dg.in_process_executor)
ch11_multiprocess_job = dg.define_asset_job("ch11_multiprocess_job", selection=PARALLEL, executor_def=dg.multiprocess_executor.configured({"max_concurrent": 3}))
ch11_serial_job = dg.define_asset_job("ch11_serial_job", selection=PARALLEL, executor_def=dg.multiprocess_executor.configured({"max_concurrent": 1}))


@dg.asset(group_name=GROUP, op_tags={"database": "warehouse"})
def ch11_wh_sync():
    time.sleep(0.3)
    return _mark("sync")


@dg.asset(group_name=GROUP, op_tags={"database": "warehouse"})
def ch11_wh_aggregate():
    time.sleep(0.3)
    return _mark("agg")


@dg.asset(group_name=GROUP, deps=[ch11_wh_sync, ch11_wh_aggregate])
def ch11_wh_report(ch11_wh_sync, ch11_wh_aggregate):
    return sorted([ch11_wh_sync["start"], ch11_wh_aggregate["start"]])


ch11_tag_limited_job = dg.define_asset_job(
    "ch11_tag_limited_job", selection=[ch11_wh_sync, ch11_wh_aggregate, ch11_wh_report],
    executor_def=dg.multiprocess_executor.configured({"max_concurrent": 4, "tag_concurrency_limits": [{"key": "database", "value": "warehouse", "limit": 1}]}),
)


@dg.asset(group_name=GROUP, pool="ch11_db")
def ch11_pooled_1():
    time.sleep(0.3)
    return _mark("p1")


@dg.asset(group_name=GROUP, pool="ch11_db")
def ch11_pooled_2():
    time.sleep(0.3)
    return _mark("p2")


ch11_pool_job = dg.define_asset_job("ch11_pool_job", selection=[ch11_pooled_1, ch11_pooled_2], executor_def=dg.multiprocess_executor)


class FlakyConfig(dg.Config):
    fail_times: int = 2


@dg.asset(group_name=GROUP, retry_policy=dg.RetryPolicy(max_retries=3, delay=0.1, backoff=dg.Backoff.EXPONENTIAL, jitter=dg.Jitter.PLUS_MINUS))
def ch11_flaky(context: dg.AssetExecutionContext, config: FlakyConfig) -> int:
    """step 재시도: 실패하면 같은 run 안에서 다시 시도한다 (context.retry_number)."""
    if context.retry_number < config.fail_times:
        raise RuntimeError(f"attempt {context.retry_number} failed")
    return context.retry_number


@dg.asset(group_name=GROUP)
def ch11_explicit_retry(context: dg.AssetExecutionContext) -> int:
    """RetryRequested 로 직접 재시도를 요청할 수도 있다 (정책 없이)."""
    if context.retry_number < 1:
        raise dg.RetryRequested(max_retries=2, seconds_to_wait=0.1)
    return context.retry_number


ch11_retry_job = dg.define_asset_job("ch11_retry_job", selection=[ch11_flaky, ch11_explicit_retry],
                                     tags={"dagster/max_retries": "2", "dagster/retry_strategy": "FROM_FAILURE", "dagster/priority": "3"})


@dg.op
def ch11_unreliable_op(context: dg.OpExecutionContext) -> int:
    if context.retry_number == 0:
        raise ValueError("first try always fails")
    return 1


@dg.job(op_retry_policy=dg.RetryPolicy(max_retries=1), tags={"team": "data", "dagster/priority": "-1"})
def ch11_queue_job():
    """run queue 실험용: team 태그 + 낮은 우선순위."""
    ch11_unreliable_op()


@dg.op
def ch11_fail_once(context: dg.OpExecutionContext) -> int:
    """run 재시도 실험용: 마커 파일이 없으면 만들고 실패, 있으면 성공 (두 번째 run 에서 성공)."""
    marker = os.environ.get("CH11_MARKER")
    if marker and not os.path.exists(marker):
        open(marker, "w").close()
        raise RuntimeError("first run fails")
    return 1


@dg.job(tags={"dagster/max_retries": "1", "dagster/retry_strategy": "FROM_FAILURE"})
def ch11_fail_once_job():
    ch11_fail_once()
