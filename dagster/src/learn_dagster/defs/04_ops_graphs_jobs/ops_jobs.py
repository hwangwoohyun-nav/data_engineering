"""04장. 태스크 중심 모델: op(함수) → graph(연결) → job(실행 단위). asset job 은 asset 선택을 job 으로 감싼 것.
분기(선택적 출력), fan-in, 중첩 graph, 동적 출력(map/collect), 재시도 정책, hook, op config.
"""
import dagster as dg

ATTEMPTS: list[str] = []      # in-process 실행이라 모듈 전역으로 호출 횟수를 센다
HOOK_LOG: list[tuple] = []


class ParseConfig(dg.Config):
    text: str = "1,2,3"


@dg.op
def ch04_parse(config: ParseConfig) -> list[int]:
    return [int(x) for x in config.text.split(",")]


@dg.op(out={"small": dg.Out(is_required=False), "big": dg.Out(is_required=False)})
def ch04_route(nums: list[int]):
    """선택적 출력 중 하나만 yield → 다른 가지의 op 는 입력이 없어 skip 된다."""
    if sum(nums) < 10:
        yield dg.Output(nums, "small")
    else:
        yield dg.Output(nums, "big")


@dg.op
def ch04_handle_small(nums: list[int]) -> str:
    return f"small:{sum(nums)}"


@dg.op
def ch04_handle_big(nums: list[int]) -> str:
    return f"big:{sum(nums)}"


@dg.op
def ch04_square(n: int) -> int:
    return n * n


@dg.op
def ch04_total(values: list[int]) -> int:
    return sum(values)


class PickConfig(dg.Config):
    index: int = 0


@dg.op
def ch04_pick(config: PickConfig, nums: list[int]) -> int:
    """graph 안에서 op 에 파이썬 상수를 직접 넘길 수 없어(입력은 상류 출력/graph 입력만) 상수는 config 로 준다."""
    return nums[config.index]


@dg.graph
def ch04_squares_graph(nums: list[int]) -> int:
    """fan-in: 같은 op 를 alias 로 여러 번 쓰고 리스트로 모은다 (정적 개수). step key 는 <graph>.<alias>."""
    return ch04_total([ch04_square.alias(f"sq_{i}")(ch04_pick.alias(f"pick_{i}")(nums)) for i in range(3)])


@dg.op(out=dg.DynamicOut())
def ch04_fan_out(nums: list[int]):
    """동적 출력: 개수가 실행 때 정해진다. mapping_key 가 step 이름 접미사가 된다."""
    for i, n in enumerate(nums):
        yield dg.DynamicOutput(n, mapping_key=str(i))


class FlakyConfig(dg.Config):
    succeed_on_attempt: int = 3


@dg.op(retry_policy=dg.RetryPolicy(max_retries=2, delay=0))
def ch04_flaky(context: dg.OpExecutionContext, config: FlakyConfig) -> int:
    """N 번째 시도에 성공. max_retries=2 → 최대 3회 시도. context.retry_number 는 0 부터."""
    ATTEMPTS.append(f"flaky:{context.retry_number}")
    if context.retry_number + 1 < config.succeed_on_attempt:
        raise RuntimeError(f"transient on attempt {context.retry_number + 1}")
    return context.retry_number


@dg.op(retry_policy=dg.RetryPolicy(max_retries=3, delay=0))
def ch04_fatal():
    ATTEMPTS.append("fatal")
    raise dg.Failure(description="bad input, retrying will not help", allow_retries=False)


@dg.op
def ch04_manual_retry(context: dg.OpExecutionContext) -> int:
    ATTEMPTS.append("manual")
    if context.retry_number < 1:
        raise dg.RetryRequested(max_retries=1, seconds_to_wait=0)
    return context.retry_number


@dg.success_hook
def ch04_on_success(context: dg.HookContext):
    HOOK_LOG.append(("success", context.op.name))


@dg.failure_hook
def ch04_on_failure(context: dg.HookContext):
    HOOK_LOG.append(("failure", context.op.name, type(context.op_exception).__name__))


@dg.job(hooks={ch04_on_success, ch04_on_failure}, tags={"team": "learn"})
def ch04_branching_job():
    small, big = ch04_route(ch04_parse())
    ch04_handle_small(small)
    ch04_handle_big(big)


@dg.job
def ch04_graph_job():
    ch04_squares_graph(ch04_parse())


@dg.job
def ch04_dynamic_job():
    ch04_total(ch04_fan_out(ch04_parse()).map(ch04_square).collect())


@dg.job(op_retry_policy=dg.RetryPolicy(max_retries=1, delay=0))
def ch04_retry_job():
    """job 수준 정책은 정책이 없는 op 에만 적용된다 (ch04_manual_retry 는 RetryRequested 로 직접 요청)."""
    ch04_flaky()
    ch04_manual_retry()


@dg.job(hooks={ch04_on_failure})
def ch04_fatal_job():
    ch04_fatal()


# ---- asset job: asset 선택을 job 으로 ----
@dg.asset(group_name="ch04")
def ch04_a() -> int:
    return 1


@dg.asset(group_name="ch04")
def ch04_b(ch04_a: int) -> int:
    return ch04_a + 1


@dg.asset(group_name="ch04")
def ch04_c(ch04_b: int) -> int:
    return ch04_b + 1


ch04_all_job = dg.define_asset_job("ch04_all_job", selection=dg.AssetSelection.groups("ch04"), tags={"kind": "asset-job"})
ch04_tail_job = dg.define_asset_job("ch04_tail_job", selection='key:"ch04_b"+')
