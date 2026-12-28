"""05장: 캐싱. 캐시는 결과 영속화 위에서 동작한다 (persist_result 또는 cache_policy 를 주면 영속화가 켜진다)."""
import time
from collections import defaultdict
from datetime import timedelta

from prefect import flow, task
from prefect.cache_policies import INPUTS, NO_CACHE, RUN_ID, TASK_SOURCE, CacheKeyFnPolicy
from prefect.locking.memory import MemoryLockManager
from prefect.transactions import IsolationLevel

CALLS = defaultdict(int)


@task(persist_result=True)
def default_policy(x: int) -> int:
    CALLS["default"] += 1
    return x * 10


@task(cache_policy=INPUTS)
def by_inputs(x: int, debug: bool = False) -> int:
    CALLS["inputs"] += 1
    return x + 1


@task(cache_policy=INPUTS - "debug")
def by_inputs_minus_debug(x: int, debug: bool = False) -> int:
    CALLS["minus"] += 1
    return x + 2


@task(cache_policy=INPUTS, cache_expiration=timedelta(seconds=1))
def expiring(x: int) -> int:
    CALLS["expiring"] += 1
    return CALLS["expiring"]


def static_key(context, parameters) -> str:
    return f"learn-static-{parameters['tag']}"


@task(cache_key_fn=static_key)
def keyed(tag: str, value: int) -> int:
    CALLS[f"keyed-{tag}"] += 1
    return value


@task(cache_key_fn=static_key)
def keyed_other(tag: str, value: int) -> int:            # 다른 태스크지만 같은 키 → 캐시를 공유한다
    CALLS[f"keyed_other-{tag}"] += 1
    return value * 100


@task(cache_key_fn=static_key, refresh_cache=True)
def keyed_refresh(tag: str, value: int) -> int:
    CALLS[f"refresh-{tag}"] += 1
    return value


@task(cache_policy=NO_CACHE)
def uncached(x: int) -> int:
    CALLS["nocache"] += 1
    return x


@task(cache_policy=INPUTS, persist_result=False)
def unpersisted_inputs(x: int) -> int:
    CALLS["unpersisted"] += 1
    return x


def make_locked(level, manager=None):
    policy = INPUTS.configure(isolation_level=level, lock_manager=manager)

    @task(cache_policy=policy, name=f"slow-{level.name.lower()}")
    def slow(x: int) -> int:
        CALLS[f"slow-{level.name}"] += 1
        time.sleep(0.5)
        return x

    return slow


slow_read_committed = make_locked(IsolationLevel.READ_COMMITTED)
slow_serializable = make_locked(IsolationLevel.SERIALIZABLE, MemoryLockManager())


@flow
def learn_default_twice(x: int) -> tuple:
    a = default_policy(x, return_state=True)
    b = default_policy(x, return_state=True)
    c = default_policy(x + 1, return_state=True)
    return a.name, b.name, c.name


@flow
def learn_inputs(x: int, debug: bool = False) -> tuple:
    return by_inputs(x, debug, return_state=True).name, by_inputs_minus_debug(x, debug, return_state=True).name


@flow
def learn_isolation(level: str, x: int) -> tuple:
    t = slow_serializable if level == "serializable" else slow_read_committed    # INPUTS 정책은 입력만 보므로 x 는 호출마다 새 값
    f1, f2 = t.submit(x), t.submit(x)
    return f1.state.name if f1.wait() is None else None, f2.state.name if f2.wait() is None else None


@flow(flow_run_name="{name}")
def learn_run_id(name: str, x: int) -> str:
    return default_policy(x, return_state=True).name
