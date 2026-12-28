"""06장: 동시 실행 — task runner, futures, 의존성, asyncio, 태그/전역 동시성 제한."""
import asyncio
import os
import threading
import time
from collections import defaultdict

from prefect import flow, task, unmapped
from prefect.concurrency.sync import concurrency, rate_limit
from prefect.futures import as_completed, wait
from prefect.task_runners import ProcessPoolTaskRunner, ThreadPoolTaskRunner

CALLS = defaultdict(int)
ACTIVE = {"now": 0, "max": 0}
LOCK = threading.Lock()


def track(key, seconds):
    with LOCK:
        ACTIVE["now"] += 1
        ACTIVE["max"] = max(ACTIVE["max"], ACTIVE["now"])
        CALLS[key] += 1
    time.sleep(seconds)
    with LOCK:
        ACTIVE["now"] -= 1


@task
def sleepy(seconds: float = 0.5, key: str = "sleepy") -> float:
    track(key, seconds)
    return seconds


@task
def pid_task(i: int) -> int:
    CALLS["pid"] += 1
    return os.getpid()


@task
def boom():
    raise ValueError("upstream boom")


@task
def consume(x):
    return f"got {x}"


@task
def add(x, y):
    return x + y


@task
def sum_plus(x, static):
    return x + sum(static)


@flow
def learn_direct_calls(n: int = 3) -> float:
    t0 = time.time()
    for _ in range(n):
        sleepy(0.5)
    return time.time() - t0


@flow
def learn_threadpool(n: int = 3) -> float:
    t0 = time.time()
    wait([sleepy.submit(0.5) for _ in range(n)])
    return time.time() - t0


@flow(task_runner=ThreadPoolTaskRunner(max_workers=1))
def learn_threadpool_one(n: int = 3) -> float:
    t0 = time.time()
    wait([sleepy.submit(0.5) for _ in range(n)])
    return time.time() - t0


@flow(task_runner=ProcessPoolTaskRunner(max_workers=2))
def learn_processpool() -> dict:
    futs = pid_task.map(list(range(4)))
    return {"pids": futs.result(), "parent": os.getpid(), "calls_in_parent": CALLS["pid"]}


@flow
def learn_unresolved_future() -> float:
    t0 = time.time()
    sleepy.submit(1.0, "unresolved")
    return time.time() - t0            # 기다리지 않고 바로 반환


@flow
def learn_wait_and_as_completed() -> dict:
    futs = [sleepy.submit(s, f"wac-{s}") for s in (0.6, 0.2, 0.4)]
    done, not_done = wait(futs, timeout=0.05)
    first = next(as_completed(futs)).result()
    done_all, _ = wait(futs)
    return {"first": first, "done_early": len(done), "not_done_early": len(not_done), "done_all": len(done_all),
            "states": sorted(f.state.name for f in futs)}


@flow
def learn_upstream_failure() -> dict:
    bad = boom.submit()
    down = consume.submit(bad)
    explicit = consume.submit("x", wait_for=[bad])
    good = consume.submit("y")
    return {"bad": bad.state.name if bad.wait() is None else None,
            "down": down.state.name if down.wait() is None else None, "down_msg": down.state.message,
            "explicit": explicit.state.name if explicit.wait() is None else None,
            "good": good.result()}


@flow
def learn_map() -> dict:
    return {"zip": add.map([1, 2, 3], [10, 20, 30]).result(),
            "scalar": add.map([1, 2, 3], 100).result(),
            "unmapped": sum_plus.map([1, 2], unmapped([10, 20])).result(),
            "kwargs": add.map(x=[1, 2], y=[3, 4]).result()}


@task
async def async_sleepy(seconds: float) -> float:
    await asyncio.sleep(seconds)
    return seconds


@flow
async def learn_asyncio(n: int = 3) -> float:
    t0 = time.time()
    await asyncio.gather(*[async_sleepy(0.5) for _ in range(n)])
    return time.time() - t0


def tagged_sleepy(tag):
    return sleepy.with_options(tags=[tag], name=f"tagged-{tag}")


@flow
def learn_tag_limit(tag: str, n: int = 3) -> float:
    ACTIVE["max"] = 0
    t = tagged_sleepy(tag)
    t0 = time.time()
    wait([t.submit(0.5, f"tag-{tag}") for _ in range(n)])
    return time.time() - t0


@task
def with_slot(limit_name: str, seconds: float, **kw) -> None:
    with concurrency(limit_name, occupy=1, **kw):
        track(f"gcl-{limit_name}", seconds)


@flow
def learn_global_limit(limit_name: str, n: int = 4, **kw) -> float:
    ACTIVE["max"] = 0
    t0 = time.time()
    wait([with_slot.submit(limit_name, 0.5, **kw) for _ in range(n)])
    return time.time() - t0


@flow
def learn_rate_limit(limit_name: str, n: int = 4) -> float:
    t0 = time.time()
    for _ in range(n):
        rate_limit(limit_name)
    return time.time() - t0
