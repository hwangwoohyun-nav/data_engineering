"""08장: 트랜잭션 — rollback/commit 훅, commit_mode, 멱등 key, 격리 수준."""
import os
import threading
import time
from collections import defaultdict
from pathlib import Path

from prefect import flow, task
from prefect.cache_policies import INPUTS
from prefect.locking.memory import MemoryLockManager
from prefect.results import ResultStore
from prefect.transactions import CommitMode, IsolationLevel, get_transaction, transaction

EVENTS = []
CALLS = defaultdict(int)
LOCK = threading.Lock()
MEM_LOCKS = MemoryLockManager()                     # 같은 프로세스의 스레드끼리 공유하는 락 (프로세스 간엔 FileSystemLockManager/RedisLockManager)


def record(e):
    with LOCK:
        EVENTS.append(e)


@task
def write_file(path: str, contents: str):
    Path(path).write_text(contents)
    get_transaction().set("written", path)


@write_file.on_rollback
def del_file(txn):
    record(("rollback", "write_file", txn.get("written")))
    os.unlink(txn.get("written"))


@write_file.on_commit
def confirm_file(txn):
    record(("commit", "write_file", txn.get("written")))


@task
def quality_test(path: str, min_lines: int):
    if len(Path(path).read_text().splitlines()) < min_lines:
        raise ValueError("Not enough data!")


@quality_test.on_rollback
def qt_rollback(txn):
    record(("rollback", "quality_test"))


@flow
def learn_rollback(path: str, contents: str, min_lines: int):
    with transaction():
        write_file(path, contents)
        quality_test(path, min_lines)


@flow
def learn_eager_no_rollback(path: str, contents: str, min_lines: int):
    with transaction(commit_mode=CommitMode.EAGER):
        write_file(path, contents)
        quality_test(path, min_lines)


@task(cache_policy=INPUTS, persist_result=True)
def sub_task(x: int) -> int:
    CALLS[f"sub-{x}"] += 1
    return x * 2


@flow
def learn_commit_modes(lazy_x: int, eager_x: int) -> dict:
    with transaction(commit_mode=CommitMode.LAZY):
        sub_task(lazy_x)
        sub_task(lazy_x)
    with transaction(commit_mode=CommitMode.EAGER):
        sub_task(eager_x)
        sub_task(eager_x)
    return {"lazy": CALLS[f"sub-{lazy_x}"], "eager": CALLS[f"sub-{eager_x}"]}


@flow
def learn_manual_commit(do_commit: bool, key: str | None = None) -> dict:
    with transaction(key=key, commit_mode=CommitMode.OFF) as txn:
        txn.stage("manual result")
        staged = txn.is_staged()
        if do_commit:
            txn.commit()
        committed_inside = txn.is_committed()
    return {"staged": staged, "committed_inside": committed_inside, "committed_after": txn.is_committed(),
            "rolled_back": txn.is_rolled_back(), "read": txn.read().result if txn.is_committed() and txn.read() is not None else None}


@task
def download_data() -> str:
    CALLS["download"] += 1
    return f"{threading.current_thread().name} is the winner!"


@task
def write_data(path: str, data: str):
    Path(path).write_text(data)


@flow(log_prints=True)
def learn_idempotent(key: str, path: str) -> str:
    with transaction(key=key) as txn:
        if txn.is_committed():
            return "already"
        data = download_data()
        time.sleep(0.3)                       # 검사와 커밋 사이 틈 (경쟁 조건 관찰용)
        write_data(path, data)
    return "did"


@task
def keyed_work(key: str, path: str, serializable: bool) -> str:
    kw = {}
    if serializable:
        kw = {"isolation_level": IsolationLevel.SERIALIZABLE, "store": ResultStore(lock_manager=MEM_LOCKS)}
    with transaction(key=key, **kw) as txn:
        if txn.is_committed():
            return "already"
        with LOCK:
            CALLS["keyed"] += 1
        time.sleep(0.3)
        Path(path).write_text(threading.current_thread().name)
    return "did"


@flow
def learn_race(key: str, path: str, serializable: bool) -> list:
    """같은 key 로 두 태스크를 동시에 실행 (스레드 풀)."""
    futs = [keyed_work.submit(key, f"{path}-{i}", serializable) for i in (1, 2)]
    return sorted(f.result() for f in futs)


@flow
def learn_enter_time(key: str) -> float:
    t = time.time()
    time.sleep(0.3)
    return t


@task
def outer_hooked() -> str:
    get_transaction().set("outer_key", "outer-value")
    with transaction() as child:
        child.set("child_key", "child-value")
        seen = child.get("outer_key")
    return seen


@outer_hooked.on_commit
def outer_commit(txn):
    record(("commit", "outer_hooked", txn.get("outer_key"), txn.get("child_key", None)))


@flow
def learn_nested_values() -> str:
    return outer_hooked()


@task
def failing_task():
    raise RuntimeError("fails before staging")


@failing_task.on_rollback
def failing_rollback(txn):
    record(("rollback", "failing_task"))


@flow
def learn_failing_task_own_hook():
    failing_task()
