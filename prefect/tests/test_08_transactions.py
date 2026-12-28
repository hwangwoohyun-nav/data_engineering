"""notes/08-transactions.md 의 증거. rollback/commit 훅, commit_mode(LAZY/EAGER/OFF), key 멱등성, SERIALIZABLE 격리."""
import threading
import time
from pathlib import Path

import pytest
from conftest import HOME, load_flows, task_runs, unique
from prefect.transactions import CommitMode, IsolationLevel, Transaction, get_transaction, transaction

F = load_flows("08_transactions")


def test_rollback_runs_hooks_of_staged_tasks_only(tmp_dir):
    """with transaction() 안의 태스크가 실패하면 앞서 STAGED 된 태스크의 on_rollback 이 돈다(파일 삭제).
    실패한 태스크 자신은 STAGE 전이라 rollback 훅이 돌지 않는다. 롤백된 태스크 런의 상태 이름은 RolledBack(타입 COMPLETED)."""
    F.EVENTS.clear()
    path = str(tmp_dir / "side-effect.txt")
    s = F.learn_rollback(path, "one line", 2, return_state=True)
    assert s.is_failed() and not Path(path).exists()
    assert F.EVENTS == [("rollback", "write_file", path)]
    trs = {t["task_key"].split("-")[0]: t for t in task_runs(s.state_details.flow_run_id, n=2)}
    assert trs["write_file"]["state"]["name"] == "RolledBack" and trs["write_file"]["state"]["type"] == "COMPLETED"
    assert trs["quality_test"]["state"]["type"] == "FAILED"


def test_commit_hooks_run_when_outer_transaction_commits(tmp_dir):
    """성공하면 바깥 트랜잭션이 끝날 때 자식들이 커밋되고 on_commit 훅이 돈다. 훅은 txn.set/get 으로 태스크의 값을 받는다."""
    F.EVENTS.clear()
    path = str(tmp_dir / "ok.txt")
    F.learn_rollback(path, "a\nb\nc", 2)
    assert Path(path).exists() and F.EVENTS == [("commit", "write_file", path)]


def test_eager_commit_cannot_be_rolled_back(tmp_dir):
    """EAGER 면 태스크마다 바로 커밋 → 뒤의 실패가 앞 태스크를 되돌리지 못한다(파일 남음, commit 훅은 이미 돌았다)."""
    F.EVENTS.clear()
    path = str(tmp_dir / "eager.txt")
    s = F.learn_eager_no_rollback(path, "one line", 2, return_state=True)
    assert s.is_failed() and Path(path).exists()
    assert F.EVENTS == [("commit", "write_file", path)]
    trs = {t["task_key"].split("-")[0]: t for t in task_runs(s.state_details.flow_run_id, n=2)}
    assert trs["write_file"]["state"]["name"] == "Completed"


def test_commit_modes_and_cache_visibility():
    """LAZY: 같은 입력의 두 호출이 둘 다 실행된다(첫 결과가 아직 커밋 안 됨). EAGER: 두 번째는 커밋된 캐시를 읽는다."""
    base = int(time.time() * 1000) % 10**8
    assert F.learn_commit_modes(base, base + 1) == {"lazy": 2, "eager": 1}


def test_manual_commit_with_commit_mode_off():
    """OFF: txn.stage() 만 하고 나가면 롤백, txn.commit() 을 부르면 커밋된다. read() 는 key 가 있어야 레코드(ResultRecord.result) 가 있고 key 없으면 None."""
    r = F.learn_manual_commit(True, unique("off"))
    assert r == {"staged": True, "committed_inside": True, "committed_after": True, "rolled_back": False, "read": "manual result"}
    r = F.learn_manual_commit(True)
    assert r["committed_after"] and r["read"] is None                                       # key 없음 → 저장 레코드 없음
    r = F.learn_manual_commit(False, unique("off"))
    assert r["staged"] and not r["committed_inside"] and not r["committed_after"] and r["rolled_back"] and r["read"] is None


def test_keyed_transaction_is_idempotent(tmp_dir):
    """key 를 주면 커밋 때 결과 저장소에 레코드가 남아 다음 런은 txn.is_committed() 로 일찍 빠진다. 다른 key 면 다시 실행."""
    key, path = unique("txn"), str(tmp_dir / "idem.txt")
    F.CALLS["download"] = 0
    assert F.learn_idempotent(key, path) == "did" and F.CALLS["download"] == 1
    assert F.learn_idempotent(key, path) == "already" and F.CALLS["download"] == 1
    assert (HOME / "storage" / key).exists()                                             # 레코드 = 결과 저장소의 key 파일
    assert F.learn_idempotent(unique("txn"), path) == "did" and F.CALLS["download"] == 2


def test_serializable_isolation_runs_once_under_contention(tmp_dir):
    """READ_COMMITTED(기본) 은 같은 key 두 태스크가 동시에 검사를 통과해 둘 다 실행하지만,
    SERIALIZABLE + lock_manager(스레드끼리는 MemoryLockManager) 는 key 락을 잡아 하나만 실행하고 나머지는 already."""
    F.CALLS["keyed"] = 0
    assert F.learn_race(unique("rc"), str(tmp_dir / "rc"), False) == ["did", "did"] and F.CALLS["keyed"] == 2
    F.CALLS["keyed"] = 0
    assert F.learn_race(unique("ser"), str(tmp_dir / "ser"), True) == ["already", "did"] and F.CALLS["keyed"] == 1


def test_sync_flows_from_threads_do_not_overlap():
    """같은 프로세스에서 스레드 두 개가 동기 플로우를 동시에 부르면 두 번째 플로우 본문은 첫 플로우가 끝난 뒤에야 시작한다
    (문서의 스레드 경쟁 예제가 3.9 에선 경쟁하지 않는 이유). 동시 실행은 태스크(submit) 나 별도 프로세스로."""
    out = {}
    def run(n):
        out[n] = F.learn_enter_time(n)
    ts = [threading.Thread(target=run, args=(n,)) for n in ("a", "b")]
    [t.start() for t in ts]; [t.join() for t in ts]
    assert abs(out["a"] - out["b"]) >= 0.3


def test_child_transaction_values_are_not_visible_to_task_hooks():
    """태스크 안의 with transaction() 은 자식 트랜잭션: 부모 값은 읽을 수 있지만 자식에만 set 한 값은 태스크 훅에 안 보인다."""
    F.EVENTS.clear()
    assert F.learn_nested_values() == "outer-value"
    assert F.EVENTS == [("commit", "outer_hooked", "outer-value", None)]


def test_failing_task_does_not_run_its_own_rollback():
    """태스크 자체가 실패하면 STAGE 전이므로 그 태스크의 on_rollback 은 돌지 않는다."""
    F.EVENTS.clear()
    s = F.learn_failing_task_own_hook(return_state=True)
    assert s.is_failed() and F.EVENTS == []


def test_transaction_outside_run_and_get_transaction():
    """런 밖에서도 transaction() 을 쓸 수 있다. get_transaction() 은 활성 트랜잭션 또는 None. 기본 commit_mode 는 LAZY, 중첩은 상속."""
    assert get_transaction() is None
    with transaction() as outer:
        assert get_transaction() is outer and outer.commit_mode == CommitMode.LAZY and outer.isolation_level == IsolationLevel.READ_COMMITTED
        with transaction(commit_mode=CommitMode.EAGER) as inner:
            assert inner.get_parent() is outer and get_transaction() is inner
            with transaction() as grand:
                assert grand.commit_mode == CommitMode.EAGER                                # 부모 모드 상속
    assert outer.is_committed() and get_transaction() is None
