"""notes/06-concurrency.md 의 증거. task runner, futures/의존성/실패 전파, map, asyncio, 태그/전역 동시성 제한."""
import asyncio
import time

import pytest
from conftest import api, flow_run, load_flows, prefect_cli, task_runs, unique, wait_for

F = load_flows("06_concurrency")


def test_direct_vs_threadpool_vs_max_workers():
    """직접 호출은 순차(≥1.5s), submit 은 기본 ThreadPoolTaskRunner 로 동시(≈0.5s), max_workers=1 이면 다시 순차."""
    assert F.learn_direct_calls(3) >= 1.5
    F.ACTIVE["max"] = 0
    assert F.learn_threadpool(3) < 1.2 and F.ACTIVE["max"] == 3
    F.ACTIVE["max"] = 0
    assert F.learn_threadpool_one(3) >= 1.5 and F.ACTIVE["max"] == 1


def test_processpool_runs_in_other_processes():
    """ProcessPoolTaskRunner: 태스크가 자식 프로세스에서 돌아 pid 가 다르고 전역 변수(CALLS) 가 부모에 반영되지 않는다."""
    r = F.learn_processpool()
    assert len(r["pids"]) == 4 and r["parent"] not in r["pids"] and 1 <= len(set(r["pids"])) <= 2
    assert r["calls_in_parent"] == 0 and F.CALLS["pid"] == 0


def test_unresolved_future_is_still_finished_at_flow_exit():
    """future 를 기다리지 않고 플로우를 끝내도 task runner 종료 때 기다리므로 플로우 호출은 태스크가 끝나야 돌아온다."""
    t0 = time.time()
    s = F.learn_unresolved_future(return_state=True)
    assert s.result() < 0.3 and time.time() - t0 >= 1.0                       # 본문은 바로 반환했지만 호출은 1초 뒤에 끝났다
    (tr,) = task_runs(s.state_details.flow_run_id, n=1)
    assert tr["state"]["type"] == "COMPLETED"


def test_wait_and_as_completed():
    """wait(futs, timeout) → (done, not_done), as_completed 는 끝나는 순서. future.state 로 상태 확인."""
    assert F.learn_wait_and_as_completed() == {"first": 0.2, "done_early": 0, "not_done_early": 3, "done_all": 3,
                                              "states": ["Completed", "Completed", "Completed"]}


def test_upstream_failure_propagates_to_dependents():
    """실패한 future 를 받은 하류(인자 또는 wait_for) 는 실행되지 않고 NotReady→Failed 가 아닌 'upstream' 실패 상태가 된다. 무관한 태스크는 정상."""
    r = F.learn_upstream_failure()
    assert r["bad"] == "Failed" and r["good"] == "got y"
    assert r["down"] == "NotReady" or r["down"] == "Failed"
    assert "upstream" in r["down_msg"].lower()
    assert r["explicit"] == r["down"]


def test_map_variants():
    """map: 같은 길이의 iterable 은 zip, 스칼라는 자동 고정, iterable 을 고정하려면 unmapped(), 키워드 인자도 된다."""
    assert F.learn_map() == {"zip": [11, 22, 33], "scalar": [101, 102, 103], "unmapped": [31, 32], "kwargs": [4, 6]}


def test_asyncio_gather():
    """async 태스크는 asyncio.gather 로 동시 실행 (task runner 없이)."""
    assert asyncio.run(F.learn_asyncio(3)) < 1.2


def test_tag_based_concurrency_limit():
    """태그 제한 = 자동 생성되는 전역 제한 `tag:<태그>`. 같은 태그 태스크는 한 번에 limit 개만 Running. 0 이면 즉시 중단."""
    tag = unique("tag")
    prefect_cli("concurrency-limit", "create", tag, "1")
    try:
        lim = api("GET", f"/concurrency_limits/tag/{tag}")
        assert lim["concurrency_limit"] == 1 and lim["active_slots"] == []
        gcl = api("GET", f"/v2/concurrency_limits/tag:{tag}")
        assert gcl["limit"] == 1 and gcl["active"] is True
        assert F.learn_tag_limit(tag, 3) >= 1.5 and F.ACTIVE["max"] == 1

        prefect_cli("concurrency-limit", "delete", tag)
        prefect_cli("concurrency-limit", "create", tag, "0")
        s = F.learn_tag_limit(tag, 1, return_state=True)
        assert s.is_failed() and "ConcurrencySlotAcquisitionError" in s.message and "greater than the limit" in s.message
        trs = wait_for(lambda: task_runs(s.state_details.flow_run_id) or None, what="task run")
        assert [t["state"]["type"] for t in trs] == ["PENDING"]                     # 태스크는 Running 에 못 들어가고 플로우가 예외로 실패
    finally:
        prefect_cli("concurrency-limit", "delete", tag, check=False)
    assert api("GET", f"/concurrency_limits/tag/{tag}", ok=(404,))


def test_global_concurrency_limit_and_rate_limit():
    """concurrency(name, occupy=1): 슬롯을 잡는 동안만 점유 → limit 2 면 4 개 작업이 2 개씩. 비활성 제한은 통과.
    rate_limit 은 slot_decay_per_second 로 시작 빈도를 제한한다. strict=True 면 없는 제한에 예외, 아니면 경고 후 진행."""
    name = unique("gcl")
    api("POST", "/v2/concurrency_limits/", json={"name": name, "limit": 2})
    try:
        assert F.learn_global_limit(name, 4) >= 1.0 and F.ACTIVE["max"] == 2             # 한 번에 2 개까지만 (시간은 슬롯 획득 오버헤드 때문에 ≈2.5s)
        assert api("GET", f"/v2/concurrency_limits/{name}")["active_slots"] == 0         # 끝나면 전부 반납
        api("PATCH", f"/v2/concurrency_limits/{name}", json={"active": False})
        F.learn_global_limit(name, 4)
        assert F.ACTIVE["max"] >= 3                                                       # 비활성: 슬롯을 세지 않고 진행 (increment 는 200 이지만 점유 안 함)
        api("PATCH", f"/v2/concurrency_limits/{name}", json={"active": True})
    finally:
        api("DELETE", f"/v2/concurrency_limits/{name}")

    missing = unique("missing")
    F.learn_global_limit(missing, 2)
    assert F.ACTIVE["max"] == 2                                                           # 없는 제한: 경고만 내고 진행
    s = F.learn_global_limit(missing, 1, strict=True, return_state=True)
    assert s.is_completed()                                                               # 플로우는 float 을 반환하므로 태스크가 실패해도 COMPLETED (02장 규칙)
    (tr,) = task_runs(s.state_details.flow_run_id, n=1)
    assert tr["state"]["type"] == "FAILED" and "must be created before acquiring slots" in tr["state"]["message"]

    rl = unique("rl")
    api("POST", "/v2/concurrency_limits/", json={"name": rl, "limit": 1, "slot_decay_per_second": 2.0})
    try:
        assert F.learn_rate_limit(rl, 4) >= 1.0                                           # 초당 2 슬롯 회복 → 4 회 시작에 ≥1.5s 쯤
    finally:
        api("DELETE", f"/v2/concurrency_limits/{rl}")
    bad = unique("nodecay")
    api("POST", "/v2/concurrency_limits/", json={"name": bad, "limit": 1})
    try:
        with pytest.raises(Exception, match="decay"):
            F.learn_rate_limit(bad, 1)
    finally:
        api("DELETE", f"/v2/concurrency_limits/{bad}")
