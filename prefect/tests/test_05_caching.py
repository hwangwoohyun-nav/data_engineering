"""notes/05-caching.md 의 증거. 캐시 키/정책/만료/갱신/격리/공유."""
import os
import time
from datetime import timedelta

from prefect.cache_policies import DEFAULT, INPUTS, NO_CACHE, RUN_ID, TASK_SOURCE, CompoundCachePolicy
from prefect.settings import PREFECT_RESULTS_PERSIST_BY_DEFAULT, PREFECT_TASKS_REFRESH_CACHE, temporary_settings
from conftest import HOME, api, flow_run, load_flows, task_runs, unique

F = load_flows("05_caching")
STORAGE = HOME / "storage"


def test_default_policy_is_inputs_task_source_run_id():
    """기본 정책 = INPUTS + TASK_SOURCE + RUN_ID. 같은 flow run 안에서 같은 입력이면 두 번째는 Cached, 다른 flow run 에선 다시 돈다."""
    assert isinstance(DEFAULT, CompoundCachePolicy) and {type(p).__name__ for p in DEFAULT.policies} == {"Inputs", "TaskSource", "RunId"}
    assert F.default_policy.cache_policy is DEFAULT
    assert F.learn_default_twice(1) == ("Completed", "Cached", "Completed")
    assert F.CALLS["default"] == 2
    assert F.learn_default_twice(1) == ("Completed", "Cached", "Completed")       # 새 flow run → RUN_ID 가 달라 다시 실행
    assert F.CALLS["default"] == 4
    assert F.learn_run_id(unique("rid"), 7) == "Completed" and F.learn_run_id(unique("rid"), 7) == "Completed"


def test_cache_key_is_the_result_filename():
    """캐시 키 = 결과 파일 이름(상태 data 의 storage_key). 캐시 히트 런은 같은 파일을 가리키며 상태 이름 Cached.
    task run 레코드의 cache_key 필드는 3.x 에서 채워지지 않는다 (None)."""
    s = F.learn_default_twice(5, return_state=True)
    trs = task_runs(s.state_details.flow_run_id, n=3)
    hit = [t for t in trs if t["state"]["name"] == "Cached"]
    miss = [t for t in trs if t["state"]["name"] == "Completed"]
    assert len(hit) == 1 and len(miss) == 2
    keys = {t["id"]: os.path.basename(t["state"]["data"]["storage_key"]) for t in trs}
    assert keys[hit[0]["id"]] in {keys[m["id"]] for m in miss} and len(set(keys.values())) == 2
    assert all((STORAGE / k).exists() for k in keys.values())
    assert all(t["cache_key"] is None for t in trs)


def test_inputs_policy_crosses_flow_runs_and_subtraction_ignores_params():
    """INPUTS 만 쓰면 flow run 과 무관하게 같은 입력이면 캐시. `INPUTS - "debug"` 는 그 파라미터를 키에서 뺀다."""
    x = int(time.time()) % 100000 + 1000                                          # 이전 세션의 캐시 파일과 겹치지 않게
    assert F.learn_inputs(x) == ("Completed", "Completed")
    assert F.learn_inputs(x) == ("Cached", "Cached")                               # 다른 flow run 인데도 캐시
    assert F.learn_inputs(x, debug=True) == ("Completed", "Cached")                # by_inputs 는 debug 가 키에 들어가 다시 실행
    assert F.CALLS["inputs"] == 2 and F.CALLS["minus"] == 1


def test_expiration():
    """cache_expiration 은 결과 레코드에 만료 시각으로 저장되고, 지나면 다시 실행한다."""
    x = int(time.time() * 1000) % 10**6
    assert F.expiring(x) == 1
    assert F.expiring(x) == 1                                                     # 1초 안: 캐시
    s = F.expiring(x, return_state=True)
    assert s.name == "Cached" and s.data.metadata.expiration is not None
    time.sleep(1.2)
    assert F.expiring(x) == 2
    assert F.expiring.cache_expiration == timedelta(seconds=1)


def test_cache_key_fn_shared_across_tasks_and_refresh():
    """cache_key_fn 이 돌려준 키가 곧 캐시 키라 다른 태스크와도 공유된다. refresh_cache=True 는 항상 실행하고 덮어쓴다.
    PREFECT_TASKS_REFRESH_CACHE=true 는 전체 기본을 갱신으로 바꾼다."""
    tag = unique("tag")
    assert F.keyed(tag, 1) == 1
    assert F.keyed_other(tag, 2) == 1                                             # 자기 코드(×100) 가 아니라 keyed 의 캐시 값을 읽었다
    assert F.CALLS[f"keyed-{tag}"] == 1 and F.CALLS[f"keyed_other-{tag}"] == 0
    assert (STORAGE / f"learn-static-{tag}").exists()
    assert F.keyed_refresh(tag, 3) == 3 and F.keyed_refresh(tag, 4) == 4          # 항상 실행
    assert F.keyed(tag, 9) == 4                                                   # refresh 가 덮어쓴 값을 읽는다
    with temporary_settings({PREFECT_TASKS_REFRESH_CACHE: True}):
        assert F.keyed(tag, 9) == 9
    assert F.keyed(tag, 10) == 9


def test_no_cache_and_persist_false_disable_caching():
    """NO_CACHE 는 캐시도 영속화도 안 한다(영속화 기본 on 이어도). cache_policy 가 있어도 persist_result=False 면 캐시 없음."""
    with temporary_settings({PREFECT_RESULTS_PERSIST_BY_DEFAULT: True}):
        s1 = F.uncached(1, return_state=True)
        s2 = F.uncached(1, return_state=True)
    assert s1.name == s2.name == "Completed" and F.CALLS["nocache"] == 2
    assert F.unpersisted_inputs(1) == 1 and F.unpersisted_inputs(1) == 1 and F.CALLS["unpersisted"] == 2


def test_compute_keys_directly():
    """정책의 compute_key 로 키를 직접 계산할 수 있다. TASK_SOURCE 는 소스 줄이 같으면(이름이 달라도) 같은 키, INPUTS 는 입력만 본다."""
    from prefect import task

    @task
    def a(x):
        return x

    @task
    def b(x):
        return x

    class Ctx:                                                                    # TaskRunContext 대역 (task 속성만 쓴다)
        def __init__(self, t):
            self.task = t

    assert INPUTS.compute_key(task_ctx=None, inputs={"x": 1}, flow_parameters=None) == INPUTS.compute_key(task_ctx=None, inputs={"x": 1}, flow_parameters=None)
    assert INPUTS.compute_key(task_ctx=None, inputs={"x": 1}, flow_parameters=None) != INPUTS.compute_key(task_ctx=None, inputs={"x": 2}, flow_parameters=None)
    assert TASK_SOURCE.compute_key(task_ctx=Ctx(a), inputs={}, flow_parameters=None) != TASK_SOURCE.compute_key(task_ctx=Ctx(b), inputs={}, flow_parameters=None)   # def 줄(이름) 도 소스
    assert TASK_SOURCE.compute_key(task_ctx=Ctx(a), inputs={}, flow_parameters=None) == TASK_SOURCE.compute_key(task_ctx=Ctx(a.with_options(name="renamed")), inputs={}, flow_parameters=None)   # 태스크 name 은 무관
    assert NO_CACHE.compute_key(task_ctx=None, inputs={}, flow_parameters=None) is None
    assert isinstance(INPUTS + TASK_SOURCE, CompoundCachePolicy)
    assert INPUTS.compute_key(task_ctx=None, inputs={"x": 1}, flow_parameters=None) != (INPUTS + TASK_SOURCE).compute_key(task_ctx=Ctx(a), inputs={"x": 1}, flow_parameters=None)


def test_isolation_levels():
    """READ_COMMITTED(기본): 같은 키의 두 실행이 동시에 돌 수 있다. SERIALIZABLE + lock_manager: 하나만 돌고 나머지는 Cached."""
    base = int(time.time() * 1000) % 10**8                                        # 이전 세션의 캐시 파일(INPUTS 키) 과 겹치지 않게
    assert F.learn_isolation("read_committed", base) == ("Completed", "Completed") and F.CALLS["slow-READ_COMMITTED"] == 2
    names = F.learn_isolation("serializable", base + 1)
    assert sorted(names) == ["Cached", "Completed"] and F.CALLS["slow-SERIALIZABLE"] == 1


def test_key_storage_separate_from_results(tmp_path):
    """cache_policy.configure(key_storage=dir) 면 캐시 레코드는 그 디렉터리에, 결과는 결과 저장소에 따로 쓴다."""
    from prefect import task

    policy = (INPUTS + TASK_SOURCE).configure(key_storage=str(tmp_path))

    @task(cache_policy=policy)
    def t(x: int) -> int:
        F.CALLS["keystore"] += 1
        return x

    assert t(1) == 1 and t(1) == 1 and F.CALLS["keystore"] == 1
    records = os.listdir(tmp_path)
    assert len(records) == 1
    assert "storage_key" in (tmp_path / records[0]).read_text()                   # 캐시 레코드 = 결과 위치 메타데이터
