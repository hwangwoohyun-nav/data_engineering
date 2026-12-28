"""notes/01-flows-tasks.md 의 증거. flows/01_flows_tasks.py 의 플로우를 호출하고 서버 기록으로 확인한다."""
import asyncio
import re
import uuid

import pytest
from prefect import flow, task
from prefect.exceptions import ParameterTypeError
from prefect.futures import PrefectFuture, PrefectFutureList
from conftest import api, flow_run, flow_run_states, load_flows, task_run, task_runs, wait_for

F = load_flows("01_flows_tasks")


def test_flow_metadata_defaults():
    """이름은 함수 이름의 _→-, description 은 docstring, version 은 파일 해시. 데코레이터 인자가 이를 덮는다."""
    assert F.learn_sum_flow.name == "learn-sum-flow"
    assert F.learn_sum_flow.description == "1..n 을 더한다 (docstring 이 description 이 된다)."
    assert isinstance(F.learn_sum_flow.version, str) and len(F.learn_sum_flow.version) == 32  # 파일 내용의 md5 (32자)
    assert F.named_flow.name == "learn-named" and F.named_flow.version == "1.2.3"
    assert F.learn_sum_flow.fn(2) == 3                      # 원본 함수 (Prefect 없이 호출)
    assert F.add.name == "add" and F.scale.name == "scale-task" and F.scale.description == "곱하기"
    assert F.add.task_key.startswith("add-") and len(F.add.task_key) == len("add-") + 8     # 함수 qualname + 소스 해시 (태스크 name 이 아니다)


def test_direct_call_records_flow_and_task_runs():
    """직접 호출: 결과를 돌려주고, 서버에는 flow run 1 + task run n 이 기록된다. 태스크 런 이름은 `<태스크>-<dynamic key>`."""
    state = F.learn_sum_flow(3, return_state=True)
    assert state.result() == 6
    fr = flow_run(state.state_details.flow_run_id)
    assert fr["flow_version"] == F.learn_sum_flow.version and fr["parameters"] == {"n": 3}
    trs = task_runs(fr["id"], n=3)
    assert all(re.fullmatch(r"add-[0-9a-f]{3}", t["name"]) for t in trs)   # 이름 = 태스크 이름 + dynamic key(uuid) 앞 3자
    assert all(uuid.UUID(t["dynamic_key"]) for t in trs)
    assert {t["task_key"] for t in trs} == {F.add.task_key}
    assert all(t["state"]["type"] == "COMPLETED" for t in trs)
    assert all(t["task_inputs"] == {"x": [], "y": []} for t in trs)        # 직접 호출 결과(평범한 int) 를 넘기면 상류 추적이 없다


def test_custom_run_names():
    """flow_run_name/task_run_name 템플릿은 파라미터로 채워진다."""
    state = F.named_flow("marvin", return_state=True)
    fr = flow_run(state.state_details.flow_run_id)
    assert fr["name"] == "named-marvin" and fr["flow_version"] == "1.2.3"
    assert api("GET", f"/flows/{fr['flow_id']}")["name"] == "learn-named"

    state = F.learn_submit_map_flow([1, 2], return_state=True)
    names = sorted(t["name"] for t in task_runs(state.state_details.flow_run_id, n=3))
    assert names[2] == "scale-2-by-3" and all(n.startswith("add-") for n in names[:2])


def test_submit_and_map_return_futures():
    """submit → PrefectFuture, map → PrefectFutureList. future 를 다른 태스크 인자로 주면 값으로 해석되고 의존성이 기록된다."""
    @flow
    def probe():
        f = F.add.submit(1, 2)
        fl = F.add.map([1, 2, 3], 10)
        return type(f).__name__, type(fl).__name__, f.result(), fl.result(), isinstance(f, PrefectFuture), isinstance(fl, PrefectFutureList)

    assert probe() == ("PrefectConcurrentFuture", "PrefectFutureList", 3, [11, 12, 13], True, True)

    state = F.learn_submit_map_flow([1, 2], return_state=True)
    assert state.result() == {"mapped": [2, 3], "scaled": 6}
    trs = task_runs(state.state_details.flow_run_id, n=3)
    scale_run = next(t for t in trs if t["name"] == "scale-2-by-3")
    add_ids = {t["id"] for t in trs if t["name"].startswith("add-")}
    assert scale_run["task_inputs"]["x"][0]["input_type"] == "task_run" and scale_run["task_inputs"]["x"][0]["id"] in add_ids   # future 로 넘겨야 상류가 기록된다


def test_parameter_validation_and_coercion():
    """타입 힌트로 pydantic 검증/강제 변환. 실패하면 ParameterTypeError 이고 flow run 은 Running 없이 Failed."""
    assert F.learn_params_flow({"item": "pen", "qty": "3"}, n="7") == {"item": "pen", "qty": 3, "n": 7, "n_type": "int", "tag": None}
    with pytest.raises(ParameterTypeError) as e:
        F.learn_params_flow({"item": "pen", "qty": "many"})
    assert "qty" in str(e.value)
    state = F.learn_params_flow({"item": "pen", "qty": "many"}, return_state=True)
    assert state.is_failed() and state.name == "Failed"
    fr = flow_run(state.state_details.flow_run_id)
    assert fr["state"]["type"] == "FAILED" and flow_run_states(fr["id"]) == ["PENDING", "FAILED"]   # Running 을 거치지 않았다
    assert fr["state"]["message"].startswith("Validation of flow parameters failed")
    assert F.learn_no_validate_flow("7") == "str"                            # validate_parameters=False 면 그대로

    schema = F.learn_params_flow.parameters
    assert schema.required == ["order"]
    assert schema.properties["n"] == {"default": 1, "position": 1, "title": "n", "type": "integer"}
    assert "Order" in schema.definitions and schema.properties["order"] == {"$ref": "#/definitions/Order", "position": 0, "title": "order"}


def test_subflow_is_linked_through_a_task_run():
    """서브플로우 런은 부모의 task run 하나로 표현된다: 부모 task run 의 child_flow_run_id ↔ 자식 flow run 의 parent_task_run_id."""
    state = F.learn_parent_flow(return_state=True)
    assert state.result() == 103
    parent = flow_run(state.state_details.flow_run_id)
    trs = {t["name"]: t for t in task_runs(parent["id"], n=2)}
    link = trs["learn-child-flow-0"]                                          # 자식 플로우 이름 + "-0" 인 task run, task_key 는 learn_child_flow-<hash>
    assert link["task_key"].startswith("learn_child_flow-") and link["task_inputs"]["x"][0]["input_type"] == "task_run"
    child_id = link["state"]["state_details"]["child_flow_run_id"]
    child = flow_run(child_id)
    assert child["parent_task_run_id"] == link["id"]
    assert child["parameters"] == {"x": "<PrefectConcurrentFuture>"}      # 서버에 기록된 파라미터는 해석 전 표현. 실행엔 값(3) 이 들어갔다 (결과 103)
    assert child["flow_id"] != parent["flow_id"]


def test_task_outside_flow_and_task_calling_task():
    """Prefect 3 에서는 태스크를 플로우 밖에서 불러도 되고(flow_run_id 없는 task run), 태스크가 태스크를 불러도 된다."""
    state = F.add(1, 2, return_state=True)
    assert state.result() == 3
    assert state.state_details.flow_run_id is None                        # 클라이언트 쪽엔 flow run 이 없다
    tr = wait_for(lambda: (lambda t: t if (t.get("state") or {}).get("type") == "COMPLETED" else None)(task_run(state.state_details.task_run_id, timeout=60)), timeout=90, what="standalone completed")   # 기록 직후엔 state 가 None 일 수 있다
    assert tr["flow_run_id"] is None or api("GET", f"/flow_runs/{tr['flow_run_id']}")["flow_id"] != tr.get("flow_id")   # 함정: 같은 프로세스에서 앞서 플로우가 돌았으면 서버 기록엔 그 런 id 가 붙는다 (이벤트 related 캐시)

    state = F.learn_nested_tasks_flow(return_state=True)
    assert state.result() == 3
    names = sorted(t["name"] for t in task_runs(state.state_details.flow_run_id, n=2))
    assert names[0].startswith("add-") and names[1].startswith("outer_task-")  # 둘 다 같은 flow run 에 기록 (태스크 이름은 _ 를 유지)


def test_future_resolution_inside_containers_and_quote():
    """태스크 인자 안의 future 는 컨테이너를 뒤져 값으로 바꾼다. quote() 로 감싸면 그대로 넘긴다."""
    @task
    def inner_type(p):
        return type(p["k"]).__name__

    @flow
    def probe():
        fut = F.add.submit(1, 1)
        from prefect.utilities.annotations import quote
        return inner_type({"k": fut}), inner_type(quote({"k": fut}))

    assert probe() == ("int", "PrefectConcurrentFuture")


def test_generators_methods_async():
    """제너레이터 플로우는 값을 yield 하고, 제너레이터를 return 하면 소비되어 리스트가 된다. 메서드/정적 메서드/async 도 된다."""
    assert list(F.learn_generator_flow()) == [0, 10, 20]
    import types
    assert F.learn_returns_generator_flow(return_state=True).result() == [1, 2, 3]   # 상태의 데이터는 소비된 리스트
    g = F.learn_returns_generator_flow()
    assert isinstance(g, types.GeneratorType) and list(g) == []             # 그런데 호출자가 받는 건 이미 소비된 원래 제너레이터 객체
    assert F.Pipeline(10).method_flow(5) == 15 and F.Pipeline.static_flow(4) == 8
    assert asyncio.run(F.learn_async_flow(1)) == 2


def test_with_options_makes_a_variant():
    """with_options 는 설정만 바꾼 새 객체를 돌려준다 (이름이 바뀌면 task_key 도 바뀐다)."""
    scaled = F.add.with_options(name="add-v2")
    assert scaled.name == "add-v2" and scaled.task_key == F.add.task_key and scaled.fn is F.add.fn   # task_key 는 함수 기준이라 그대로
    named = F.learn_sum_flow.with_options(name="learn-sum-v2", description="v2")
    assert named.name == "learn-sum-v2" and F.learn_sum_flow.name == "learn-sum-flow"
    state = named(2, return_state=True)
    assert state.result() == 3
    fr = flow_run(state.state_details.flow_run_id)
    assert api("GET", f"/flows/{fr['flow_id']}")["name"] == "learn-sum-v2"
