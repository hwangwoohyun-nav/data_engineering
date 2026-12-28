"""01장: flow/task 기본. 테스트가 import 해서 호출한다 (`conftest.load_flows("01_flows_tasks")`)."""
from pydantic import BaseModel

from prefect import flow, task
from prefect.utilities.annotations import quote


@task
def add(x: int, y: int) -> int:
    return x + y


@task(name="scale-task", description="곱하기", task_run_name="scale-{x}-by-{factor}")
def scale(x: int, factor: int = 2) -> int:
    return x * factor


@flow
def learn_sum_flow(n: int = 3) -> int:
    """1..n 을 더한다 (docstring 이 description 이 된다)."""
    total = 0
    for i in range(1, n + 1):
        total = add(total, i)
    return total


@flow(name="learn-named", description="이름을 따로 준 플로우", version="1.2.3", flow_run_name="named-{who}")
def named_flow(who: str = "world") -> str:
    return f"hello {who}"


@flow
def learn_submit_map_flow(values: list[int]) -> dict:
    futs = add.map(values, 1)                   # PrefectFutureList
    doubled = scale.submit(futs[0], factor=3)   # future 를 인자로 넘기면 자동 해석 + 의존성
    return {"mapped": futs.result(), "scaled": doubled.result()}


class Order(BaseModel):
    item: str
    qty: int


@flow
def learn_params_flow(order: Order, n: int = 1, tag: str | None = None) -> dict:
    return {"item": order.item, "qty": order.qty, "n": n, "n_type": type(n).__name__, "tag": tag}


@flow(validate_parameters=False)
def learn_no_validate_flow(n: int = 1):
    return type(n).__name__


@flow
def learn_child_flow(x: int) -> int:
    return add(x, 100)


@flow
def learn_parent_flow() -> int:
    fut = add.submit(1, 2)
    return learn_child_flow(fut)               # 서브플로우에 넘긴 future 는 데이터로 해석된다


@task
def outer_task(x: int) -> int:
    return add(x, 1) + 1                         # 태스크가 태스크를 부른다


@flow
def learn_nested_tasks_flow() -> int:
    return outer_task(1)


@task
def inspect_param(p):
    """받은 객체의 타입 이름을 돌려준다 (future 해석 확인용)."""
    return type(p).__name__


@flow
def learn_resolution_flow() -> dict:
    fut = add.submit(1, 1)
    return {"plain": inspect_param({"k": fut}), "quoted": inspect_param(quote({"k": fut})),
            "plain_inner": inspect_param.submit({"k": fut}).result()}


def numbers():
    yield from [1, 2, 3]


@flow
def learn_generator_flow():
    for i in range(3):
        yield i * 10


@flow
def learn_returns_generator_flow():
    return numbers()


class Pipeline:
    def __init__(self, base):
        self.base = base

    @flow
    def method_flow(self, x: int) -> int:
        return self.base + x

    @flow
    @staticmethod
    def static_flow(x: int) -> int:
        return x * 2


@task
async def async_add(x: int, y: int) -> int:
    return x + y


@flow
async def learn_async_flow(x: int) -> int:
    return await async_add(x, 1)
