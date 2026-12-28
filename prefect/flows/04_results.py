"""04장: 결과(Result) 영속화와 직렬화."""
from collections import defaultdict

from prefect import flow, task
from prefect.serializers import JSONSerializer

CALLS = defaultdict(int)


@task
def plain(key: str = "plain") -> dict:
    CALLS[key] += 1
    return {"key": key, "n": CALLS[key]}


@task(persist_result=False)
def never_persist(key: str = "never") -> dict:
    CALLS[key] += 1
    return {"key": key, "n": CALLS[key]}


@task(retries=1, retry_delay_seconds=0.05)
def with_retries(key: str = "retries") -> dict:
    CALLS[key] += 1
    return {"key": key, "n": CALLS[key]}


@flow
def learn_no_persist() -> dict:
    return plain("np")


@flow(persist_result=True)
def learn_persist(key: str = "p") -> dict:
    a = plain(f"{key}-plain")
    b = never_persist(f"{key}-never")
    return {"a": a, "b": b}


@flow(persist_result=True, result_serializer="json")
def learn_json(value):
    return value


@flow(persist_result=True, result_serializer="compressed/pickle")
def learn_compressed(value):
    return value


@task(persist_result=True, result_storage_key="learn-hello-{parameters[name]}.pickle")
def hello(name: str = "world") -> str:
    CALLS[f"hello-{name}"] += 1
    return f"hello {name} #{CALLS[f'hello-{name}']}"


@flow
def learn_storage_key(names: list[str]) -> list[str]:
    return [hello(n) for n in names]


@flow(persist_result=True)
def learn_child(key: str) -> int:
    CALLS[key] += 1
    return CALLS[key]


@flow
def learn_child_unpersisted(key: str) -> int:
    CALLS[key] += 1
    return CALLS[key]


@task(persist_result=True)
def persisted_task(key: str) -> int:
    CALLS[key] += 1
    return CALLS[key]


@flow(retries=1, retry_delay_seconds=0.05)
def learn_parent_retry(key: str) -> dict:
    a = learn_child(f"{key}-child")                        # 영속화된 서브플로우: 재시도 때 결과 재사용
    b = learn_child_unpersisted(f"{key}-child2")           # 비영속: 다시 돈다
    c = persisted_task(f"{key}-task")                      # 영속화된 태스크: 캐시
    d = plain(f"{key}-plain")                              # 비영속 태스크: 다시 돈다
    CALLS[key] += 1
    if CALLS[key] == 1:
        raise RuntimeError("first attempt")
    return {"a": a, "b": b, "c": c, "d": d}


@task(persist_result=True)
def failing() -> None:
    raise ValueError("persisted failure")


@flow(persist_result=True)
def learn_failed_result():
    failing()
