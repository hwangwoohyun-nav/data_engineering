"""06. 동적 태스크 매핑: 파싱 시점이 아니라 실행 시점에 '몇 개의 태스크' 를 정한다.
expand(인자=리스트) 가 리스트 원소마다 TaskInstance(map_index 0..n-1) 를 만든다."""
import pendulum

from airflow.sdk import DAG, get_current_context, task

START = pendulum.datetime(2026, 1, 1, tz="UTC")
COMMON = dict(start_date=START, schedule=None, catchup=False, tags=["learn"])


def conf(key, default):
    return get_current_context()["dag_run"].conf.get(key, default)


# 1) fan-out / fan-in: upstream 의 반환 리스트 길이만큼 process 가 생기고, 결과 리스트가 downstream 하나로 모인다
with DAG(dag_id="fan_out_fan_in", **COMMON):

    @task
    def list_files() -> list[str]:
        return conf("files", ["a.csv", "bb.csv", "ccc.csv"])      # 실행 시점에 정해진다 (conf 로 바꿀 수 있다)

    @task(map_index_template="{{ task.op_kwargs['name'] }}")       # UI/DB 에 map_index 대신 보일 이름
    def size_of(name: str, prefix: str) -> int:
        if name == conf("fail_on", None):
            raise RuntimeError(f"cannot read {name}")
        return len(prefix + name)

    @task
    def total(sizes: list[int]) -> int:
        return sum(sizes)                                            # 매핑된 결과가 리스트(lazy sequence)로 들어온다

    @task(trigger_rule="all_done")
    def total_available(sizes: list[int]) -> int:
        """일부가 실패해도 성공한 것만 더한다. 실패한 인스턴스의 XCom 은 None 으로 온다."""
        return sum(s for s in sizes if s is not None)

    sizes = size_of.partial(prefix="data/").expand(name=list_files())   # partial: 고정 인자, expand: 펼칠 인자
    total(sizes)
    total_available(sizes)


# 2) expand_kwargs: 인자 묶음(dict) 단위로 펼친다. 연쇄 매핑: 매핑된 출력을 다시 expand
with DAG(dag_id="expand_kwargs_and_chain", **COMMON):

    @task
    def multiply(x: int, factor: int) -> int:
        return x * factor

    @task
    def add_one(value: int) -> int:
        return value + 1

    @task
    def collect(values: list[int]) -> list[int]:
        return sorted(values)

    products = multiply.expand_kwargs([{"x": 1, "factor": 10}, {"x": 2, "factor": 10}, {"x": 3, "factor": 100}])
    collect(add_one.expand(value=products))
