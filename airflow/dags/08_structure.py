"""08. DAG 구조화: TaskGroup 으로 묶고, default_args 로 공통 설정을 주고, Param 으로 입력을 선언·검증한다."""
from datetime import timedelta

import pendulum

from airflow.sdk import DAG, Param, chain, cross_downstream, get_current_context, task, task_group

START = pendulum.datetime(2026, 1, 1, tz="UTC")
COMMON = dict(start_date=START, schedule=None, catchup=False, tags=["learn"])

with DAG(
    dag_id="structured_etl",
    params={                                                   # 실행 입력의 스키마. UI 폼과 conf 검증에 쓰인다
        "n": Param(5, type="integer", minimum=1, maximum=100, description="만들 행 수"),
        "label": Param("daily", enum=["daily", "weekly"]),
    },
    default_args={"retries": 3, "retry_delay": timedelta(seconds=1)},   # 모든 태스크의 기본값
    doc_md="""### structured_etl
extract → transform(clean → enrich) → load. TaskGroup 과 Param 실습.""",
    **COMMON,
):

    @task_group
    def extract():
        """그룹 안의 task_id 는 'extract.fetch' 처럼 그룹 이름이 접두사로 붙는다."""

        @task
        def fetch() -> list[int]:
            n = get_current_context()["params"]["n"]           # 검증을 통과한 값
            return list(range(n))

        @task
        def validate(rows: list[int]) -> list[int]:
            assert rows, "empty"
            return rows

        return validate(fetch())                               # 그룹의 반환값 = 다음 그룹/태스크의 입력

    @task_group
    def transform(rows: list[int]):

        @task(retries=0)                                       # default_args 를 태스크에서 덮어쓴다
        def clean(rows: list[int]) -> list[int]:
            return [r for r in rows if r >= 0]

        @task_group
        def enrich(rows: list[int]):                           # 그룹 안의 그룹: 'transform.enrich.lookup'

            @task
            def lookup(rows: list[int]) -> list[int]:
                label = get_current_context()["params"]["label"]
                factor = 10 if label == "daily" else 70
                return [r * factor for r in rows]

            return lookup(rows)

        return enrich(clean(rows))

    @task
    def load(rows: list[int]) -> int:
        return sum(rows)

    load(transform(extract()))


with DAG(dag_id="dependency_helpers", **COMMON):

    def t(name):
        @task(task_id=name)
        def _f():
            return name
        return _f()

    t1, t2, t3, t4, t5, t6, t7 = (t(f"t{i}") for i in range(1, 8))
    chain(t1, [t2, t3], t4)                 # t1 >> [t2, t3] >> t4
    cross_downstream([t4, t5], [t6, t7])    # t4 >> t6, t4 >> t7, t5 >> t6, t5 >> t7
