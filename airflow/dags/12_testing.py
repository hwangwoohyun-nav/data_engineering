"""12. 테스트하기 좋은 DAG: 태스크 함수는 순수하게, 느린 바깥 의존성은 이름(Variable/Connection)으로만 참조한다.
CI 에서는 (1) 파싱 검사 (2) 함수 단위 테스트 (3) mark_success_pattern 으로 느린 태스크를 건너뛴 dag.test() 를 돌린다."""
import time

import pendulum

from airflow.sdk import DAG, Variable, task

START = pendulum.datetime(2026, 1, 1, tz="UTC")

with DAG(dag_id="ci_demo", start_date=START, schedule=None, catchup=False, tags=["learn"]):

    @task
    def slow_fetch() -> list[dict]:
        time.sleep(10)                                      # 외부 API 라고 치자. CI 에서는 건너뛴다
        return [{"name": " Alice ", "score": "10"}, {"name": "bob", "score": "7"}]

    @task
    def normalize(rows: list[dict]) -> list[dict]:
        """순수 함수: Airflow 없이 그냥 호출해서 테스트한다."""
        return sorted(({"name": r["name"].strip().title(), "score": int(r["score"])} for r in rows), key=lambda r: -r["score"])

    @task(trigger_rule="all_done")
    def summarize() -> str:
        label = Variable.get("learn_ci_label", default="prod")   # 환경별 설정은 Variable 로, 테스트에서는 파일로 주입
        return f"{label}:ok"

    normalize(slow_fetch()) >> summarize()
