"""01. 가장 작은 DAG: extract -> transform -> load. TaskFlow API(@task)로 쓰면 반환값이 XCom 으로 다음 태스크에 전달된다."""
import pendulum

from airflow.sdk import DAG, task

with DAG(
    dag_id="hello",
    schedule=None,                                    # 수동/테스트 실행만
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["learn"],
) as dag:

    @task
    def extract() -> list[int]:
        return [1, 2, 3]

    @task
    def transform(numbers: list[int]) -> int:
        return sum(numbers)

    @task
    def load(total: int) -> None:
        print(f"total={total}")

    load(transform(extract()))                        # 함수 호출 = 의존성 선언
