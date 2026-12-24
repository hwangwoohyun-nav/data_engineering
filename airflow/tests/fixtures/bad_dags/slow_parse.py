"""나쁜 예 1: 최상위(파싱 시점) 코드. dag-processor 가 이 파일을 읽을 때마다 1.5초를 쓴다 (기본 30초마다)."""
import time

import pendulum

from airflow.sdk import DAG, task

time.sleep(1.5)                                             # 실제로는 DB 조회, API 호출, 큰 파일 읽기 등

with DAG(dag_id="slow_parse", start_date=pendulum.datetime(2026, 1, 1, tz="UTC"), schedule=None, catchup=False, tags=["bad"]):
    @task
    def noop():
        return 1
    noop()
