"""11. deferrable: 기다리는 동안 워커 슬롯을 놓는다. 센서가 자신을 trigger 로 바꿔 triggerer(asyncio 루프)에 맡기고,
TI 는 deferred 상태가 되어 pool 슬롯을 반환한다. 이벤트가 오면 워커가 다시 받아 이어서 실행한다."""
import pendulum

from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import DAG, task

START = pendulum.datetime(2026, 1, 1, tz="UTC")
COMMON = dict(start_date=START, schedule=None, catchup=False, tags=["learn"])


def build(dag_id: str, deferrable: bool, pool: str):
    """pool 은 slots=1: 센서와 quick 이 슬롯 하나를 다툰다. DAG 마다 다른 풀을 써야 둘을 비교할 수 있다."""
    POOL = pool
    with DAG(dag_id=dag_id, **COMMON) as dag:
        wait = FileSensor(task_id="wait_file", filepath="{{ dag_run.conf['file'] }}", poke_interval=2, timeout=120,
                          pool=POOL, deferrable=deferrable)   # 같은 FileSensor, 플래그 하나 차이

        @task(pool=POOL)
        def quick() -> str:
            return "done"

        @task
        def after(_) -> str:
            return "file arrived"

        quick()
        after(wait.output)
    return dag


deferrable_sensor = build("deferrable_sensor", deferrable=True, pool="learn_defer")
blocking_sensor = build("blocking_sensor", deferrable=False, pool="learn_block")
