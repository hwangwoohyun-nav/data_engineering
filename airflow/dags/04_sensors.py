"""04. Sensor: 조건이 참이 될 때까지 기다리는 태스크. 파일 도착, 다른 DAG 완료 같은 '외부 의존성' 을 표현한다.
흔적 파일은 dag_run.conf["state_dir"] 아래에 쓴다."""
from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import DAG, get_current_context, task
from airflow.sdk.bases.sensor import PokeReturnValue

START = pendulum.datetime(2026, 1, 1, tz="UTC")
COMMON = dict(start_date=START, schedule=None, catchup=False, tags=["learn"])


def state_dir() -> Path:
    return Path(get_current_context()["dag_run"].conf["state_dir"])


def count_poke(name: str) -> int:
    f = state_dir() / f"{name}.pokes"
    n = int(f.read_text()) + 1 if f.exists() else 1
    f.write_text(str(n))
    return n


# 1) poke 모드: 같은 프로세스 안에서 poke_interval 마다 조건을 다시 본다. 참이 되면 XCom 으로 값을 넘길 수 있다.
with DAG(dag_id="wait_for_file", **COMMON):

    @task.sensor(poke_interval=1, timeout=30)
    def file_ready() -> PokeReturnValue:
        count_poke("file_ready")
        flag = state_dir() / "ready.flag"
        if not flag.exists():
            return PokeReturnValue(is_done=False)
        return PokeReturnValue(is_done=True, xcom_value=flag.read_text().strip())

    @task
    def consume(content: str) -> str:
        (state_dir() / "consumed.txt").write_text(content)
        return content

    consume(file_ready())


# 2) timeout: soft_fail=True 면 skipped, 아니면 failed (AirflowSensorTimeout). 둘 다 retries 로 되살아나지 않는다.
with DAG(dag_id="sensor_soft_fail", **COMMON):

    @task.sensor(poke_interval=1, timeout=3, soft_fail=True)
    def never_soft() -> bool:
        count_poke("never_soft")
        return False

    @task
    def after_soft():
        (state_dir() / "after_soft.txt").write_text("ran")

    never_soft() >> after_soft()


with DAG(dag_id="sensor_hard_fail", **COMMON):

    @task.sensor(poke_interval=1, timeout=3, retries=2, retry_delay=timedelta(seconds=1))
    def never_hard() -> bool:
        count_poke("never_hard")
        return False

    never_hard()


# 3) reschedule 모드: poke 사이에 워커 슬롯을 놓아 준다 (긴 대기용). 각 poke 가 별도 실행이라 try_number 는 그대로.
with DAG(dag_id="sensor_reschedule", **COMMON):

    @task.sensor(poke_interval=1, timeout=30, mode="reschedule")
    def ready_on_third_poke() -> bool:
        return count_poke("ready_on_third_poke") >= 3

    ready_on_third_poke()


# 4) provider 의 FileSensor: filepath 는 템플릿이라 conf 를 바로 쓸 수 있다. fs_conn_id 기본 'fs_default' 연결이 필요.
with DAG(dag_id="file_sensor", **COMMON):
    FileSensor(task_id="wait_csv", filepath="{{ dag_run.conf['state_dir'] }}/data.csv", poke_interval=1, timeout=30)


# 5) 다른 DAG 의 태스크 완료를 기다린다 (같은 logical_date 기준).
with DAG(dag_id="producer", **COMMON):

    @task
    def done():
        return "produced"

    done()


with DAG(dag_id="consumer", **COMMON):
    wait = ExternalTaskSensor(task_id="wait_producer", external_dag_id="producer", external_task_id="done",
                              poke_interval=1, timeout=5, retries=0)

    @task
    def use():
        (state_dir() / "used.txt").write_text("ok")

    wait >> use()
