# 04. Sensor 와 외부 의존성

**한 줄 요약**: Sensor 는 "조건이 참이 될 때까지 기다리는 태스크" 다. 파일 도착(`FileSensor`), 다른 DAG 의 완료(`ExternalTaskSensor`), 임의 조건(`@task.sensor`)을 표현하고, `timeout`/`soft_fail`/`mode` 로 "얼마나, 어떻게 기다릴지" 를 정한다.

## 핵심 개념
- **poke**: `poke_interval` 초마다 조건 함수를 호출. `True`(또는 `PokeReturnValue(is_done=True)`)면 success. `PokeReturnValue(xcom_value=...)` 로 기다리던 값을 downstream 에 넘길 수 있다.
- **timeout**: 이 시간 안에 참이 안 되면 `AirflowSensorTimeout`. `soft_fail=True` 면 failed 대신 **skipped** (downstream 도 기본 규칙이면 skipped, DagRun 은 success).
  **timeout 은 재시도하지 않는다.** `retries` 를 줘도 `try_number == 1` 에서 끝난다. 재시도되는 건 poke 함수가 예외를 던졌을 때다.
- **mode**
  - `poke`(기본): 태스크가 워커 슬롯을 잡은 채 sleep 하며 기다린다. 짧은 대기용.
  - `reschedule`: poke 뒤 슬롯을 놓고 `up_for_reschedule` 로 빠졌다가 `poke_interval` 뒤 다시 스케줄된다. 긴 대기(수십 분~시간)용. 각 poke 가 별도 실행이지만 **try_number 는 그대로**.
- **FileSensor** (`airflow.providers.standard.sensors.filesystem`): `filepath` 는 템플릿. `fs_conn_id`(기본 `fs_default`) **Connection 이 있어야** 한다. 없으면 `The conn_id 'fs_default' isn't defined` 로 즉시 실패.
- **Connection**: 외부 시스템 접속 정보의 이름표. 메타데이터 DB/환경변수/Secrets backend 에서 온다. `dag.test(conn_file_path="conns.yaml")` 로 테스트용 연결을 주입할 수 있다 (`conn_id: {conn_type, host, extra ...}` 형식).
- **ExternalTaskSensor**: `external_dag_id`/`external_task_id` 의 TaskInstance 가 **같은 logical_date** 에서 success 인지 메타데이터 DB 에서 확인한다. 다른 스케줄이면 `execution_delta`/`execution_date_fn` 으로 맞춘다. 상대 DAG 가 아직 안 돌았으면 timeout 까지 기다린다.
- 3.x 에서 "다른 DAG 가 데이터를 만들면 실행" 은 Sensor 보다 **Asset**(데이터 기반 스케줄, 다음 장)이 더 맞다. Sensor 는 폴링, Asset 은 이벤트.

## 실습 순서
```bash
cd airflow
uv run pytest tests/test_04_sensors.py -v

# UI 로 ExternalTaskSensor 관찰: consumer 를 먼저 trigger 하면 기다리고, producer 를 같은 logical date 로 돌리면 풀린다
AIRFLOW_HOME=$PWD/.airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags uv run airflow standalone
# FileSensor 용 연결 만들기: uv run airflow connections add fs_default --conn-type fs --conn-extra '{"path": "/"}'
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) 프로세스의 첫 `dag.test()` 는 2~3초 준비 시간이 있다.** "2.5초 뒤 파일 생성" 타이머로 센서를 깨우려 했더니 첫 poke 가 파일을 바로 봐서 poke 1회로 끝났다. 테스트는 시간이 아니라 **poke 횟수** 를 보고 파일을 만든다 (`after_n_pokes`).
- `fs_default` 같은 기본 연결은 `airflow db migrate` 가 만들어 주지 않는다 (`airflow connections create-default-connections` 가 따로 있다). 테스트는 `conn_file_path` 로 주입한다.
- **메타데이터 DB(`.airflow/airflow.db`)는 pytest 세션 사이에 남는다.** ExternalTaskSensor 테스트에서 고정 logical_date 를 쓰면 지난 세션의 producer run 때문에 "아직 안 돌았을 때" 케이스가 성공해 버린다. 매번 `pendulum.now()` 기반 logical_date 를 쓴다.
- `dag.test()` 는 태스크를 한 프로세스에서 순서대로 돌리므로 "센서와 그것을 깨우는 태스크" 를 같은 DAG 안에 병렬로 둘 수 없다. 깨우는 쪽은 테스트의 스레드가 맡는다.
- poke 모드 센서를 많이 두면 워커 슬롯이 전부 "기다리는 중" 으로 찬다. 긴 대기는 `mode="reschedule"` 또는 deferrable 센서.

## 오해 → 실제 (테스트로 확인)
- **오해**: 센서 timeout 도 `retries` 만큼 재시도된다.
  **실제**: `AirflowSensorTimeout` 은 재시도 없이 failed (`try_number 1`, `max_tries 2`). (`test_hard_timeout_fails_the_sensor_without_using_retries`)
- **오해**: `soft_fail=True` 면 센서만 skipped 되고 downstream 은 돈다.
  **실제**: 기본 trigger_rule 의 downstream 도 같이 skipped (03장 전파 규칙). 돌게 하려면 `none_failed`. (`test_soft_fail_timeout_skips_the_sensor_and_its_downstream`)
- **오해**: reschedule 모드의 poke 는 각각 재시도라 `try_number` 가 오른다.
  **실제**: 3번 poke 해도 `try_number == 1`. 재시도가 아니라 재스케줄이다. (`test_reschedule_mode_pokes_in_separate_runs_but_keeps_try_number`)
- **오해**: FileSensor 는 로컬 파일만 보니 설정 없이 된다.
  **실제**: Connection(`fs_default`)이 없으면 poke 도 못 하고 실패. 연결을 주입하면 통과. (`test_file_sensor_needs_a_connection_which_dag_test_can_inject`)
- **오해**: ExternalTaskSensor 는 "그 DAG 가 언젠가 성공했는지" 를 본다.
  **실제**: 같은 logical_date 의 run 을 본다. producer 를 다른 날짜로 돌리면 계속 기다린다. (`test_external_task_sensor_waits_for_the_other_dag_at_the_same_logical_date`)

## 스스로 답해볼 질문
1. 매일 03:00 에 돌아 전날 파일을 기다리는 센서에 `timeout` 을 몇 시간으로 두고, 넘기면 skipped 와 failed 중 무엇이 맞나?
2. producer 가 `@daily` 00:00, consumer 가 `@daily` 06:00 이면 ExternalTaskSensor 의 `execution_delta` 는 얼마여야 하나? (CronTrigger 기준)
3. 센서 100개가 `mode="poke"` 로 3시간씩 기다리면 워커에 무슨 일이 생기나? reschedule 과 deferrable 은 각각 무엇을 해결하나?

## 대응 테스트
- [tests/test_04_sensors.py](../tests/test_04_sensors.py) · DAG: [dags/04_sensors.py](../dags/04_sensors.py)

## 참고
- Sensors: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/sensors.html
- @task.sensor / PokeReturnValue: https://airflow.apache.org/docs/apache-airflow/stable/howto/operator/python.html#pythonsensor
- FileSensor: https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/sensors/file.html
- ExternalTaskSensor: https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/sensors/external_task_sensor.html
- Connections: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/connections.html
- Deferrable operators: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/deferring.html
