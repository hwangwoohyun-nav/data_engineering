# 11. Deferrable 연산자와 triggerer

**한 줄 요약**: deferrable 연산자는 "기다리기" 를 워커가 아니라 **triggerer**(asyncio 이벤트 루프 하나로 수천 개를 기다리는 프로세스)에 맡긴다. TI 는 `deferred` 상태가 되어 pool 슬롯과 워커를 반환하고, 이벤트가 오면 워커가 다시 받아 `next_method` 부터 이어서 실행한다. 04장 "센서 100개가 3시간씩 기다리면?" 의 답이다.

## 핵심 개념
- **흐름**: `execute()` 안에서 `self.defer(trigger=FileTrigger(...), method_name="execute_complete")` → TI 가 `deferred`, `trigger` 테이블에 (classpath, kwargs) 한 줄 → triggerer 가 집어가(`triggerer_id`) 비동기로 기다림 → `TriggerEvent` → 스케줄러가 TI 를 다시 큐잉 → 워커가 `execute_complete(context, event)` 실행.
- **Trigger**: `BaseTrigger` 를 상속한 작은 클래스. `serialize()` 로 (classpath, kwargs) 가 되고 `run()` 은 async generator 로 `TriggerEvent` 를 yield 한다. triggerer 가 import 할 수 있는 경로에 있어야 한다 (provider 모듈이나 plugins).
- **deferrable=True**: 표준 provider 의 FileSensor, TimeDeltaSensor, DateTimeSensor, ExternalTaskSensor 등 대부분이 받는다. `[operators] default_deferrable=True` 로 전역 기본값도 된다. `start_from_trigger=True` 면 워커를 거치지 않고 바로 triggerer 에서 시작.
- **pool 과의 관계**: `deferred` TI 는 기본적으로 pool 슬롯을 **차지하지 않는다**. pool 의 `include_deferred=True` 로 세게 하면 센다 (외부 자원 제한이 "대기 중 연결" 까지 포함할 때).
- **poke 모드와 비교**: poke 는 워커 프로세스가 `sleep` 하며 슬롯을 쥔다. reschedule 모드(04장) 는 슬롯은 놓지만 매번 워커를 다시 띄운다. deferrable 은 슬롯도 놓고 워커도 안 쓴다.
- **triggerer 용량**: `airflow triggerer --capacity 1000`(기본). 비동기 I/O 라 수천 개를 한 프로세스가 감당한다. 단, trigger 코드가 동기(블로킹) I/O 를 하면 루프 전체가 멈춘다.

## 실습 순서
```bash
cd airflow
uv run pytest tests/test_11_deferrable.py -v        # 스택(+triggerer) 을 스스로 띄움, 약 50초
# 손으로 보려면 (09장 포트 설정 그대로):
uv run airflow pools set learn_defer 1 learn; uv run airflow pools set learn_block 1 learn
uv run airflow connections add fs_default --conn-type fs --conn-extra '{"path": "/"}'
uv run airflow standalone                           # triggerer 포함
# UI: deferrable_sensor 를 conf {"file": "/tmp/never"} 로 trigger → wait_file 이 보라색(deferred), quick 은 바로 success
#     Browse → Triggers 에 FileTrigger 한 줄. Admin → Pools 의 learn_defer: deferred 1, open 1
#     blocking_sensor 는 wait_file 이 running(연두색) 이고 quick 이 scheduled 로 멈춰 있다
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) 비교 실험에서 두 DAG 가 같은 1슬롯 풀을 쓰면 안 된다.** 처음엔 둘 다 `learn_serial` 을 썼더니 blocking 센서가 슬롯을 쥐고 있어 deferrable 쪽 quick 도 못 돌았다. "deferred 가 슬롯을 놓는다" 를 보려면 풀을 분리해야 한다.
- triggerer 가 없으면 deferrable 태스크는 `deferred` 에서 영원히 멈춘다. 09장 스택에 `airflow triggerer` 를 더해야 한다 (`standalone` 은 포함).
- FileSensor 는 deferrable 이어도 `fs_default` Connection 이 필요하다 (04장과 같음). 스케줄러 스택에서는 `dag.test(conn_file_path=)` 가 없으니 CLI 로 등록한다.
- `deferred` 동안 TI 의 `start_date` 는 처음 워커에서 시작한 시각 그대로이고 `end_date` 는 이어서 실행이 끝난 시각이다. duration 이 길어 보여도 워커를 쓴 시간은 아니다.
- deferrable 센서의 `timeout` 은 trigger 의 기다림에도 적용된다 (`execute_complete` 에서 timeout 이면 `AirflowSensorTimeout`). `poke_interval` 은 trigger 의 비동기 폴링 간격이 된다.
- trigger 는 **직렬화되어 다른 프로세스에서 실행** 된다. 센서 인스턴스의 상태(self.xxx)는 `serialize()` 에 넣은 kwargs 만 넘어간다.

## 오해 → 실제 (테스트로 확인)
- **오해**: deferrable 은 "비동기 센서" 라서 빠를 뿐, 자원 사용은 같다.
  **실제**: 기다리는 동안 pool 이 `running 0, deferred 1, open 1` 로 슬롯이 비어 같은 풀의 다른 태스크가 바로 돌았다. 일반 센서는 `running 1, open 0` 으로 quick 이 센서가 끝날 때까지 `scheduled` 에 멈췄다. (`test_deferred_sensor_releases_its_pool_slot_so_the_other_task_runs`, `test_blocking_sensor_holds_the_slot_until_it_finishes`)
- **오해**: deferred 는 TI 의 상태일 뿐 DB 에 별도 기록은 없다.
  **실제**: `trigger` 테이블에 `FileTrigger` 와 kwargs(filepath, poke_interval …) 가 한 줄 생기고 `triggerer_id` 가 배정되며, TI 에는 `next_method="execute_complete"` 와 `trigger_id` 가 적힌다. 일반 센서는 둘 다 None. (`test_deferral_is_recorded_as_a_trigger_row_and_a_resume_method`)
- **오해**: 이벤트가 오면 triggerer 가 나머지를 실행한다.
  **실제**: triggerer 는 이벤트만 낸다. `execute_complete` 와 downstream `after` 는 워커에서 돌았고, 끝나면 deferred/trigger 가 모두 정리된다. (`test_both_finish_successfully_after_the_file_appears`)

## 스스로 답해볼 질문
1. 외부 API 가 "동시 연결 5개" 를 제한하고 센서가 연결을 연 채 기다린다면 pool 의 `include_deferred` 는 어떻게 두어야 하나?
2. 직접 Trigger 를 쓸 때 `run()` 안에서 `requests.get()` 을 호출하면 무슨 일이 생기나? 어떻게 고치나?
3. triggerer 프로세스가 죽으면 deferred 중이던 TI 들은 어떻게 되나? (triggerer_id 재배정, `[triggerer] job_heartbeat_sec`)

## 대응 테스트
- [tests/test_11_deferrable.py](../tests/test_11_deferrable.py) · DAG: [dags/11_deferrable.py](../dags/11_deferrable.py) · 스택 기동: [tests/conftest.py](../tests/conftest.py) `start_airflow_stack`

## 참고
- Deferrable Operators & Triggers: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/deferring.html
- Trigger 작성 (BaseTrigger, serialize, run): https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/deferring.html#writing-triggers
- Pools 와 deferred (include_deferred): https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/pools.html#using-pools-with-deferred-tasks
- triggerer CLI: https://airflow.apache.org/docs/apache-airflow/stable/cli-and-env-variables-ref.html#triggerer
- FileSensor (deferrable): https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/sensors/file.html
