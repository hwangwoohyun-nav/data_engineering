# 07. Sensor — 이벤트에 반응하기

**한 줄 요약**: 센서는 daemon 이 **주기적으로(기본 30초) 평가 함수를 호출** 해 외부 상태(파일, API) 나 내부 이벤트(materialization, run 상태) 를 보고 `RunRequest` 를 내는 정의다. 상태는 문자열 **cursor** 로, 중복은 **run_key** 로 막고, `SensorResult` 로 run 요청·cursor·동적 파티션 추가·관찰 이벤트를 한 번에 돌려준다.

## 핵심 개념

### `@sensor` (폴링)
- `@sensor(target=job | [assets], minimum_interval_seconds=30, default_status=STOPPED)`. 함수는 `RunRequest`/`SkipReason` 을 `return`/`yield` 하거나 `SensorResult(run_requests=, cursor=, dynamic_partitions_requests=, asset_events=, skip_reason=)` 를 돌려준다. `None` 을 돌려주면 "empty result" skip.
- **cursor**: `context.cursor`(str|None) 를 읽고 `context.update_cursor(str)` 로 갱신. daemon 이 tick 마다 저장한다. 파일 mtime, API 페이지 토큰, 이벤트 id 등.
- **run_key**: 같은 센서에서 같은 run_key 의 요청은 daemon 이 **무시** 한다(run 이 이미 있으면). 파일명+mtime 처럼 "이 요청의 정체성" 으로 짓는다. cursor 를 리셋해도 run_key 가 같으면 run 이 안 뜬다.
- 여러 job: `@sensor(jobs=[a, b])` 면 `RunRequest(job_name=...)` 필수 (없으면 `did not specify job_name`). `target` 없이 정의는 되지만 `job_name` 을 물으면 `No job was provided` — 알림 전용 센서는 RunRequest 를 안 내면 된다.
- 리소스는 파라미터 타입 주석으로 (03장). 테스트에서는 `sensor_fn(build_sensor_context(cursor=), res=...)` 로 직접 호출하거나 `evaluate_tick(build_sensor_context(instance=, repository_def=, cursor=, resources=))` → `.run_requests/.cursor/.skip_message` (06장과 같이 `resources=` 는 직접 준다). tick 이 낸 요청엔 `dagster/sensor_name` 태그가 붙고, run config 의 **검증은 run 생성 때** 라 tick 에선 통과한다.

### 이벤트 센서
- `@asset_sensor(asset_key=, job=)` 함수 `(context, asset_event: EventLogEntry)`: 새 materialization **하나마다** 호출. cursor 는 이벤트 storage id 라 같은 이벤트를 다시 보지 않는다. `asset_event.run_id`, `.dagster_event.event_specific_data.materialization.metadata/partition`.
- `@multi_asset_sensor(monitored_assets=[...], job=)`: `context.latest_materialization_records_by_key()` 로 cursor 이후의 최신 이벤트를 asset 별로 보고, 조건이 맞으면 `context.advance_all_cursors()` — 부르지 않으면 다음 tick 에 같은 이벤트가 또 보인다. 호출 뒤엔 **모든** asset 이 다시 새로워야 한다.
- `@run_status_sensor(run_status=DagsterRunStatus.SUCCESS, monitored_jobs=[...], request_job=...)` / `@run_failure_sensor(monitored_jobs=)`: `context.dagster_run`, `context.failure_event`, `context.get_step_failure_events()`. **첫 tick 은 cursor 초기화만** 하고 그 이후의 run 만 본다. `monitored_jobs` 를 비우면 코드 위치의 모든 run (자기 `request_job` 의 run 도 포함 → 무한 루프 방지 조건 필요). `materialize()` 의 run 은 `__ephemeral_asset_job__` 이라 job 이름 필터에 안 걸린다. 테스트는 `build_run_status_sensor_context(sensor_name, dagster_instance, dagster_run, dagster_event).for_run_failure()` 로 직접 호출. 실패 이벤트 값은 옛 이름 `PIPELINE_FAILURE`.

### 동적 파티션 + 센서
- `SensorResult(run_requests=[RunRequest(partition_key=k)], dynamic_partitions_requests=[dyn.build_add_request(keys)])`. daemon 은 **파티션 추가를 먼저 적용** 하고 run 을 만든다. `evaluate_tick` 은 적용 없이 요청의 파티션 키부터 검증하므로 테스트에선 함수를 직접 호출해 `SensorResult` 를 받고 `instance.add_dynamic_partitions` 를 손으로 적용한다.

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| Sensor operator (태스크 슬롯을 점유, poke/reschedule) | 센서는 daemon 프로세스에서 돌고 run 을 만들 뿐, 워커를 점유하지 않는다 |
| `ExternalTaskSensor` / Dataset 트리거 | `asset_sensor`/`multi_asset_sensor`, 또는 08장 선언적 자동화 |
| `on_failure_callback`, SLA miss callback | `run_failure_sensor`/`run_status_sensor` (코드 위치 전체 대상 가능) |
| 상태는 XCom/Variable 에 직접 | cursor (센서마다 문자열 하나, daemon 이 관리) |
| 중복 방지는 직접 | run_key |

## 헷갈렸던 점 / 함정
- 리소스를 넘겨 직접 호출하면 센서는 **context 복사본** 에서 돌아 `ctx.cursor` 가 원본에 반영되지 않는다. 리소스 없이 호출하면 반영된다. cursor 를 확인하려면 `evaluate_tick(...).cursor`.
- `dg.SensorType` 은 공개 API 가 아니다. `sensor.sensor_type.value`(`STANDARD/ASSET/RUN_STATUS/AUTO_MATERIALIZE`) 로 본다.

## 오해 → 실제
- **오해**: run status 센서는 켜기 전의 성공 run 도 첫 tick 에서 처리한다.
  **실제**: 첫 tick 은 cursor 만 잡고(`Initiating ...`) 그 뒤의 run 만 본다 (`test_run_status_sensor_starts_from_its_first_tick_and_sees_only_later_runs`).
- **오해**: `SensorResult.dynamic_partitions_requests` 는 `evaluate_tick` 안에서 적용된다.
  **실제**: daemon 만 적용한다. `evaluate_tick` 은 없는 파티션 키로 실패 (`test_sensor_result_can_add_dynamic_partitions_and_request_their_runs`).
- **오해**: `RunRequest.job_name` 에 센서의 target job 이름이 채워진다.
  **실제**: `None` 이고 job 은 센서 정의가 정한다 (`test_asset_sensor_fires_once_per_new_materialization`).
- **오해**: 잘못된 `run_config` 를 낸 RunRequest 는 tick 에서 바로 실패한다.
  **실제**: tick 은 통과하고 run 생성 때 검증된다 (`test_evaluate_tick_returns_requests_cursor_and_skip`).

## 대응 테스트
- [tests/test_07_sensors.py](../tests/test_07_sensors.py) — 정의: [src/learn_dagster/defs/07_sensors/](../src/learn_dagster/defs/07_sensors/)

## 참고
- 센서: https://docs.dagster.io/guides/automate/sensors , 테스트: https://docs.dagster.io/guides/automate/sensors/testing-sensors
- run status 센서: https://docs.dagster.io/guides/automate/sensors/run-status-sensors , 리소스: https://docs.dagster.io/guides/automate/sensors/using-resources-in-sensors
- 동적 파티션: https://docs.dagster.io/guides/build/partitions-and-backfills/partitioning-assets#partitions-with-dynamic-categories
- API: https://docs.dagster.io/api/dagster/schedules-sensors
