# 06. Schedule — cron 으로 run 요청하기

**한 줄 요약**: 스케줄은 "cron 시각마다 평가 함수를 돌려 `RunRequest`(또는 `SkipReason`) 를 내는 정의" 이고, 실제로 run 을 만드는 것은 **daemon**(11장) 이다. `ScheduleDefinition(target=, cron_schedule=)` 로 asset 선택이나 job 을 바로 걸고, `@schedule` 로 실행 시각에 따라 config/태그/건너뛰기를 결정하며, 파티션 job 은 `build_schedule_from_partitioned_job` 이 cron 과 "방금 닫힌 파티션" 요청을 만들어 준다.

## 핵심 개념

### 정의
- `ScheduleDefinition(name, cron_schedule, target=[assets] | job | "*" | AssetSelection, execution_timezone="Asia/Seoul", tags, default_status)`. `target` 이 asset 선택이면 job 이 자동 생성된다(`__anonymous_asset_job_<schedule>`). `job=` 만 주면 이름은 `<job>_schedule`.
- `cron_schedule` 은 5 필드 cron 또는 `@daily/@hourly/@monthly`, 리스트도 된다. 잘못된 cron/timezone 은 **정의 시점** `DagsterInvalidDefinitionError`. timezone 을 안 주면 UTC.
- `default_status=DefaultScheduleStatus.RUNNING` 이면 코드 로드만으로 켜진다 (기본 STOPPED: UI/CLI 에서 켜야 한다). `should_execute=lambda ctx: bool` 로 조건 건너뛰기.
- `@schedule(target=, cron_schedule=)` 평가 함수: `context.scheduled_execution_time` 으로 `RunRequest(run_key, run_config=RunConfig({...}), tags, partition_key)` 또는 `SkipReason`. 여러 run 은 `yield`. `context.log` 는 tick 로그(UI tick 기록). 리소스는 03장처럼 파라미터 타입 주석으로.

### 파티션 스케줄
- `build_schedule_from_partitioned_job(job, hour_of_day=, minute_of_hour=, name=)`: asset job 이면 `UnresolvedPartitionedAssetScheduleDefinition` 이라 **`Definitions` 안에서 해석된 뒤** 에야 cron 이 보인다 (`repository_def.get_schedule_def(name)`). op job(`@daily_partitioned_config`) 은 바로 `ScheduleDefinition`.
- cron 은 파티션 정의에서 온다: `DailyPartitionsDefinition(timezone="Asia/Seoul", hour_offset=6)` → `0 6 * * *` + `Asia/Seoul`, `Hourly(minute_offset=15)` → `15 * * * *`. `hour_of_day=8, minute_of_hour=30` 으로 늦출 수 있다.
- 평가 결과는 **방금 닫힌 파티션** 하나 (`partition_key`, `run_key`, 태그 `dagster/partition`). 첫 창이 안 닫혔으면 `The job's PartitionsDefinition has no partitions` 로 skip, `end_date` 를 지나면 마지막 파티션을 매번 다시 요청한다(끝난 파티션엔 end 를 두지 말라는 뜻).
- `DailyPartitionsDefinition(end_date="2026-12-23", hour_offset=6)` 의 키는 `12-20, 12-21` 뿐이다 — `12-22` 창(12-22 06:00 → 12-23 06:00) 이 end_date(12-23 00:00) 를 넘기 때문.

### 테스트 방법
- 함수 직접 호출: `schedule_fn(build_schedule_context(scheduled_execution_time=...), resource=...)` → `RunRequest`/`SkipReason`. `validate_run_config(job_def, rr.run_config)` 로 config 검증.
- tick 통째로: `schedule_def.evaluate_tick(build_schedule_context(instance=, scheduled_execution_time=, repository_def=, resources=))` → `.run_requests`/`.skip_message`. **리소스는 `resources=` 로 직접 준다** (repository_def 의 리소스를 자동으로 쓰지 않는다; 없으면 `Resource with key ... required by schedule ... was not provided`).
- 낸 요청을 실행: `job_def.execute_in_process(run_config=rr.run_config, tags=rr.tags, partition_key=rr.partition_key)`.
- 다음 tick 시각 계산: `dagster._utils.schedules.cron_string_iterator(start_ts, cron, tz)` (내부 API).

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| DAG 의 `schedule` + `catchup` (지나간 창을 자동 보충) | 스케줄은 **tick 시각에만** 평가. 밀린 창은 backfill 로 (daemon 이 꺼져 있던 동안의 tick 은 최대 1 개만 따라잡는다) |
| `data_interval_start/end` 템플릿 | `context.scheduled_execution_time` + 파티션 키 (`build_schedule_from_partitioned_job` 이 직전 창을 고른다) |
| `start_date` 필수, `schedule_interval` 과 실행 시각의 혼동 | cron 은 "평가 시각", 데이터 창은 파티션이 따로 정의 |
| 한 DAG = 한 스케줄 | 한 asset/job 에 스케줄 여러 개, 한 스케줄이 run 여러 개 |

## 헷갈렸던 점 / 함정
- `@schedule` 의 `context.scheduled_execution_time` 은 `build_schedule_context` 에 준 값 그대로(naive 면 naive). 실제 daemon 은 `execution_timezone` 의 aware datetime 을 준다.
- `dg list defs` 에 스케줄이 안 보이면 `@definitions` 함수가 같은 모듈에 있어 최상위 객체가 무시되는 경우다 (00장).

## 오해 → 실제
- **오해**: `evaluate_tick(build_schedule_context(repository_def=defs_with_resources))` 면 `Definitions.resources` 를 스케줄 함수에 넣어 준다.
  **실제**: `resources=` 를 따로 줘야 한다 (`test_evaluate_tick_resolves_resources_and_the_run_request_executes`).
- **오해**: `build_schedule_from_partitioned_job(asset_job)` 결과에 바로 `cron_schedule` 이 있다.
  **실제**: 미해석 객체라 속성이 없고, `Definitions` 로 해석해야 한다 (`test_partitioned_schedule_takes_cron_and_timezone_from_the_partitions_...`).
- **오해**: 파티션 `end_date` 를 지난 tick 은 skip 된다.
  **실제**: 마지막 파티션을 계속 요청한다 (같은 테스트).
- **오해**: `DailyPartitionsDefinition(start 12-20, end 12-23, hour_offset=6)` 의 키는 12-20~12-22 세 개.
  **실제**: `hour_offset` 만큼 밀린 마지막 창이 end_date 를 넘어 두 개 (같은 테스트).

## 대응 테스트
- [tests/test_06_schedules.py](../tests/test_06_schedules.py) — 정의: [src/learn_dagster/defs/06_schedules/](../src/learn_dagster/defs/06_schedules/)

## 참고
- 스케줄: https://docs.dagster.io/guides/automate/schedules , 정의: https://docs.dagster.io/guides/automate/schedules/defining-schedules
- timezone/DST: https://docs.dagster.io/guides/automate/schedules/customizing-execution-timezone
- 테스트: https://docs.dagster.io/guides/automate/schedules/testing-schedules , 리소스: https://docs.dagster.io/guides/automate/schedules/using-resources-in-schedules
- API: https://docs.dagster.io/api/dagster/schedules-sensors
