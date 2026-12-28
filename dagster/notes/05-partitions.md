# 05. Partition 과 backfill

**한 줄 요약**: 파티션은 asset 을 **키(날짜/범주/조합/동적)** 로 쪼개 키마다 따로 materialize 하고 "어느 키가 채워졌는지" 를 인스턴스가 추적하는 장치다. 하류 파티션이 상류의 어느 파티션을 읽을지는 기본 규칙(같은 정의 → 같은 키, 시간-시간 → 겹치는 창) 또는 `PartitionMapping` 이 정하고, backfill 은 여러 키를 run 하나씩(기본) 또는 `BackfillPolicy.single_run` 으로 범위 한 run 에 채운다.

## 핵심 개념

### 파티션 정의
| 정의 | 키 | 비고 |
|---|---|---|
| `DailyPartitionsDefinition(start_date, end_date?, timezone?, hour_offset?, fmt?)` | `2026-12-21` | `end_date` 배타. 끝이 없으면 "끝난 창" 까지만 (오늘은 없음). `fmt="%Y%m%d"` 로 키 형식 변경. Hourly 는 `2026-12-20-01:00`, Weekly 는 일요일, Monthly 는 1 일 |
| `StaticPartitionsDefinition([...])` | 문자열 그대로 | 중복 금지. 공백/`-`/`/` 다 됨 |
| `MultiPartitionsDefinition({"date": daily, "region": static})` | `2026-12-21\|eu` | 차원 이름 **알파벳순** 으로 결합. `MultiPartitionKey({"date":..,"region":..})`, `context.partition_key.keys_by_dimension`. run 태그에 `dagster/partition/<차원>` 도 붙는다 |
| `DynamicPartitionsDefinition(name=)` | 인스턴스에 저장 | `instance.add_dynamic_partitions(name, keys)`/`delete_dynamic_partition`, 키 조회는 `get_partition_keys(dynamic_partitions_store=instance)`. 센서가 `build_add_request` 로 추가 (07장) |
- 조회 API: `get_partition_keys()`, `has_partition_key`, `get_last_partition_key`, `time_window_for_partition_key`, `get_partition_key_for_timestamp`, `get_partition_keys_in_range(PartitionKeyRange)`.

### materialize 와 저장
- `materialize(assets, partition_key="2026-12-21")` → run 태그 `dagster/partition`, context 의 `partition_key`/`partition_time_window`/`partition_key_range`/`partition_keys`. 기본 fs IO manager 는 `storage/<asset>/<partition key>` (multi 는 `<date>/<region>` 디렉터리) 에 키별 파일.
- 한 run 의 asset 들은 **같은 partitions_def** 여야 한다 (다르면 `Failed to resolve asset job`). `define_asset_job` 의 파티션은 선택에서 추론된다.
- 같은 키를 다시 materialize 하면 이벤트는 쌓이고(`get_event_records(..., asset_partitions=)`) 저장은 덮어쓴다. 채워진 키 집합은 `instance.get_materialized_partitions(key)`.
- 파티션 없는 run 에서 `context.partition_key` → `Cannot access partition_key for a non-partitioned run`, 없는 키 → `DagsterUnknownPartitionError`.

### 파티션 간 의존 (`PartitionMapping`)
- 같은 정의: 같은 키. 시간 ↔ 시간: 겹치는 창 (daily 는 hourly 24 개를 `dict[key, value]` 로 받는다). 상류 시간 범위가 하류 창을 못 덮으면 `depends on invalid partitions` 오류.
- 파티션 없는 하류 ← 파티션 상류: **모든** 파티션이 dict 로. 파티션 하류 ← 파티션 없는 상류: 그냥 값.
- 덮어쓰기: `AssetIn(partition_mapping=...)` 또는 `AssetDep(asset, partition_mapping=...)`. `TimeWindowPartitionMapping(start_offset=-1, end_offset=-1)` = 전날 (범위 밖이면 입력 `None`, 실패 아님, `context.asset_partition_keys_for_input` 은 `[]`), `LastPartitionMapping`(마지막 키 하나), `StaticPartitionMapping({"us": "america"})`, `MultiToSingleDimensionPartitionMapping(partition_dimension_name="date")`(multi 의 한 차원으로 묶어 dict), `AllPartitionMapping`, `IdentityPartitionMapping`.

### backfill 과 범위 run
- backfill = 여러 키에 run 을 내는 것. 기본은 **키마다 run 하나** (daemon 의 backfill 이 낸다, 11장). `BackfillPolicy.single_run()`/`multi_run(max_partitions_per_run=N)` 은 backfill 을 몇 개 run 으로 쪼갤지의 **정책** 이다.
- 범위 run 은 태그 `dagster/asset_partition_range_start`/`_end` 로 표현된다. 그 run 에서는 `partition_key` 대신 `partition_key_range`/`partition_keys`/`partition_time_window` 를 쓴다 (`partition_key` 는 오류). materialization 이벤트는 키마다 하나씩 난다.
- 기본 `PickledObjectFilesystemIOManager` 는 **여러 파티션에 걸친 출력을 저장하지 못한다** → 범위 asset 은 `-> None` 으로 직접 쓰거나 범위를 지원하는 IO manager(DB 계열) 를 쓴다.
- op job 파티션: `@daily_partitioned_config(start_date)` 가 키 → run config 함수이고 `@job(config=...)`. `execute_in_process(partition_key=)`, `get_run_config_for_partition_key`.

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| `data_interval_start/end` (DAG run 하나 = 시간 창 하나) | 파티션 키 (asset 마다 정의, 시간 외에 범주/조합/동적) |
| `catchup=True` + `airflow dags backfill` | UI/daemon backfill, `BackfillPolicy` |
| 창 간 의존은 `ExternalTaskSensor`/`execution_date_fn` | `PartitionMapping` (선언적, 그래프에 표시) |
| 파티션 상태 추적 없음 (DAG run 성공 여부만) | asset × 파티션 상태(materialized/missing/failed) 를 인스턴스가 관리 |

## 헷갈렸던 점 / 함정
- 입력 asset 은 `materialize()` 목록에 넣고 `selection=` 으로 실행 범위를 좁힌다. 목록에 없으면 `Input asset ... is not produced by any of the provided asset ops`.
- `MultiPartitionsDefinition` 키 문자열 순서는 dict 순서가 아니라 차원 이름 알파벳순(`date|region`).
- `DailyPartitionsDefinition(timezone="Asia/Seoul", hour_offset=9)` 창은 09:00 KST 시작. 스케줄과 맞출 때 쓴다 (06장).

## 오해 → 실제
- **오해**: 범위 run(여러 파티션 한 run) 은 `backfill_policy=single_run` 을 붙여야만 된다.
  **실제**: 태그만 있으면 정책 없이도 범위 run 이 돈다. 정책은 UI/daemon backfill 이 run 을 쪼개는 규칙이다 (`test_range_run_materializes_many_partitions_in_one_run`).
- **오해**: `TimeWindowPartitionMapping(-1)` 로 첫 파티션(전날이 없음) 을 실행하면 실패한다.
  **실제**: 입력이 `None` 으로 들어오고 성공한다 (`test_partition_mappings_decide_which_upstream_partitions_load`).
- **오해**: 범위 run 에서 값을 반환하면 키마다 파일이 하나씩 생긴다.
  **실제**: 기본 IO manager 가 거부한다(`does not support persisting an output associated with multiple partitions`). 같은 테스트.
- **오해**: hourly 상류가 하루치만 있어도 daily 하류는 있는 만큼만 읽는다.
  **실제**: 창을 못 덮으면 `depends on invalid partitions` 로 실패한다 (`test_materialize_one_partition_tags_the_run_and_stores_per_partition`).

## 대응 테스트
- [tests/test_05_partitions.py](../tests/test_05_partitions.py) — 정의: [src/learn_dagster/defs/05_partitions/](../src/learn_dagster/defs/05_partitions/)

## 참고
- 파티션: https://docs.dagster.io/guides/build/partitions-and-backfills/partitioning-assets
- 파티션 간 의존: https://docs.dagster.io/guides/build/partitions-and-backfills/defining-dependencies-between-partitioned-assets
- backfill: https://docs.dagster.io/guides/build/partitions-and-backfills/backfilling-data , op 파티션: https://docs.dagster.io/guides/build/partitions-and-backfills/partitioning-ops
- API: https://docs.dagster.io/api/dagster/partitions
