# 10. Instance 와 이벤트 로그 — 저장소, 이력, 버전, 외부 asset

**한 줄 요약**: `DagsterInstance` 는 "run/이벤트/스케줄 이력을 어디에 어떻게 남기고 run 을 어떻게 띄울지" 를 묶은 객체다. `DAGSTER_HOME/dagster.yaml` 이 그 설정이고, 모든 실행 결과는 **이벤트 로그**(materialization, observation, check 평가, step 이벤트) 로 남아 asset 의 이력·버전·stale 판정·센서 cursor 의 근거가 된다.

## 핵심 개념

### 인스턴스
- `DagsterInstance.get()` 은 `DAGSTER_HOME` 이 없으면 실패(`DagsterHomeNotSetError`). `local_temp(dir)` 은 그 디렉터리를 홈으로 쓰는 영속 인스턴스, `ephemeral()` 은 메모리(`InMemoryRunStorage`). `from_config(dir)` 은 `dir/dagster.yaml` 을 읽는다.
- 기본(yaml 없음) 구성: `SqliteRunStorage`/`SqliteEventLogStorage`/`SqliteScheduleStorage`, `DefaultRunLauncher`(코드 위치 옆에 프로세스), `QueuedRunCoordinator`(max 10), `LocalComputeLogManager`, telemetry 켜짐, freshness 켜짐. 홈 디렉터리는 `history/runs.db` + `history/runs/<run_id>.db`(run 별 이벤트 로그), `storage/<run_id>/compute_logs/`, 같은 `storage/` 에 fs IO manager 산출물(`storage/<asset>`), `schedules/`.
- `dagster.yaml` 키: `storage`(sqlite/postgres/mysql), `run_launcher`, `run_coordinator`(`max_concurrent_runs`, `tag_concurrency_limits`), `compute_logs`, `local_artifact_storage`, `telemetry`, `code_servers.local_startup_timeout`, `retention`(틱 보관 일수), `sensors`/`schedules`/`backfills`(`use_threads`, `num_workers`), `run_monitoring`, `run_retries`, `auto_materialize`, `freshness`. 값은 `env: VAR` 로 환경 변수에서. 모르는 키/빠진 키는 `DagsterInvalidConfigError`. `instance.get_settings(key)`, `instance.info_str()` 로 확인. 예시: [instance/dagster.yaml](../instance/dagster.yaml).

### 이벤트 로그 조회
- run: `get_run_by_id`, `get_runs(filters=RunsFilter(...))`, `get_run_records`(start/end time), `get_run_stats`, `get_run_step_stats`. `materialize()` 의 run 은 `__ephemeral_asset_job__` 이고 `asset_selection` 이 비어 있다.
- 이벤트: `all_logs(run_id)` → `EventLogEntry`(`timestamp`, `level`, `step_key`, `job_name`, `dagster_event.event_type_value`), 페이지는 `get_records_for_run(run_id, cursor=, limit=)`. 전역 조회는 `get_event_records(EventRecordsFilter(event_type=, asset_key=), limit=)` / `fetch_materializations(key)` / `fetch_observations(key)` — `storage_id` 가 전역 증가라 센서 cursor 로 쓴다. asset 요약은 `get_asset_records`, `all_asset_keys`, `get_latest_materialization_event`.
- `delete_run(run_id)` 은 run 과 그 이벤트 로그를 지우지만 **asset 이력(최근 materialization) 은 남는다**. `wipe_assets([key])` 는 asset 이력만 지우고 run 은 남는다.
- 컴퓨트 로그: `print` 는 `storage/<run_id>/compute_logs/<file_key>.out`, 로거는 `.err`, 완료 표시 `.complete`. `LOGS_CAPTURED` 이벤트가 `file_key` 와 `step_keys` 를 알려 준다.

### 코드/데이터 버전
- materialization 태그: `dagster/code_version`(없으면 run id), `dagster/data_version`(기본은 코드 버전 + 입력 data version 의 해시 64자; `Output(data_version=DataVersion(...))` 로 주면 `dagster/data_version_is_user_provided`), `dagster/input_data_version/<dep>`, `dagster/input_event_pointer/<dep>`. `extract_data_version_from_entry(entry)` 로 꺼낸다.
- `@observable_source_asset` 함수가 `DataVersion` 을 돌려주면 관찰(`ASSET_OBSERVATION`) 태그로 남는다. 1.13 에선 관찰과 materialize 를 한 run 에 섞을 수 있다(`selection=[관찰 asset, 일반 asset]`).
- stale 판정(UI 의 Unsynced): `CachingStaleStatusResolver(instance, asset_graph, loading_context)` → `get_status(key)` (`MISSING/STALE/FRESH`), `get_stale_causes(key)` (`category` = `CODE`("has a new code version") / `DATA`("has a new dependency data version") / `DEPENDENCIES`("has a new dependency on ...")). 상류의 **data version** 이 바뀐 직접 하류만 stale 이고, 그 아래는 직접 상류가 다시 materialize 돼 data version 이 바뀔 때 stale 이 된다. 코드만 바꾸고 값(data version) 이 같으면 하류는 FRESH 로 남는다.

### 외부 asset
- `AssetSpec("key")` 만 있는 asset: `is_external=True, is_materializable=False`. `materialize([ext, downstream])` 은 ext 를 건너뛴다. 이력은 외부에서 넣는다: `instance.report_runless_asset_event(AssetMaterialization | AssetObservation | AssetCheckEvaluation)`(run_id `""`), 센서의 `SensorResult(asset_events=[...])`(daemon 이 기록; `evaluate_tick` 은 돌려만 준다), REST `POST /report_asset_materialization/`(12장).

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| 메타데이터 DB(airflow.cfg `sql_alchemy_conn`) + 로그 디렉터리 | `DAGSTER_HOME/dagster.yaml` 의 storage/compute_logs/local_artifact_storage |
| DagRun/TaskInstance 테이블 | run storage + 이벤트 로그(run 별 sqlite 또는 postgres) |
| Dataset 이벤트(`outlets`) | `AssetMaterialization`/`AssetObservation` 이벤트 (run 없이도 기록 가능) |
| 버전 추적 없음 | code_version/data_version 태그와 stale 판정 |

## 헷갈렸던 점 / 함정
- `local_artifact_storage.base_dir` 를 옮겨도 컴퓨트 로그는 따라오지 않는다. `compute_logs` 를 따로 주지 않으면 `DAGSTER_HOME/storage/<run>/compute_logs` 에 쓰여 레포 안 `instance/` 폴더에 로그가 쌓였다 (`instance/dagster.yaml` 의 `compute_logs.config.base_dir`).
- `local_temp(dir)` 의 dir 은 미리 존재해야 한다(`base_dir should be a directory`).
- `CachingStaleStatusResolver` 는 1.13 에서 `loading_context` 가 필수다(`LoadingContextForTest(instance)`). stale cause 의 `key` 는 `AssetKeyPartitionKey` 라 `.asset_key` 로 본다. 비공개 API.
- 모듈 스코프 인스턴스는 앞 테스트의 materialization 을 물려받으므로 stale 판정 테스트는 새 인스턴스에서 한다.

## 오해 → 실제
- **오해**: `delete_run` 으로 run 을 지우면 그 run 이 만든 materialization 이력도 사라진다.
  **실제**: asset 이력은 남는다. 지우려면 `wipe_assets` (`test_event_log_queries`).
- **오해**: 관찰 가능한 source asset 과 일반 asset 은 한 job/run 에 못 섞는다 (문서의 note).
  **실제**: 1.13 에선 한 run 에서 관찰 + materialize 가 된다 (`test_external_assets_and_runless_events`).
- **오해**: 센서 `evaluate_tick` 이 `asset_events` 를 인스턴스에 기록한다.
  **실제**: 결과 객체에 담아 돌려줄 뿐, 기록은 daemon 이 한다 (`test_external_assets_and_runless_events`).

## 대응 테스트
- [tests/test_10_instance_event_log.py](../tests/test_10_instance_event_log.py) — 정의: [src/learn_dagster/defs/10_instance/instance.py](../src/learn_dagster/defs/10_instance/instance.py), 설정: [instance/dagster.yaml](../instance/dagster.yaml)

## 참고
- 인스턴스 설정: https://docs.dagster.io/deployment/oss/oss-instance-configuration
- 외부 asset: https://docs.dagster.io/guides/build/assets/external-assets , 관찰: https://docs.dagster.io/guides/build/assets/metadata-and-tags/asset-observations
- 버전/캐싱: https://docs.dagster.io/guides/build/assets/asset-versioning-and-caching
- API: https://docs.dagster.io/api/dagster/internals#dagster.DagsterInstance , https://docs.dagster.io/api/dagster/external-assets-instance-api
