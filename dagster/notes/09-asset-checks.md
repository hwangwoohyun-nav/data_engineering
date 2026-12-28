# 09. Asset check — 데이터 품질 검사

**한 줄 요약**: `@asset_check` 는 asset 하나의 속성 하나를 검사하는 op 다. 결과 `AssetCheckResult(passed, severity, metadata, description)` 는 이벤트 로그에 남아 UI/센서/자동화가 쓰고, `blocking=True` + ERROR 실패만 하류 실행을 막는다. 검사는 기본적으로 asset 과 같은 run 에서 asset 직후에 돈다.

## 핵심 개념

### 정의 방법
- `@asset_check(asset=, name=, description=, blocking=, additional_deps=, additional_ins=, partitions_def=, automation_condition=, metadata=, pool=, retry_policy=)`. 함수 파라미터에 asset 이름을 쓰면 값이 IO manager 로 로드되고, 리소스는 타입 주석으로 받는다. `context: AssetCheckExecutionContext` 로 `selected_asset_check_keys`, `partition_key`, `job_def`, `instance` 등을 본다. 검사마다 op 하나(`<asset>_<check>`), 키는 `AssetCheckKey(asset_key, name)`(같은 asset 에 같은 이름은 `Duplicate asset check key`).
- `@multi_asset_check(specs=[AssetCheckSpec(name, asset=...)], can_subset=True)`: 여러 검사를 한 op 에서. `can_subset` 이면 `context.selected_asset_check_keys` 만 yield 한다.
- 인라인: `@asset(check_specs=[AssetCheckSpec(...)])` 본문에서 `Output` 뒤에 `AssetCheckResult` 를 yield 하거나 `MaterializeResult(check_results=[...])` 로 낸다. 같은 op 라 검사만 빼고 선택할 수 없고(`Failed to resolve asset job`), 선언한 결과를 안 내면 `multiple outputs, but only one output was returned` 로 실패한다.
- 파티션 검사(preview): `partitions_def` 가 asset 과 같아야 하고 결과에 `partition` 이 붙는다.
- 내장 팩토리: `build_column_schema_change_checks(assets)`(`dagster/column_schema` TableSchema 를 직전 materialization 과 비교, 첫 번째는 "fewer than 2 times" 로 통과, 기본 WARN), `build_metadata_bounds_checks(assets, metadata_key, min_value, max_value, severity)`, 08장의 freshness check.

### 실행과 결과
- severity 는 **결과** 에 붙인다(`AssetCheckSeverity.WARN/ERROR`, 기본 ERROR). 비 blocking 검사는 ERROR 로 실패해도 run 은 성공이고 하류도 돈다. `blocking=True` 검사가 ERROR 로 실패하면 그 step 이 `DagsterAssetCheckFailedError` 로 실패하고 하류는 실행되지 않는다(SKIPPED 이벤트도 없이 run FAILURE). WARN 실패는 blocking 이라도 막지 않는다. 인라인 blocking 검사가 실패하면 asset 은 materialize 됐지만 step 은 실패.
- 검사 함수가 예외를 내면 평가 없이 step 실패(기록은 `PLANNED` 로 남는다). `None` 을 돌려주면 **조용히 결과가 없다**. 다른 asset 을 가리키는 결과는 `Received unexpected AssetCheckResult`.
- 이력: `instance.get_latest_asset_check_evaluation_record(check_key)` → `status`(`PLANNED/SUCCEEDED/FAILED`), `run_id`, `evaluation`(passed/metadata/partition).
- 선택: `AssetSelection.assets(x).without_checks()`(asset 만), `checks_for_assets(x)`/`checks(c)`(검사만; asset 값은 IO manager 에서 읽는다). `define_asset_job(selection=[asset])` 은 검사까지 포함하므로 분리하려면 `without_checks()`. 외부 asset(`AssetSpec`) 의 검사는 기본 선택에 안 들어가고 `checks(...)` 로 따로 돌린다.

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| 별도 검증 태스크(SQLCheckOperator, Great Expectations) + `trigger_rule` | asset 에 붙는 `@asset_check`, `blocking` 으로 하류 차단 |
| 태스크 성공/실패 두 가지 | passed × severity(WARN/ERROR) + metadata/description, 이력 조회 API |
| 검증 결과는 XCom/외부 시스템 | 이벤트 로그의 `ASSET_CHECK_EVALUATION`, UI 의 Checks 탭 |

## 헷갈렸던 점 / 함정
- step 실패 메시지는 바깥 `DagsterExecutionStepExecutionError` 이고 원인은 `error.cause.message` 에 있다.
- `graph.nodes` 순서는 정의 순서가 아니다. 집합/정렬로 비교한다.

## 오해 → 실제
- **오해**: severity 는 `@asset_check(severity=...)` 로 준다.
  **실제**: 데코레이터엔 없고 `AssetCheckResult(severity=)` 로 결과마다 준다 (`test_checks_run_after_their_asset_in_the_same_run`).
- **오해**: blocking 검사가 실패하면 하류 step 이 SKIPPED 로 기록된다.
  **실제**: 하류 step 이벤트가 아예 없고 run 만 FAILURE (`test_severity_and_blocking_decide_whether_the_run_and_downstream_continue`).
- **오해**: 검사가 `None` 을 돌려주면 오류다.
  **실제**: 성공으로 끝나고 평가만 없다 (`test_crashing_or_silent_checks`).
- **오해**: 외부 asset 의 검사도 `materialize([...])` 에 넣으면 돈다.
  **실제**: 기본 선택은 materialize 가능한 asset 과 그 검사뿐이라 `AssetSelection.checks(...)` 로 골라야 한다 (`test_selecting_checks_separately_and_in_jobs`).

## 대응 테스트
- [tests/test_09_asset_checks.py](../tests/test_09_asset_checks.py) — 정의: [src/learn_dagster/defs/09_asset_checks/checks.py](../src/learn_dagster/defs/09_asset_checks/checks.py)

## 참고
- 가이드: https://docs.dagster.io/guides/test/asset-checks , 부분 실행: https://docs.dagster.io/guides/test/running-a-subset-of-asset-checks , 데이터 계약: https://docs.dagster.io/guides/test/data-contracts
- API: https://docs.dagster.io/api/dagster/asset-checks
