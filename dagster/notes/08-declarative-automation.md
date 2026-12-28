# 08. 선언적 자동화 — AutomationCondition 과 freshness

**한 줄 요약**: 스케줄/센서가 "언제 무엇을 돌릴지" 를 밖에서 정하는 대신, asset 에 **조건(`AutomationCondition`)** 을 붙이면 자동화 센서가 tick 마다(기본 30초) 평가해 참인 asset(파티션) 만 run 으로 묶어 낸다. **freshness** 는 그 반대 방향의 선언으로, "얼마나 오래된 데이터까지 괜찮은지" 를 정책/검사로 두고 늦은 asset 을 드러낸다.

## 핵심 개념

### 조건 (AutomationCondition)
- 내장 조합: `eager()`(상류 갱신 즉시, 자기가 missing 이어도), `on_cron("0 9 * * *")`(cron tick 뒤 모든 상류가 그 tick 이후 갱신됐을 때 한 번), `on_missing()`(새로 생긴 최신 파티션의 상류가 채워지면 한 번). 상류 제외는 `.ignore(AssetSelection)` / `.allow()`.
- 조각(operand): `missing()`, `in_progress()`, `execution_failed()`, `newly_updated()`, `newly_requested()`, `code_version_changed()`, `cron_tick_passed()`, `in_latest_time_window()`, `initial_evaluation()`. 연산자 `~ & |`, `.newly_true()`, `.since(B)`, `any_deps_match/all_deps_match(A)`. 내장 조합은 `.without(부품)`/`.replace("label", 새 조건)` 으로 고치고 `.with_label()` 로 이름을 붙인다.
- 상태(statuses, 지속) 와 이벤트(events, 순간) 의 구분. `on_missing` 은 `missing().newly_true().since(handled)` 꼴이라 **조건을 켜기 전부터 missing 이던 것은 안 건드린다**(`handled` 에 `initial_evaluation` 포함). 과거까지 채우려면 `without(in_latest_time_window()).replace("handled", newly_requested() | newly_updated())`.
- 체인: `eager` 는 상류가 "이번 tick 에 요청될 예정(will_be_requested)" 이어도 참이라 체인이 **한 run** 으로 묶인다. 요청하면 handled 라 실행 전이라도 다시 요청하지 않고, **실패해도 재시도하지 않는다** (상류가 또 갱신돼야). 상류가 하나라도 missing 이면 멈춘다(`any_deps_missing` 을 replace 로 완화).
- 조건은 asset check(`@asset_check(automation_condition=)`, 대상 asset 과 같은 tick 에 요청) 와 asset job(`define_asset_job(automation_condition=AC.all_job_root_assets_match(AC.eager()))`, preview; 루트 asset 만 평가하고 job 전체를 한 run 으로, **실행될 때까지 매 tick 참**) 에도 붙는다.

### 평가와 센서
- 조건이 하나라도 있으면 `default_automation_condition_sensor`(STOPPED 로 시작, UI 에서 켠다) 가 자동 생성된다. `AutomationConditionSensorDefinition(name, target=AssetSelection, run_tags=, minimum_interval_seconds=, default_status=)` 로 나누면 기본 센서는 남은 것만 맡고, 내 센서가 다 덮으면 생기지 않는다. 이 센서는 `evaluate_tick` 을 지원하지 않는다(`NotImplementedError`).
- 테스트는 `dg.evaluate_automation_conditions(defs=, instance=, cursor=, evaluation_time=, asset_selection=)` → `total_requested`, `get_num_requested(asset_key)`, `get_requested_partitions(key)`, `results[i].true_subset/child_results`, `cursor`(다음 tick 에 넘긴다). `evaluation_time` 으로 cron 을 시뮬레이션한다. cron tick 은 **이전 평가와 이번 평가 사이** 에 지나야 "지난 것" 이고, 첫 평가에선 성립하지 않는다.

### Freshness
- **정책 `FreshnessPolicy`**(1.11+ 의 새 API; 옛것은 `LegacyFreshnessPolicy`): `time_window(fail_window=, warn_window=)`(둘 다 60초 이상, warn < fail) 또는 `cron(deadline_cron=, lower_bound_delta=, timezone=)`(마감 cron 과 그 앞 창; 창 시작 이후 materialization 이 있으면 fresh). asset 에 `freshness_policy=` 로, 여러 asset 엔 `Definitions.map_asset_specs(func=lambda s: apply_freshness_policy(s, policy, overwrite_existing=False))` / `map_resolved_asset_specs(selection=)` 로. 상태(`FreshnessState.PASS/WARN/FAIL/UNKNOWN/NOT_APPLICABLE`) 는 **freshness daemon** 이 계산해 `FreshnessStateChange` 이벤트로 남기고 `instance.get_freshness_state_records(keys)` 로 읽는다. materialization 이 없으면 FAIL 이 아니라 UNKNOWN. 1.13 은 `instance.freshness_enabled` 가 기본 참.
- **검사 `build_last_update_freshness_checks(assets=, lower_bound_delta=, deadline_cron=, timezone=)`**(superseded, 아직 지원): 일반 asset check 라 run 으로 평가되고 결과에 `dagster/fresh_until_timestamp` 등 메타데이터가 붙는다. `build_sensor_for_freshness_checks(freshness_checks=)` 가 평가된 적 없거나 fresh_until 이 지난 검사만 골라 검사 전용 run 을 요청하고, **실패한 검사는 asset 이 갱신될 때까지 다시 돌리지 않는다**. 외부 asset 은 `AssetObservation(metadata={"dagster/last_updated_timestamp": MetadataValue.timestamp(...)})` 로 갱신 시각을 알린다 (`assets=` 엔 키/문자열/AssetsDefinition 만, `AssetSpec` 은 못 받는다). `build_time_partition_freshness_checks(deadline_cron=)` 는 마감이 지난 가장 최근 파티션이 있는지 본다.

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| DAG `schedule` + `depends_on_past`, Dataset 트리거 | asset 별 `AutomationCondition` (eager/on_cron/on_missing/조합) |
| 상류 DAG 완료를 기다리는 ExternalTaskSensor | `all_deps_updated_since_cron`, `any_deps_updated` 가 조건 안에 들어 있음 |
| SLA(`sla=`, 2.x) / Dataset 갱신 시각 | `FreshnessPolicy`(daemon 상태) 와 freshness check(run 결과) |
| catchup=True 로 과거 구간 채우기 | `on_missing` 은 기본적으로 최신 창만; replace 로 과거까지 |

## 헷갈렸던 점 / 함정
- `total_requested` 는 asset+check+job 을 다 세지만 `get_num_requested` 는 asset 키만 받는다(check 키는 0).
- `@observable_source_asset` 은 `materialize([...])` 에 넣기만 하면 관찰이 안 나오고 `selection=` 에 넣어야 한다.
- cursor 를 이어 쓰면서 조건 정의를 바꾸면 이전 상태가 섞인다. 조건을 바꾼 변형은 새 cursor(None) 로 평가한다.
- `FreshnessPolicy` 평가기는 `dagster._time` 의 현재 시각을 쓰므로 테스트에선 `freshness_evaluator.get_current_timestamp/get_current_datetime` 을 patch 해 WARN/FAIL 을 만든다. `FreshnessDaemon()._evaluate_asset(LoadingContextForTest(instance), node)` 로 daemon 한 바퀴를 흉내 낼 수 있다(비공개 API).

## 오해 → 실제
- **오해**: `on_cron` 은 cron 시각이 지난 뒤 첫 평가에서 바로 상류 갱신 여부를 본다.
  **실제**: "tick 이 지났다" 는 이전 평가와 이번 평가 사이의 일이라 첫 평가에선 성립하지 않는다 (`test_on_cron_initial_evaluation_does_not_count_a_passed_tick`).
- **오해**: `on_missing` 은 이미 missing 인 asset/파티션도 상류가 채워지면 요청한다.
  **실제**: 조건을 켠 뒤 **새로** missing 이 된 것만 (`test_on_missing_fills_only_newly_appearing_latest_partition`).
- **오해**: materialization 이 없는 asset 의 freshness 상태는 FAIL.
  **실제**: UNKNOWN (`test_freshness_policy_definition_and_daemon_state`).
- **오해**: `AutomationConditionSensorDefinition` 도 다른 센서처럼 `evaluate_tick` 으로 테스트한다.
  **실제**: `NotImplementedError`. `evaluate_automation_conditions` 를 쓴다 (`test_conditions_are_composable_and_evaluated_by_a_sensor`).
- **오해**: job 조건도 asset 처럼 한 번 요청하면 handled 다.
  **실제**: 실행될 때까지 매 tick 참 (`test_conditions_on_asset_checks_and_jobs`).

## 대응 테스트
- [tests/test_08_declarative_automation.py](../tests/test_08_declarative_automation.py) — 정의: [src/learn_dagster/defs/08_automation/](../src/learn_dagster/defs/08_automation/)

## 참고
- 개요: https://docs.dagster.io/guides/automate/declarative-automation , 조건 레퍼런스: https://docs.dagster.io/guides/automate/declarative-automation/automation-condition-reference
- 커스터마이즈: https://docs.dagster.io/guides/automate/declarative-automation/customizing-automation-conditions , 센서: https://docs.dagster.io/guides/automate/declarative-automation/automation-condition-sensors , job: https://docs.dagster.io/guides/automate/declarative-automation/automating-jobs
- freshness 정책: https://docs.dagster.io/guides/observe/asset-freshness-policies , freshness check: https://docs.dagster.io/guides/test/data-freshness-testing
- API: https://docs.dagster.io/api/dagster/assets#dagster.evaluate_automation_conditions
