# 16. 통합: prefect-dbt, 그리고 Airflow 와 비교

**한 줄 요약**: `prefect-dbt` 의 `PrefectDbtRunner.invoke(["build", …])` 를 플로우 안에서 부르면 dbt 노드 하나하나가 Prefect **태스크 런** 이 되고 seed/model 은 **자산**(13장) 으로 계보가 남는다. Airflow 와 비교하면 Prefect 는 DAG 클래스·`>>`·XCom·Skipped 가 없고 "그냥 파이썬" 으로 분기·데이터 전달·동적 매핑을 한다.

## 핵심 개념

### prefect-dbt 0.8 (`PrefectDbtRunner`, dbt-core 1.12 + DuckDB)
- `PrefectDbtSettings(project_dir=cwd, profiles_dir=~/.dbt 또는 cwd, target_path="target", log_level=info)`; 환경 변수 접두사 `DBT_`(`DBT_PROJECT_DIR`, `DBT_LOG_LEVEL`…). `PrefectDbtRunner(settings, raise_on_failure=True, include_compiled_code=False, disable_assets=False)`.
- `runner.invoke(["build"])` 는 dbt CLI 인자를 그대로 받는다(`--select`, `--vars`, `--target-path` 등; 플래그가 settings 보다 우선). 반환은 `dbtRunnerResult(success, result.results, exception)`. `runner.manifest`/`runner.project_name` 은 project_dir 에서 파싱.
- **플로우 밖**에서 부르면 그냥 dbt 가 돈다(태스크 런/자산 없음). **플로우(또는 태스크) 안**에서는 노드마다 태스크 런 `"<resource_type> <name>"`(`seed orders`, `model fct_orders`, `test not_null_…`, `cache_policy=NO_CACHE`) 이 생기고, seed/model/snapshot 은 `materialize(by="dbt")` 로 자산이 된다.
  - 자산 키 `"<adapter>://<database>/<schema>/<name>"`(예 `duckdb://learn/main/fct_orders`), properties `name="learn.main.fct_orders"`, `description`(모델 description + `include_compiled_code` 면 컴파일 SQL), `owners`(모델 `meta.owner`). 상류는 ref/seed 그래프(`asset_deps`), payload 에 `node_info`(unique_id, node_status, materialized …). related 에 flow-run/task-run/flow 도 붙는다.
  - 이벤트 수: materialization 은 노드마다 1개, `referenced` 는 상류 자산마다 1개.
- **실패**: 실패한 노드의 태스크 런은 `Failed`, 하류 노드는 dbt 가 `skipped` 로 두고(태스크 런 없음) `raise_on_failure=True` 면 `ValueError("Failures detected during invocation of dbt command …")` 로 플로우도 Failed, 자산 이벤트는 `materialization.failed`. `raise_on_failure=False` 면 플로우는 Completed 이고 `res.success=False`, `results` 의 status 로 판단.
- **훅**(`DbtHookMixin`): `@runner.on_run_start`(select 불가, runner 에선 `node_ids` 가 비어 있다), `@runner.post_model(select="tag:critical")`(모델에만, `ctx.node_id/status/error`; 백그라운드 콜백 스레드에서 돈다), `@runner.on_run_end(select=)`(`ctx.status`, `ctx.run_results` dict, `ctx.error`). 훅 예외는 삼켜져 빌드를 못 깨뜨린다(경고 로그).
- 그 밖에: `PrefectDbtOrchestrator`(wave/per-node 실행, `run_build()`), dbt Cloud 는 `DbtCloudCredentials`/`DbtCloudJob`.

### Airflow 와 비교 (airflow 주제와 짝)
| Airflow | Prefect | 확인 |
|---|---|---|
| DAG 클래스 + `>>`/`set_upstream` | `@flow` 함수, 호출 순서/인자로 의존 | 전체 |
| Operator/Sensor | `@task` / 이벤트 트리거(12장) | — |
| XCom | 반환값(결과 저장소) | `branching` |
| BranchPythonOperator + Skipped + Dummy join | `if/else` — 안 탄 가지는 태스크 런 자체가 없다 | `test_airflow_comparison_…` |
| `expand()` 동적 매핑 | `task.map(...)` → future 목록 `.result()` | 〃 |
| 태스크 재시도만(DAG 는 clear 로 수동) | `@flow(retries=)` 플로우 재시도(`AwaitingRetry → Running`, run_count 2) | 〃 |
| 스케줄이 DAG 코드에 결합 | 배포(9장) 에 분리, 한 플로우에 여러 배포 | 9장 |
| 메타DB + scheduler + webserver + triggerer | API 서버 하나 + 워커(10장) | 0장 |
| Cosmos(airflow 14장) 가 dbt 모델을 태스크로 | prefect-dbt 가 노드를 태스크/자산으로 | 이 장 |

## 헷갈렸던 점 / 함정
- dbt 가 만드는 자산 이벤트는 비동기로 저장되므로 `occurred.since` 나 `related.id`(flow-run) 로 걸러 `wait_for`.
- 테스트 노드 unique_id 뒤의 해시(`not_null_fct_orders_customer.<hash>`) 는 프로젝트/경로에 따라 달라지니 접두사로 비교한다.
- 태스크 런 이름은 `<task>-<3자리 해시>`(`extract-73e`) 다 — 번호(`-0`) 가 아니다.

## 오해 → 실제
- **오해**: `on_run_start` 의 `ctx.node_ids` 에 전체 노드가 온다(AGENTS.md).
  **실제**: `PrefectDbtRunner` 에선 비어 있다 (`test_hooks_on_run_start_post_model_on_run_end`).
- **오해**: 플로우 재시도 상태 이름은 `Retrying`.
  **실제**: `AwaitingRetry → Running` (`test_airflow_comparison_branching_mapping_flow_retry`).
- **오해**: 상류 참조 이벤트가 3개(orders, stg, stg).
  **실제**: 상류 자산마다 1개 → 2개 (`test_runner_in_flow_creates_task_per_node_and_assets`).

## 대응 테스트
- [tests/test_16_dbt_airflow.py](../tests/test_16_dbt_airflow.py), 플로우 [flows/16_dbt_airflow.py](../flows/16_dbt_airflow.py), dbt 프로젝트 [dbt_project/](../dbt_project/)

## 참고
- prefect-dbt 예제: https://docs.prefect.io/v3/examples/run-dbt-with-prefect
- prefect-dbt 릴리스 노트: https://docs.prefect.io/v3/release-notes/integrations/prefect-dbt
- Airflow 에서 옮기기: https://docs.prefect.io/v3/how-to-guides/migrate/airflow
