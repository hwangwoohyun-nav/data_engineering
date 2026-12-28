# 04. Op, Graph, Job — 태스크 중심 실행 모델

**한 줄 요약**: asset 아래에는 항상 **op**(함수) 가 있고, op 를 연결한 것이 **graph**, 실행 단위가 **job** 이다. asset 중심이 권장이지만 "데이터가 아니라 작업" 인 파이프라인(알림, 정리 작업, 외부 명령) 과 분기/동적 fan-out/재시도/hook 같은 실행 제어는 op 모델에서 나온다. asset job 은 asset 선택을 job 으로 감싼 것이라 같은 실행 API(`execute_in_process`, `run_config`, 태그, 재시도 정책) 를 쓴다.

## 핵심 개념

### op → graph → job
- `@op` 함수. 입력은 상류 op 의 출력이나 graph 의 입력만 받는다 — 파이썬 상수는 직접 못 넘기므로 **config 로 준다** (`ch04_pick(config: PickConfig, nums)`). op 는 테스트에서 함수처럼 직접 호출된다 (`ch04_square(4) == 16`, config 는 첫 인자).
- `@graph` 는 연결만 기술하는 조합 함수. 같은 op 를 여러 번 쓰면 `add_one_2` 처럼 자동 alias, 직접 `.alias("sq_0")`. graph 는 조합 함수 밖에서 호출할 수 없고(`outside of a composition function`), `graph.execute_in_process(input_values=)` 또는 `graph.to_job()` 으로 실행한다. 중첩 graph 안의 step key 는 `<graph>.<op>` 이고 run config 도 `ops.<graph>.ops.<op>.config` 로 한 단계 들어간다.
- `@job` 은 graph + 리소스 + config + 태그 + 정책. `execute_in_process()` 의 결과에서 `output_for_node("op")`, `all_events`, `get_step_success_events()`.
- **분기**: `out={"small": Out(is_required=False), "big": ...}` 로 선택적 출력을 선언하고 하나만 `yield Output(v, "small")`. 입력이 안 온 하류 op 는 `STEP_SKIPPED` 이고 hook 도 안 돈다. `output_for_node` 로 skip 된 op 를 물으면 `No outputs found` 오류.
- **fan-in**: 출력 리스트를 한 입력(`values: list[int]`) 으로 모은다. 개수가 정적일 때.
- **동적 fan-out**: `out=DynamicOut()` + `yield DynamicOutput(v, mapping_key="0")`. 하류는 `.map(op)` 으로 복제되고 step key 는 `ch04_square[0]`, `output_for_node` 는 `{mapping_key: value}` dict. `.collect()` 로 다시 리스트. 0 개면 빈 리스트로 하류가 돈다. mapping_key 는 **유일** 해야 하고 `^[A-Za-z0-9_]+$` 만 된다(`a-b` 불가) — 둘 다 run 중 step 실패.
- **순서만 강제**: `ins={"start": In(Nothing)}` 로 데이터 없이 의존.

### 재시도와 실패
- `RetryPolicy(max_retries, delay, backoff=Backoff.EXPONENTIAL, jitter=Jitter.PLUS_MINUS)` 를 op/asset 에 붙이면 **같은 run 안에서** step 을 다시 돈다(`STEP_UP_FOR_RETRY` → `STEP_RESTARTED`). `max_retries=2` 는 최대 3 회 시도, `context.retry_number` 는 0 부터.
- job 의 `op_retry_policy` 는 **정책이 없는 op 에만** 적용되고 op 자체 정책이 이긴다. `define_asset_job(op_retry_policy=)` 로 asset job 에도 된다.
- 코드가 판단해 재시도하려면 `raise RetryRequested(max_retries=1, seconds_to_wait=0) from e`.
- 재시도해도 소용없는 실패는 `raise Failure(description=..., allow_retries=False)` — 정책을 건너뛰고 바로 `STEP_FAILURE`, 이벤트의 `user_failure_data.description` 에 남는다.
- run 전체 재시도(run retry, daemon) 는 11장.

### Hook
- `@success_hook`/`@failure_hook` 함수를 `@job(hooks={...})` 에 붙이면 **op 마다** 호출된다 (`context.op.name`, 실패 땐 `context.op_exception`). 알림(Slack) 용도. skip 된 op 는 호출 안 됨.

### Asset job
- `define_asset_job(name, selection=AssetSelection.groups("ch04") | 'key:"ch04_b"+', tags=)`. selection 은 `Definitions` 에 넣어 `resolve_job_def()` 할 때 풀리므로 없는 asset 을 고르면 그때 `Failed to resolve asset job`. 선택 밖 상류는 실행하지 않고 **저장된 값을 읽는다** (ephemeral 인스턴스면 `FileNotFoundError`).
- `graph.nodes` 순서는 정의 순서가 아니다(집합으로 비교).

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| Operator/`@task` | `@op` (입출력이 타입이 있는 함수) |
| DAG | `@graph` + `@job` (graph 는 재사용 가능, job 이 실행/리소스 바인딩) |
| BranchPythonOperator + skip 전파 | 선택적 출력(`is_required=False`) → 입력 없는 op 자동 skip |
| Dynamic task mapping (`.expand`) | `DynamicOut` + `.map()/.collect()` |
| `retries`/`retry_delay` (태스크 재시도 = 새 try) | `RetryPolicy` (같은 run 안의 step 재시도), `RetryRequested` |
| `on_success_callback`/`on_failure_callback` | `@success_hook`/`@failure_hook` |
| Trigger rules | 없음. 입력 해결 여부로 결정. |

## 헷갈렸던 점 / 함정
- graph 안에서 `op(nums, 2)` 처럼 상수를 넘기면 정의 자체가 안 된다. 상수는 config 로, 혹은 상수를 내는 op 로.
- 선택적 출력은 `return` 이 아니라 반드시 `yield Output(...)`.
- 재시도 횟수를 세는 전역 리스트는 in-process executor 라서 되는 것이다. multiprocess 에선 step 이 다른 프로세스에서 돈다.

## 오해 → 실제
- **오해**: job 의 `op_retry_policy(max_retries=1)` 이 op 의 `RetryPolicy(max_retries=2)` 를 덮어쓴다(job 이 바깥이니까).
  **실제**: op 자체 정책이 우선이고 job 정책은 정책이 없는 op 에만 들어간다 (`test_retry_policy_retries_in_the_same_run_and_job_policy_only_fills_gaps`).
- **오해**: 동적 출력이 0 개면 `.collect()` 하류는 skip 된다.
  **실제**: 빈 리스트를 받아 정상 실행된다 (`test_dynamic_outputs_clone_downstream_per_mapping_key`).
- **오해**: `define_asset_job(selection='key:"ch04_b"+')` 로 만든 job 을 실행하면 상류 `ch04_a` 도 같이 실행된다.
  **실제**: 선택 밖 asset 은 실행하지 않고 IO manager 로 읽는다. 저장된 적이 없으면 실패 (`test_asset_job_is_a_selection_resolved_against_definitions`).
- **오해**: `job.graph.nodes` 는 정의한 순서다.
  **실제**: 순서가 보장되지 않는다 (같은 테스트, 집합으로 비교).

## 대응 테스트
- [tests/test_04_ops_graphs_jobs.py](../tests/test_04_ops_graphs_jobs.py) — 정의: [src/learn_dagster/defs/04_ops_graphs_jobs/](../src/learn_dagster/defs/04_ops_graphs_jobs/)

## 참고
- Op jobs: https://docs.dagster.io/guides/build/jobs/op-jobs , Asset jobs: https://docs.dagster.io/guides/build/jobs/asset-jobs
- Graphs(분기/fan-in/Nothing): https://docs.dagster.io/guides/build/ops/graphs , 동적 graph: https://docs.dagster.io/guides/build/ops/dynamic-graphs
- 재시도: https://docs.dagster.io/guides/build/ops/op-retries , hook: https://docs.dagster.io/guides/build/ops/op-hooks
- API: https://docs.dagster.io/api/dagster/ops , https://docs.dagster.io/api/dagster/graphs , https://docs.dagster.io/api/dagster/jobs
