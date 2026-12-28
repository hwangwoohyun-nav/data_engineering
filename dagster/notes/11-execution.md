# 11. 실행 모델 — executor, 동시성, run queue, 재시도

**한 줄 요약**: run 하나는 **run launcher** 가 띄운 프로세스(run worker) 안에서 **executor** 가 step 들을 실행한다. 동시성은 네 층에서 따로 조절한다: run queue(배포 전체 run 수, 태그별 run 수), pool(여러 run 에 걸친 step 수), executor `max_concurrent`(한 run 안 step 수), executor `tag_concurrency_limits`(한 run 안 태그별 step 수). 재시도도 두 층이다: step 재시도(`RetryPolicy`, 같은 run 안) 와 run 재시도(daemon 이 새 run 을 만든다).

## 핵심 개념

### executor (한 run 안에서 step 을 어떻게)
- 기본은 `multi_or_in_process_executor`(설정 키 `multiprocess` / `in_process`). `define_asset_job(executor_def=)`/`@job(executor_def=)` 로 job 마다, `Definitions(executor=)` 로 코드 위치 기본을 바꾼다 (executor_def 가 없는 job 과 `__ASSET_JOB` 모두 받는다).
- `in_process_executor`: 같은 프로세스에서 직렬. `multiprocess_executor`: step 마다 자식 프로세스(기본 `start_method: spawn`, `forkserver` 가능) 이고 `max_concurrent`(기본 CPU 수, 0 이면 무제한), `tag_concurrency_limits`, `retries`, `step_dependency_config` 를 설정한다. 자식 프로세스는 `STEP_WORKER_STARTING/STARTED` 이벤트를 남기고 spawn 비용이 step 당 1~2초라 짧은 step 은 in_process 가 빠르다.
- `job.execute_in_process()` 는 어떤 executor 가 설정됐든 `execute_in_process_executor`(직렬, 같은 pid) 로 바꾼다. 멀티프로세스를 보려면 `execute_job(ReconstructableRepository.for_module(...).get_reconstructable_job(name), instance=)` 처럼 **재구성 가능한** job 이 필요하다 (자식이 모듈을 다시 import 한다. `<stdin>` 스크립트는 자식이 죽는다). 결과는 `with execute_job(...) as res:` 로 열어야 output 을 읽는다.
- `.configured()` 하지 않은 executor 는 run_config `execution: {config: {max_concurrent: 1}}` 로 run 마다 조정하고 잘못된 키는 `DagsterInvalidConfigError`. `.configured({...})` 로 고정한 executor 는 `execution.config` 를 **검사하지 않고 무시**한다.

### 동시성
| 층 | 설정 | 범위 |
|---|---|---|
| run queue | `dagster.yaml` `run_coordinator.config.max_concurrent_runs` / `tag_concurrency_limits` (또는 `concurrency.runs.*`) | 배포 전체 run 수 |
| pool | `@asset(pool="db")` + `dagster instance concurrency set db 1` (`concurrency.pools.default_limit`) | 여러 run 에 걸친 step 수 |
| executor | `max_concurrent` | 한 run 안 step 수 |
| executor 태그 | `tag_concurrency_limits: [{key, value, limit}]` + `op_tags={"database": "warehouse"}` | 한 run 안 태그별 step 수 |

- pool 은 op 의 `pool` 속성(태그 아님). 한도가 없으면(`slot_count 0`) 제한 없음. 막힌 step 은 `Step blocked by limit for pool <name>` 이벤트를 남기고 슬롯이 나면 진행, 끝나면 슬롯을 돌려준다. `get_concurrency_info(key)` 로 `slot_count/active_slot_count/pending_step_count`, `delete_concurrency_limit` 로 삭제.

### run queue 와 daemon
- `dagster job launch`/UI/스케줄/센서는 run 을 **만들고 run coordinator 에 넘길 뿐**이다. 1.13 기본 `QueuedRunCoordinator` 에선 `QUEUED` 로 남고, `dagster-daemon`(`dagster dev` 에 포함) 의 run queue daemon 이 `max_concurrent_runs`/태그 한도/`dagster/priority`(기본 0, 큰 값 먼저, 같으면 FIFO) 를 보고 `run_launcher.launch_run()` 을 부른다. `DefaultRunLauncher` 는 코드 서버 옆에 run 마다 프로세스를 띄운다 (`Started process for run (pid: …)`).
- 태그 한도에 막힌 run 은 뒤의 run 을 막지 않는다 (A,B 가 `team=data` limit 1, C 는 태그 없음 → A,C 먼저, B 는 A 뒤).
- daemon 종류: scheduler, sensor, run queue(QueuedRunCoordinator 일 때), run monitoring(`run_monitoring`), auto run reexecution(`run_retries`), backfill. 각 daemon 은 heartbeat 를 인스턴스에 쓴다(`get_daemon_heartbeats`).
- 테스트에선 `create_test_daemon_workspace_context(ModuleTarget(...), instance)` 로 워크스페이스를 만들고 `QueuedRunCoordinatorDaemon(interval_seconds=1).run_iteration(ctx)` 를 직접 돌린다. 워크스페이스의 location 이름이 run 의 `remote_job_origin.location_name`(`learn_dagster.definitions:defs`) 과 같아야 한다 (다르면 `DagsterCodeLocationNotFoundError` 로 run 이 FAILURE 처리).

### 재시도
- **step 재시도**: `@asset(retry_policy=RetryPolicy(max_retries, delay, backoff=EXPONENTIAL, jitter=PLUS_MINUS))` 또는 `@job(op_retry_policy=)`/`define_asset_job(op_retry_policy=)`. 실패하면 `STEP_UP_FOR_RETRY`(대기 시간 포함) → `STEP_RESTARTED` 가 반복되고 `context.retry_number` 가 오른다. `get_run_step_stats` 의 `attempts` = 1 + 재시도 수. 정책 없이 `raise RetryRequested(max_retries, seconds_to_wait)` 로 직접 요청할 수도 있다. 다 소진하면 step FAILURE, run 태그 `dagster/failure_reason: STEP_FAILURE`.
- **run 재시도**: `dagster.yaml` `run_retries.enabled` + job 태그 `dagster/max_retries`, `dagster/retry_strategy`(`FROM_FAILURE` 기본: 실패 step 부터, `ALL_STEPS`, `FROM_ASSET_FAILURE`), `dagster/retry_on_asset_or_op_failure`. daemon 이 FAILURE run 을 보고 새 run 을 **큐에** 넣는다: 태그 `dagster/parent_run_id`, `dagster/root_run_id`, `dagster/retry_number`, `dagster/is_resume_retry`, `step_keys_to_execute` 는 실패한 step 만. 같은 run 을 여러 번 봐도 재시도 run 은 하나다. `FROM_FAILURE` 는 이전 run 의 출력을 읽어야 하므로 run 간 공유되는 IO manager 가 필요하다.

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| executor 가 전역(Local/Celery/K8s) 이고 task 단위 | run launcher(run 단위) + executor(step 단위) 가 분리, job 마다 executor 지정 가능 |
| `parallelism`, `max_active_runs`, `max_active_tasks`, pool, `task_concurrency` | run queue `max_concurrent_runs`/태그 한도, pool, executor `max_concurrent`/태그 한도 |
| scheduler 가 큐잉·재시도 담당 | daemon(run queue/retry/monitoring 등) 이 담당, `dagster dev` 에 포함 |
| `retries`/`retry_delay`/`retry_exponential_backoff` (task) | `RetryPolicy` (step) + run 재시도 태그 (run) |
| `priority_weight` | `dagster/priority` 태그 |

## 헷갈렸던 점 / 함정
- `execute_in_process` 로는 multiprocess 를 관찰할 수 없다. `ReconstructableRepository` + `execute_job` 을 쓰고 결과는 context manager 로 연다.
- `Definitions(executor=)` 는 `@definitions` 가 있는 **별도 모듈**에 둔다 (같은 모듈의 다른 정의는 로드되지 않는다).
- 워크스페이스 `location_name` 을 임의로 주면 CLI 로 만든 run 의 origin 과 달라 dequeue 가 실패한다.

## 오해 → 실제
- **오해**: `.configured()` 한 executor 에 run_config 로 `execution.config` 를 주면 잘못된 키는 오류가 난다.
  **실제**: 조용히 무시된다 (`bogus` 키도 성공). 검사·조정은 configured 하지 않은 executor 에서만 (`test_multiprocess_vs_in_process`).
- **오해**: 재시도 run 의 태그는 parent/root/retry_number/max_retries/strategy 뿐이다.
  **실제**: `dagster/is_resume_retry: true` 와 `dagster/code_location` 도 붙는다 (`test_run_retries_by_daemon`).

## 대응 테스트
- [tests/test_11_execution.py](../tests/test_11_execution.py) — 정의: [src/learn_dagster/defs/11_execution/execution.py](../src/learn_dagster/defs/11_execution/execution.py), 코드 위치 executor: [executor.py](../src/learn_dagster/defs/11_execution/executor.py)

## 참고
- executor: https://docs.dagster.io/guides/operate/run-executors
- 동시성: https://docs.dagster.io/guides/operate/managing-concurrency (pool/run queue/executor/tag 하위 문서)
- daemon: https://docs.dagster.io/deployment/execution/dagster-daemon , run launcher: https://docs.dagster.io/deployment/execution/run-launchers
- run 재시도: https://docs.dagster.io/deployment/execution/run-retries , 큐 우선순위: https://docs.dagster.io/deployment/execution/customizing-run-queue-priority
- op 재시도: https://docs.dagster.io/guides/build/ops/op-retries
