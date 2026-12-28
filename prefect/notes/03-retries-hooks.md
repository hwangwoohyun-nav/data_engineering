# 03. 재시도, 타임아웃, 상태 변경 훅

**한 줄 요약**: 재시도는 같은 런 안에서 `AwaitingRetry(SCHEDULED) → Retrying/Running` 을 거치며 `run_count` 를 올리고, 타임아웃은 `TimedOut`(FAILED) 상태를 만들며, 훅은 **클라이언트 쪽**에서 상태 진입 때 실행된다 (실행 보장 없음, 예외는 삼켜진다).

## 핵심 개념

### 재시도
- `@task(retries=2, retry_delay_seconds=0.1)`, `@flow(retries=1, retry_delay_seconds=…)`. 플로우는 예외를 던지거나 Failed 상태를 반환할 때 재시도된다.
- 지연: 숫자 / 리스트(`[0.2, 0.4, 0.8]`, 시도마다 순서대로) / `exponential_backoff(backoff_factor=2)` (= `[2, 4, 8, 16]` 을 만드는 함수) / `retry_jitter_factor` (지연에 임의 가산). 지연은 `AwaitingRetry` 상태의 `state_details.scheduled_time` 에 들어간다.
- `retry_condition_fn(task, task_run, state) -> bool`: False 면 남은 재시도가 있어도 바로 Failed. `state.result(raise_on_failure=False)` 로 예외를 꺼내 판단한다.
- 전역 기본값 `PREFECT_TASKS_DEFAULT_RETRIES`/`..._RETRY_DELAY_SECONDS` 는 **`@task` 가 평가될 때** 읽힌다. 이미 만든 태스크 객체는 안 바뀐다.
- 플로우 재시도는 **같은 flow run id** 로 본문을 다시 돈다. 결과를 영속화/캐시하지 않은 태스크는 다시 실행되고(새 task run 이 생긴다), 서브플로우도 자식 결과가 영속화돼 있지 않으면 새 자식 런이 생긴다 (04/05장).
- 수동 재시도 `prefect flow-run retry <id|name>`: 같은 id/파라미터로 `run_count` 를 올려 다시 실행. 배포 런은 Scheduled 로 바뀌어 워커가 집고, 배포 없는 런은 `--entrypoint path.py:flow` 를 줘야 하며 CLI 프로세스에서 바로 돈다.

### 타임아웃
- `timeout_seconds` 초과 → 이름 `TimedOut`, 타입 FAILED, 메시지 "Flow run exceeded timeout of 1.0 second(s)".
- 끊는 방식: 메인 스레드의 동기 코드는 `SIGALRM` 으로 블로킹 호출까지 끊는다. `ThreadPoolTaskRunner` 에 submit 한 동기 태스크는 워커 스레드라 `time.sleep` 같은 블로킹 호출을 못 끊고 다 끝난 뒤에야 TimedOut 이 된다 (문서대로). 비동기 코드는 `await` 지점에서 취소. 신뢰성이 필요하면 `ProcessPoolTaskRunner`/async/라이브러리 자체 timeout.

### 상태 변경 훅
| 훅 | Flow | Task | 시점 |
|---|---|---|---|
| `on_running` | ✓ | ✓ | Running 진입 **시도마다** (재시도 포함), 본문 전에 동기 실행 |
| `on_completion` | ✓ | ✓ | Completed |
| `on_failure` | ✓ | ✓ | 재시도가 다 떨어져 Failed 가 된 뒤 한 번 |
| `on_crashed` / `on_cancellation` | ✓ | - | Crashed / Cancelling |
- 시그니처 `(flow, flow_run, state)` / `(task, task_run, state)`. 데코레이터 인자 리스트(`on_failure=[a, b]`) 또는 `@my_flow.on_completion`.
- 훅 안의 예외는 로그만 남고 상태에 영향이 없다. `get_run_logger()` 는 컨텍스트 밖이라 실패하므로 `flow_run_logger(flow_run, flow)`.
- SIGINT 로 죽는 프로세스에서도 `on_crashed` 가 실행됐다 (훅이 파일을 썼다). 더 확실한 반응은 서버 쪽 자동화(12장).

## 헷갈렸던 점 / 함정
- task run 의 `run_count` 도 task run 기록처럼 비동기로 갱신된다. 상태 이력은 먼저 보이는데 `run_count` 가 1 인 순간이 있다 → `wait_for`.
- 플로우 재시도 상태 이름은 태스크와 달리 `Retrying` 이 아니라 그냥 `Running` 이다 (`AwaitingRetry → Running`).
- 같은 프로세스에서 플로우 재시도가 한 번 일어난 **직후의 첫 플로우**는 `timeout_seconds` 가 `time.sleep` 을 못 끊고 다 끝난 뒤 TimedOut 이 됐다(3초 sleep 에 3.2초, 두 번째 호출부터는 1초). 원인은 못 찾았다(SIGALRM 핸들러/thread shield 는 정상). 테스트는 타임아웃 검증을 재시도 테스트 앞에 둔다.
- `exponential_backoff()` 는 리스트가 아니라 `retries` 를 받는 함수를 돌려주고, 태스크 객체의 `retry_delay_seconds` 에는 계산된 리스트가 들어간다.

## 오해 → 실제
- **오해**: 플로우가 재시도되면 1차 시도에서 성공한 태스크는 건너뛴다(Prefect 2 처럼).
  **실제**: 기본 설정에선 모두 다시 실행되고 시도마다 새 task run 이 생긴다 (`test_flow_retry_reruns_tasks`, 결과 영속화와 캐시는 04/05장).
- **오해**: 플로우 재시도 상태도 `Retrying` 이다.
  **실제**: `Running` (`test_flow_retry_reruns_tasks`). 태스크만 `Retrying`.
- **오해**: `task_run.run_count` 는 상태 이력과 같이 바로 보인다.
  **실제**: 늦게 갱신된다 (`test_task_retries_states_and_run_count`).

## 대응 테스트
- [tests/test_03_retries_hooks.py](../tests/test_03_retries_hooks.py), 플로우 정의 [flows/03_retries_hooks.py](../flows/03_retries_hooks.py)

## 참고
- 재시도: https://docs.prefect.io/v3/how-to-guides/workflows/retries
- 수동 재시도: https://docs.prefect.io/v3/how-to-guides/workflows/retry-flow-runs
- 타임아웃: https://docs.prefect.io/v3/how-to-guides/workflows/write-and-run#cancel-a-workflow-if-it-runs-for-too-long
- 상태 변경 훅: https://docs.prefect.io/v3/how-to-guides/workflows/state-change-hooks
