# 02. 상태(State) 모델과 최종 상태 판정

**한 줄 요약**: 런(flow run / task run) 만 상태를 가진다. 상태는 `type`(오케스트레이션 논리: SCHEDULED/PENDING/RUNNING/COMPLETED/FAILED/CRASHED/CANCELLED/PAUSED/CANCELLING) 과 `name`(표시: Late, Retrying, Cached, TimedOut, Skipped…) 이 따로이고, 플로우의 최종 상태는 **반환값**으로 정해진다.

## 핵심 개념

### State 객체
- `prefect.states.Completed(message=, name=)`, `Failed()`, `State(type=...)`. `is_completed()/is_failed()/is_final()`. `Completed(name="Skipped")` 처럼 이름만 바꾼 상태를 돌려주면 서버에도 `state_name=Skipped`, `type=COMPLETED` 로 남는다.
- 터미널: COMPLETED(Completed/Cached/RolledBack), FAILED(Failed/TimedOut), CRASHED, CANCELLED. 비터미널: SCHEDULED(Scheduled/Late/AwaitingRetry/AwaitingConcurrencySlot), PENDING(Pending/Submitting/InfrastructurePending), RUNNING(Running/Retrying), PAUSED(Paused/Suspended), CANCELLING.
- 이력은 서버에 상태 행으로 쌓인다: `/flow_run_states/?flow_run_id=`, `/task_run_states/?task_run_id=` → 직접 호출한 런은 `PENDING → RUNNING → COMPLETED|FAILED|CRASHED` (SCHEDULED 는 배포/스케줄로 만든 런만). flow run 에는 `start_time`/`end_time`/`total_run_time`/`run_count` 가 채워진다.

### 최종 상태 판정 규칙 (플로우)
1. 본문에서 예외 → FAILED (메시지에 예외 타입/문구).
2. `State` 를 반환 → 그것이 최종 상태 (태스크가 실패했어도 `Completed()` 를 반환하면 COMPLETED).
3. 상태/future 의 **평평한** list/tuple/set 을 반환 → 하나라도 FAILED 면 FAILED (`"1/2 states failed"`).
4. 그 외 값 → COMPLETED. 실패한 태스크의 상태를 `return_state=True` 로 받아 두기만 하고 반환하지 않으면 플로우는 COMPLETED 다.
- 중첩 컬렉션(`[[future]]`) 은 기본적으로 **데이터**로 취급돼 COMPLETED. `PREFECT_EXPERIMENTS_AGGREGATE_NESTED_STATES=true` 면 깊이와 무관하게 집계되고, `quote()` 로 감싸면 항상 데이터.
- 태스크는 아무 값이나 반환하면 COMPLETED, `Failed()` 상태를 반환하면 FAILED.

### 호출자가 받는 것
| 호출 | 성공 | 실패 |
|---|---|---|
| `flow()` (본문 예외) | 반환값 | 예외가 그대로 전파 |
| `flow()` (실패 상태/future 를 반환) | 반환값 | **예외 없음**, 반환값(State 리스트/튜플) 을 그대로 받는다 |
| `task()` (예외) | 값 | 예외 전파 |
| `task()` (`Failed()` 반환) | - | **예외 없음**, State 객체를 받는다 |
| `x(return_state=True)` | State | State. `.result()` 는 다시 던지고 `.result(raise_on_failure=False)` 는 예외 객체(또는 None) |

### 서버 오케스트레이션 규칙과 Crashed
- 상태 전이는 서버가 검사한다. 끝난 런을 PENDING 으로 되돌리는 `set_state` 는 `REJECT`/`ABORT` 로 거부되고(워커가 끝난 런을 다시 제출하는 걸 막는다), `force: true` 면 `ACCEPT`.
- 코드 예외가 아니라 프로세스가 죽은 경우(SIGINT/SIGTERM, OOM, 파드 축출) 는 CRASHED (`"interrupt"` 메시지). 테스트는 subprocess 에서 자는 플로우를 SIGINT 로 죽여 확인했다. 서버가 영영 소식을 못 들으면 "좀비" 런이다 (15장).

## 헷갈렸던 점 / 함정
- `state.message` 의 "1/2 states failed" 처럼 집계 메시지만 보면 어느 태스크가 왜 실패했는지 모른다. 반환된 State 들의 `.result(raise_on_failure=False)` 로 예외를 꺼내거나 서버 task run 상태를 본다.
- Failed 상태의 `result` 는 `ResultRecord` 안에 예외 객체(또는 수동 Failed 면 None) 가 들어 있다. 직렬화기는 기본 cloudpickle.
- 태스크 런의 상태 이력은 task run 자체처럼 비동기로 기록된다 (`task_runs(id, n=)` 로 기다린 뒤 조회).

## 오해 → 실제
- **오해**: 실패한 future 를 반환하는 플로우를 직접 호출하면 그 태스크의 `ValueError` 가 호출자에게 던져진다.
  **실제**: 예외가 나지 않고 `[Failed(...), Completed(...)]` 가 반환값으로 온다. 플로우 런은 FAILED 로 기록된다 (`test_returned_states_and_futures_decide_final_state`).
- **오해**: `Failed()` 를 반환하는 태스크를 직접 호출하면 예외가 난다.
  **실제**: State 객체가 그대로 반환된다. 예외는 `.result()` 를 불러야 난다 (`test_task_returning_failed_state`).

## 대응 테스트
- [tests/test_02_states.py](../tests/test_02_states.py), 플로우 정의 [flows/02_states.py](../flows/02_states.py)

## 참고
- States: https://docs.prefect.io/v3/concepts/states
- Flows 의 최종 상태 판정: https://docs.prefect.io/v3/concepts/flows#final-state-determination
