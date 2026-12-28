# 15. 백그라운드 태스크와 테스트 도구

**한 줄 요약**: `task.delay()` 는 플로우 없이 태스크 런을 서버에 **Scheduled(deferred)** 로 넣고, `serve(*tasks)` 로 띄운 **태스크 워커** 가 웹소켓 구독으로 받아 실행한다(Celery 대체). 테스트는 `prefect_test_harness()`(임시 서버) 또는 `.fn()`(엔진 우회) 으로 한다.

## 핵심 개념

### 백그라운드 태스크
- **보내기**: `task.delay(*args, **kw)` / `task.apply_async(args=(…), kwargs={…}, wait_for=[future])` → `PrefectDistributedFuture(task_run_id)`. `task.map(…, deferred=True)` 는 future 목록. 서버에 `flow_run_id=None`, 상태 `Scheduled`, `state_details.deferred=True` 인 태스크 런이 생긴다. `wait_for` 는 `task_inputs.wait_for` 로 기록되고 앞 런이 끝난 뒤 시작한다.
- **받기**: `serve(*tasks, limit=10, timeout=None)`(= `task.serve()`) 가 `/task_runs/subscriptions/scheduled` 에 자기 `task_key` 들을 구독한다. 로그 `Subscribing to runs of task(s): add | boom | …`. `limit` 이 동시 실행 상한(ThreadPool). `timeout` 을 주면 그 뒤 돌아온다(같은 프로세스에서도 됨). `TaskWorker` 클래스는 async 컨텍스트 안에서만 만들 수 있다.
- **task_key** = `<함수 이름>-<소스 해시 8자리>` (예 `add-1d846af9`). 워커가 구독하지 않는 키의 런은 Scheduled 로 계속 남는다(코드가 바뀌면 키도 바뀐다는 뜻).
- **결과**: `future.result(timeout)` 은 TaskRunWaiter(웹소켓 이벤트) 로 완료를 기다린 뒤 결과 저장소에서 읽는다 → 보낸 쪽과 워커가 **같은 결과 저장소** 를 봐야 한다(여기선 같은 로컬 경로). `.delay()` 는 `persist_result` 를 켜지 않은 태스크도 결과를 저장한다. 실패하면 `result()` 가 예외를 다시 던진다. 타임아웃이면 `TimeoutError`.
- 상태: `Scheduled → Pending → Running → Completed`. 재시도는 워커 안에서 `Running → Retrying → Completed`(`run_count 2`, `AwaitingRetry` 없음). 로그는 `task_run_id` 로 API 에 남고 `flow_run_id` 는 None.
- **함정(3.9.9)**: `serve(..., status_server_port=…)` 는 uvicorn 이 `logging.dictConfig` 로 기존 핸들러를 닫으면서 Prefect `APILogWorker.flush` 를 이벤트 루프 안에서 불러 `RuntimeError: Cannot call APILogWorker.flush from the global event loop` 로 죽는다. 상태 서버 없이 쓴다.
- `future.result()` 가 돌아온 직후 API 의 태스크 런 상태가 아직 Running 일 수 있다(이벤트가 먼저 온다) → `wait_for`.

### 테스트 도구
- **`prefect_test_harness(server_startup_timeout=30)`**: 임시 디렉터리 SQLite + 서브프로세스 API 서버를 **임의의 빈 포트** 에 띄우고 `PREFECT_API_URL` 을 덮는다. 안에서 돈 런은 임시 서버에만 있고 나가면 설정이 복원된다(세션 픽스처로 쓰면 테스트 전체가 격리된 서버를 쓴다). 문서의 "8000~9000 포트" 는 현재 동작과 다르다.
- **`.fn()`**: 태스크/플로우의 원래 함수를 엔진 없이 부른다(런 없음). `get_run_logger()` 는 `MissingContextError` → `with disable_run_logger():`. 단 `flow.fn()` 안에서 부른 태스크는 평소대로 엔진을 거쳐 **플로우 없는 독립 태스크 런** 이 생긴다(백그라운드에서 만들어지니 바로 조회하면 Pending 일 수 있고, 서버 기록의 flow_run_id 엔 앞서 돈 플로우가 붙을 수 있다 — 1장 함정).
- **`caplog`**: `prefect.flow_runs`/`prefect.task_runs` 로거가 root 로 전파되므로 pytest `caplog.at_level(INFO)` 로 잡힌다.
- `prefect.testing.utilities`: `get_most_recent_flow_run(flow_name=)`(async), `assert_uses_result_storage(state, storage)`(async, client 주입), `assert_uses_result_serializer(state, serializer, client)`(async, client 직접 전달), `assert_blocks_equal`, `exceptions_equal`.

## 오해 → 실제
- **오해**: `persist_result` 를 안 켠 태스크를 `.delay()` 하면 `result()` 가 `MissingResult`.
  **실제**: 결과가 저장되어 돌려받는다 (`test_failure_retry_and_unpersisted_result`).
- **오해**: `task_key` 는 `<모듈>.<함수>-<해시>`.
  **실제**: `<함수 이름>-<해시 8자리>` (`test_delay_creates_deferred_task_run_without_worker`).
- **오해**: 워커 안 재시도는 `AwaitingRetry → Retrying`.
  **실제**: `Running → Retrying` (`test_failure_retry_and_unpersisted_result`).
- **오해**: `flow.fn()` 안의 태스크 호출은 플로우 컨텍스트가 없어 `MissingContextError`.
  **실제**: 독립 태스크 런으로 정상 실행 (`test_fn_bypasses_engine_and_run_logger`).
- **오해**: 테스트 하네스 포트는 8000~9000.
  **실제**: 임의의 빈 포트(예 57027) (`test_prefect_test_harness_runs_against_temporary_server`).
- **오해**: `status_server_port` 로 상태 서버를 띄울 수 있다.
  **실제**: 3.9.9 에선 로깅 충돌로 죽는다 (`test_status_server_port_crashes_in_3_9_9`).

## 대응 테스트
- [tests/test_15_background_tasks_testing.py](../tests/test_15_background_tasks_testing.py), 워커 스크립트 [flows/15_background_tasks.py](../flows/15_background_tasks.py)

## 참고
- 백그라운드 태스크: https://docs.prefect.io/v3/concepts/tasks#background-tasks , https://docs.prefect.io/v3/how-to-guides/workflows/run-background-tasks
- 웹앱 예제: https://docs.prefect.io/v3/advanced/background-tasks
- 테스트: https://docs.prefect.io/v3/how-to-guides/workflows/test-workflows
