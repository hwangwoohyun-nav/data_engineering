# 06. 동시 실행: task runner, futures, 동시성/속도 제한

**한 줄 요약**: 태스크는 `.submit()/.map()` 으로 task runner(기본 `ThreadPoolTaskRunner`) 에 넘길 때만 동시에 돈다. future 는 데이터 의존성과 실패 전파를 운반하고, 동시 실행 "수" 는 태그 제한(태스크 전용) 과 전역 동시성 제한(아무 코드) 으로 서버가 조정한다.

## 핵심 개념

### Task runner
| runner | 특징 |
|---|---|
| `ThreadPoolTaskRunner(max_workers=)` (기본) | 같은 프로세스의 스레드. 전역 변수 공유. `max_workers=1` 이면 순차 |
| `ProcessPoolTaskRunner(max_workers=, initializer=)` | 자식 프로세스(pid 가 다름). 전역 변수가 부모에 반영되지 않는다. CPU 작업/블로킹 타임아웃에 유리 |
| `DaskTaskRunner`/`RayTaskRunner` | 분산 (`prefect[dask]`/`prefect[ray]`) |
- 직접 호출(`task()`) 은 메인 스레드에서 블로킹 → 순차. async 태스크는 runner 없이 `asyncio.gather` 로 동시 실행.
- 서브플로우마다 새 task runner 가 만들어진다.

### Futures
- `submit` → `PrefectConcurrentFuture`(`.result(raise_on_failure=)`, `.wait(timeout)`, `.state`), `map` → `PrefectFutureList`(`.result()`, `.wait()`).
- `prefect.futures.wait(futs, timeout)` → `(done, not_done)` 집합, `as_completed(futs)` 는 끝나는 순서.
- **터미널 future 는 반드시 해석**해야 한다(반환/`.wait()`/`.result()`). 안 하면 경고가 뜨지만, task runner 가 플로우 종료 때 기다리므로 실제로는 태스크가 끝날 때까지 플로우 호출이 돌아오지 않는다.
- 의존성: future 를 인자로 넘기면 값으로 해석되고 상류가 끝날 때까지 기다린다. 데이터 없이 순서만 걸려면 `wait_for=[fut]`. 상류가 실패하면 하류는 실행되지 않고 `NotReady`(PENDING 계열) 상태로 끝나며 메시지에 "upstream" 이 적힌다. 무관한 태스크는 정상.
- `map`: 같은 길이 iterable 은 zip, 스칼라는 자동 고정, iterable 을 고정하려면 `unmapped()`, 키워드 인자 가능. 태스크 안에서 `.map` 중첩도 된다.

### 태그 기반 동시성 제한 (태스크 전용)
- `prefect concurrency-limit create <tag> <n>` (API `/concurrency_limits/`). 3.4.19+ 는 내부적으로 전역 제한 `tag:<tag>` 를 자동 생성한다.
- 태스크가 Running 에 들어갈 때 모든 태그에 슬롯이 있어야 한다. 없으면 `PREFECT_SERVER_TASKS_TAG_CONCURRENCY_SLOT_WAIT_SECONDS`(기본 30초, 이 주제 `prefect.toml` 1초) 뒤 재시도.
- 제한 0 은 "지연" 이 아니라 즉시 실패: `ConcurrencySlotAcquisitionError: Slots requested is greater than the limit` 로 플로우가 실패하고 태스크는 PENDING 에 남는다.

### 전역 동시성 제한 / 속도 제한 (아무 파이썬 코드)
- `prefect gcl create <name> --limit N [--slot-decay-per-second R]` (API `/v2/concurrency_limits/`).
- `with concurrency("name", occupy=1):` 블록 동안 슬롯 점유. 슬롯이 없으면 423 Locked 를 받고 쉬었다 다시 요청. 끝나면 `active_slots` 가 0 으로 돌아간다. 리스(기본 5분) 를 주기적으로 갱신하고, 프로세스가 죽으면 리스 만료로 회수.
- `active: false` 면 증가 요청은 200 이지만 점유하지 않아 제한 없이 진행. 없는 제한 이름은 경고만 내고 진행, `strict=True` 면 `ConcurrencySlotAcquisitionError: ... must be created before acquiring slots` (태스크 안이면 그 태스크만 실패한다 — 플로우가 다른 값을 반환하면 플로우는 COMPLETED, 02장 규칙).
- `rate_limit("name")` 은 `slot_decay_per_second` 가 있는 제한에서만 되고(없으면 예외), 초당 R 슬롯이 회복되는 속도로 **시작 빈도**를 제한한다.
- 다른 동시성 제어: work pool/queue/deployment 의 flow run 한도 (09~10장).

## 헷갈렸던 점 / 함정
- 전역 제한의 슬롯 획득은 호출당 오버헤드가 커서(리스 생성/갱신 스레드) 0.5초 태스크 4개가 limit 2 에서 ≈2.5초, 비활성이어도 비슷하다. 동작 검증은 시간이 아니라 "동시에 몇 개가 돌았나" 로 한다.
- 태그 제한에 걸린 태스크는 서버가 준 대기 시간(기본 30초) 뒤에야 재시도한다. 학습 서버는 1초로 줄였다.
- SQLite 서버는 동시 쓰기가 몰리면 가끔 `503 Service Unavailable` 을 돌려준다. 테스트 헬퍼 `api()` 는 503 을 잠깐 쉬고 다시 보낸다.
- `wait(futs, timeout=0.05)` 를 `as_completed` 뒤에 부르면 이미 끝난 future 가 done 에 들어간다 (순서 주의).
- `strict=True` 예외를 플로우 호출의 예외로 기대했는데 태스크 안에서 났고 플로우는 float 을 반환해 COMPLETED 였다. 태스크 상태를 봐야 한다.

## 오해 → 실제
- **오해**: 태그 제한 0 은 태스크를 FAILED 로 만든다.
  **실제**: 태스크는 PENDING 에 남고 플로우가 `ConcurrencySlotAcquisitionError` 로 실패한다 (`test_tag_based_concurrency_limit`).
- **오해**: limit 2 에서 0.5초 태스크 4개는 ≈1초에 끝난다.
  **실제**: 슬롯 획득 오버헤드로 ≈2.5초. 동시 실행 수(2) 만 보장된다 (`test_global_concurrency_limit_and_rate_limit`).
- **오해**: `strict=True` 로 없는 제한을 쓰면 플로우 호출이 예외를 던진다.
  **실제**: 태스크 런만 FAILED 이고 플로우는 COMPLETED (`test_global_concurrency_limit_and_rate_limit`).

## 대응 테스트
- [tests/test_06_concurrency.py](../tests/test_06_concurrency.py), 플로우 정의 [flows/06_concurrency.py](../flows/06_concurrency.py)

## 참고
- Task runners: https://docs.prefect.io/v3/concepts/task-runners
- 동시 실행 how-to: https://docs.prefect.io/v3/how-to-guides/workflows/run-work-concurrently
- 전역 동시성 제한: https://docs.prefect.io/v3/concepts/global-concurrency-limits , https://docs.prefect.io/v3/how-to-guides/workflows/global-concurrency-limits
- 태그 제한: https://docs.prefect.io/v3/concepts/tag-based-concurrency-limits , https://docs.prefect.io/v3/how-to-guides/workflows/tag-based-concurrency-limits
