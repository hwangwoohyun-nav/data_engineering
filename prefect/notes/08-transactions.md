# 08. 트랜잭션: rollback/commit 훅, commit_mode, 멱등 key, 격리

**한 줄 요약**: 모든 태스크 런은 트랜잭션 안에서 돈다. `with transaction():` 으로 여러 태스크를 묶으면 뒤의 실패가 앞서 STAGED 된 태스크의 `on_rollback` 을 돌리고, 성공하면 바깥이 끝날 때 한꺼번에 커밋(`on_commit`) 한다. `key` 를 주면 결과 저장소에 레코드가 남아 멱등 실행이 된다.

## 핵심 개념

### 생명주기
BEGIN(키 계산·조회, 레코드 있으면 이미 committed) → STAGE(결과 준비) → COMMIT(레코드 쓰기, `on_commit`) 또는 ROLLBACK(STAGE **이후** 오류, `on_rollback`).
- 롤백은 STAGE 된 것만 되돌린다. 실패한 태스크 자신은 STAGE 전이라 자기 `on_rollback` 이 돌지 않는다.
- 롤백된 태스크 런의 상태는 이름 `RolledBack`, 타입 COMPLETED.
- 훅: `@task_fn.on_rollback` / `@task_fn.on_commit` (인자 `txn`). 태스크 안에서 `get_transaction().set(k, v)` 로 둔 값을 훅이 `txn.get(k)` 로 읽는다. 태스크 안의 `with transaction()` 은 자식 트랜잭션: 부모 값은 읽히지만 자식에만 set 한 값은 태스크 훅에 안 보인다.
- 롤백 훅은 외부 부작용(파일/API) 을 **직접** 되돌려야 한다. Prefect 가 자동으로 되돌리진 않는다.

### commit_mode (`prefect.transactions.CommitMode`)
| 모드 | 동작 |
|---|---|
| `LAZY` (기본, 부모 없을 때) | 부모가 끝날 때 커밋. 같은 입력의 두 호출이 한 블록 안에 있으면 둘 다 실행된다(첫 결과가 아직 커밋 안 됨) |
| `EAGER` | 각 트랜잭션이 자기 블록을 나갈 때 바로 커밋. 두 번째 호출은 캐시를 읽는다. 뒤의 실패가 앞을 되돌리지 못하고 commit 훅도 이미 돌았다 |
| `OFF` | 자동 커밋 없음. `txn.stage(v)` 후 `txn.commit()` 을 부르면 커밋, 안 부르면 나갈 때 롤백 |
- 생략하면 부모 모드를 상속(태스크 런의 트랜잭션도 마찬가지). 명시하면 상속을 덮는다.
- `txn.read()` 는 key 가 있어야 `ResultRecord`(`.result` 속성) 를 돌려주고 key 없으면 None. 커밋 전/롤백 뒤 key 레코드를 읽으면 "Path … does not exist" ValueError.

### key 와 멱등성
- `transaction(key=…)` 은 커밋 때 결과 저장소(`PREFECT_LOCAL_STORAGE_PATH/<key>`) 에 레코드를 쓴다. 다음 런은 `txn.is_committed()` 가 True 라 일찍 빠질 수 있다. 다른 key 면 다시 실행.
- 기본 격리 `READ_COMMITTED`: 커밋된 레코드는 보이지만 "검사 → 커밋" 사이에 다른 실행이 끼어드는 걸 막지 못한다 (같은 key 태스크 2개를 동시에 submit 하면 둘 다 실행).
- `isolation_level=IsolationLevel.SERIALIZABLE` + `store=ResultStore(lock_manager=…)`: key 락을 잡아 하나만 실행하고 나머지는 락이 풀린 뒤 `already`. 락 매니저는 스레드 `MemoryLockManager`, 프로세스 `FileSystemLockManager`, 분산 `RedisLockManager`.

## 헷갈렸던 점 / 함정
- 문서의 "스레드 2개로 같은 플로우를 돌려 경쟁 조건을 본다" 예제는 3.9 에선 경쟁하지 않는다: 같은 프로세스에서 스레드가 동기 플로우를 동시에 부르면 두 번째 플로우 본문은 첫 플로우가 끝난 뒤 시작한다(`test_sync_flows_from_threads_do_not_overlap`). 경쟁은 한 플로우 안에서 태스크 2개를 `submit` 해야 보인다.
- `FileSystemLockManager` 를 같은 프로세스의 두 스레드가 쓰면 lock 파일을 `touch` 한 뒤 내용을 쓰는 사이에 다른 스레드가 빈 파일을 읽어 `ValueError: EOF while parsing` 이 난다. 스레드끼리는 `MemoryLockManager` 인스턴스를 공유한다.
- `ResultRecord.result` 는 메서드가 아니라 속성.
- 런 밖에서도 `transaction()` 을 쓸 수 있고 `get_transaction()` 은 활성 트랜잭션 또는 None.

## 오해 → 실제
- **오해**: `txn.read()` 는 커밋한 값을 항상 돌려준다.
  **실제**: key 가 없으면 레코드를 안 쓰므로 None (`test_manual_commit_with_commit_mode_off`).
- **오해**: 스레드 2개로 같은 key 의 플로우를 동시에 부르면 READ_COMMITTED 에서 둘 다 실행된다(문서 예제).
  **실제**: 두 번째 플로우는 첫 플로우가 끝난 뒤 시작해 `already`. 태스크 submit 으로 바꿔야 둘 다 실행 (`test_serializable_isolation_runs_once_under_contention`).
- **오해**: SERIALIZABLE 은 문서대로 `FileSystemLockManager` 면 된다.
  **실제**: 같은 프로세스 스레드에선 빈 lock 파일 파싱 오류. `MemoryLockManager` 로 바꿨다.

## 대응 테스트
- [tests/test_08_transactions.py](../tests/test_08_transactions.py), 플로우 정의 [flows/08_transactions.py](../flows/08_transactions.py)

## 참고
- Transactions: https://docs.prefect.io/v3/advanced/transactions
- Caching(격리/락): https://docs.prefect.io/v3/advanced/caching
