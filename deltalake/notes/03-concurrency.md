# 03. 동시 쓰기와 낙관적 동시성 제어

**한 줄 요약**: Delta 에는 락 서버가 없다. writer 는 자기가 읽은 스냅샷(버전 N) 기준으로 파일을 쓴 뒤 `_delta_log/N+1.json` 을 "없을 때만 생성" 으로 커밋한다. 누가 먼저 N+1 을 만들었으면 그 커밋을 읽어 **내 작업과 충돌하는지 검사** 하고, 안 하면 N+2 로 재시도, 하면 `CommitFailedError`.

## 핵심 개념
- **낙관적 동시성 (OCC)**: 읽기 → 쓰기(파일 생성) → 커밋 시도 → 충돌 검사/재시도. 쓰기 단계에서는 누구도 막지 않는다. 충돌은 커밋 순간에만 판단.
- **원자적 생성**: 로컬 FS 는 atomic rename, S3 는 conditional put(또는 DynamoDB 락, 13장). 같은 이름의 로그 파일이 두 번 만들어지는 일은 없다. 선점된 이름은 그 자체로 하나의 버전이 된다.
- **충돌 규칙 (delta-rs 가 실제로 적용한 것)**:
  | 먼저 커밋된 것 | 내가 하려는 것 | 결과 |
  |---|---|---|
  | append | append | 재시도 후 성공 (버전만 밀린다) |
  | append | delete | 성공 (내가 읽은 파일은 그대로다) |
  | overwrite | append | **실패**: "a concurrent transaction deleted data this operation read" |
  | delete (같은 파일) | delete | **실패** (같은 파일을 둘 다 다시 쓰려 함) |
- **재시도**: `CommitProperties(max_commit_retries=N)`. 기본은 넉넉히 재시도하고 `operationMetrics.num_retries` 에 남는다. 0 이면 경쟁에서 진 쪽이 바로 `CommitFailedError`.
- **격리 수준**: Delta 기본 `WriteSerializable`. 이 모드는 "blind append 는 다른 트랜잭션과 충돌하지 않는다" 가 핵심. delta-rs 1.7 은 append 가 overwrite 와 겹치면 보수적으로 거부했다 (Spark 와 다를 수 있다 — 아래 함정).
- **실패의 비용**: 커밋에 실패해도 이미 쓴 parquet 은 디스크에 남는다(로그가 가리키지 않을 뿐). vacuum 이 치운다.

## 실습 순서
```bash
cd deltalake
uv run pytest tests/test_03_concurrency.py -v
# 터미널 두 개에서 같은 테이블에 append 를 반복해 보고 history 의 num_retries 를 본다
uv run python -c "
from deltalake import DeltaTable; print([h['operationMetrics'].get('num_retries') for h in DeltaTable('/tmp/t').history()])"
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) 선점된 로그 파일 이름은 "락 실패" 가 아니라 "이미 있는 커밋"** 이다. 빈 `1.json` 을 손으로 만들어 두고 쓰면 에러가 날 줄 알았는데, writer 는 버전 1 로 읽고 2 를 썼다. 즉 로그 파일 이름 = 버전 번호 = 락이다.
- `append` 라고 늘 안전한 게 아니다. 먼저 커밋된 것이 `overwrite` 면 delta-rs 는 append 도 거부한다. "그 사이 테이블이 통째로 바뀌었는데 내 append 가 의미 있나" 를 확신할 수 없어서다. 배치 재적재(overwrite)와 스트리밍 append 를 한 테이블에 섞으면 이 에러를 본다.
- `DeltaTable` 객체는 **만든 시점의 스냅샷** 을 들고 있다. 오래 살아 있는 객체로 쓰면 매번 재시도 비용이 든다. 쓰기 직전에 새로 만들거나 `update_incremental()` 을 부른다.
- 스레드 8개 동시 append 는 전부 성공하지만 `num_retries` 가 5, 4, 3 … 으로 쌓였다. writer 수가 많으면 재시도 폭증 → 커밋을 묶거나(마이크로배치) 단일 writer 로.
- 충돌 에러 메시지의 "Help: This transaction's query must be rerun" 이 정답이다. 재시도는 **읽기부터** 다시 해야 한다 (쓴 파일을 그대로 다시 커밋하면 안 된다).

## 오해 → 실제 (테스트로 확인)
- **오해**: 옛 스냅샷으로 append 하면 "버전이 바뀌었다" 고 거부된다.
  **실제**: 자동으로 다음 버전에 재시도해 성공한다. 양쪽 데이터 모두 남는다. (`test_stale_append_after_append_is_rebased_not_rejected`)
- **오해**: append 는 어떤 경우에도 충돌하지 않는다.
  **실제**: 먼저 overwrite 가 있었으면 `CommitFailedError`. (`test_append_after_a_concurrent_overwrite_is_rejected`)
- **오해**: 같은 테이블에 delete 두 개가 동시에 오면 둘 다 들어간다.
  **실제**: 같은 파일을 건드리면 두 번째가 실패. 다른 파일(append 뒤 delete)이면 성공. (`test_two_deletes_on_the_same_rows_conflict_but_delete_after_append_does_not`)
- **오해**: 로그 파일 이름이 선점돼 있으면 쓰기가 실패한다.
  **실제**: 그 버전을 읽고 다음 번호로 쓴다. (`test_the_log_file_name_is_the_version_and_the_lock`)

## 스스로 답해볼 질문
1. 파티션 `day=1` 만 overwrite 하는 writer 와 `day=2` 에 append 하는 writer 는 충돌하나? (08장 predicate overwrite)
2. S3 는 왜 오래 "같은 이름 두 번 생성" 을 막지 못했고, 지금은 어떻게 해결하나? (conditional put, DynamoDB lock)
3. 재시도 중인 writer 가 쓴 parquet 은 언제 누가 지우나?

## 대응 테스트
- [tests/test_03_concurrency.py](../tests/test_03_concurrency.py)

## 참고
- Delta 동시성 제어 (격리 수준, 충돌 표): https://docs.delta.io/latest/concurrency-control.html
- delta-rs CommitProperties / max_commit_retries: https://delta-io.github.io/delta-rs/api/delta_writer/
- 프로토콜: Transaction Identifiers / Commit 과정 — https://github.com/delta-io/delta/blob/master/PROTOCOL.md#delta-log-entries
- delta-rs S3 locking / conditional put: https://delta-io.github.io/delta-rs/integrations/object-storage/s3/
