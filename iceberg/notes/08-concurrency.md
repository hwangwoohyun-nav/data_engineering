# 08. 트랜잭션과 낙관적 동시성

한 줄 요약: 커밋은 "내가 읽은 metadata.json 이 아직 현재인가(요구조건) → 새 metadata.json 쓰기 → 카탈로그 포인터 교체" 의 낙관적 동시성 제어다. **pyiceberg 0.12 는 충돌 시 기본으로 4번까지 refresh 하고 변경을 다시 적용(rebase)** 하므로 append 끼리는 서로 기다리지 않고 합쳐지고, 데이터가 겹치는 delete/overwrite 는 `ValidationException` 으로 막힌다.

## 핵심 개념

- **트랜잭션**: `with t.transaction() as tx: tx.append(...); tx.append(...); tx.set_properties(...); tx.update_schema()...commit()`. 블록을 나갈 때 **metadata.json 한 번** 쓰고 포인터를 한 번 바꾼다. 스냅샷은 append 마다 생기지만 외부에는 한꺼번에 보인다. 블록 안에서 예외가 나면 아무것도 커밋되지 않는다 (단, 이미 쓴 parquet 은 고아 파일로 남는다).
- **요구조건 (requirements)**: append 는 "main 브랜치가 내가 본 스냅샷을 가리킬 것", 스키마 변경은 "current-schema-id 가 같을 것" 같은 조건을 커밋에 붙인다. 카탈로그가 현재 metadata 와 비교해 틀리면 `CommitFailedException: Requirement failed: ...`.
- **자동 재시도**: 테이블 속성 `commit.retry.num-retries`(기본 4), `commit.retry.min-wait-ms`(100), `max-wait-ms`(60000), `total-timeout-ms`(1800000). 실패하면 경고 로그 `Commit failed due to a concurrent update, retrying (1/4) in 103 ms` 를 남기고 `refresh()` 뒤 같은 변경을 현재 상태 위에 다시 적용한다. 그래서 오래된 `Table` 객체로 append 해도 성공하고 새 스냅샷의 parent 는 상대의 커밋이다.
- **겹치는 변경은 재시도해도 실패**: 상대가 `id < 5` 를 지우며 파일을 재작성해 `id 5..9` 짜리 새 파일이 생겼는데 내가 `id >= 5` 를 지우려 하면 `ValidationException: Added data files were found matching the filter`. `refresh()` 후 다시 하면 된다. 서로 다른 파일을 지우는 delete 는 재시도로 통과한다.
- **오래된 객체의 읽기**: 커밋이 성공해도 **다른** 객체는 여전히 옛 metadata.json 을 본다. `refresh()` 전까지 count 가 다르다.
- **재시도를 끄면** (`num-retries=0`) 옛날 방식: `CommitFailedException` 을 받고 직접 `refresh()` + 재시도. 두 프로세스가 각각 20번 append 해도 한 건도 안 잃고 sequence number 1..40 이 빈틈없다.
- 실패한 커밋은 metadata.json 을 쓰지 않는다 (요구조건 검사가 먼저). parquet 은 이미 썼으므로 고아 파일.

## 실습 순서

1. 트랜잭션에 append 둘 + 속성 + 스키마 변경을 묶고 metadata.json 수를 센다. 예외를 던져 롤백을 본다.
2. 두 `SqlCatalog` 인스턴스에서 같은 테이블을 열어 한쪽이 append 한 뒤 다른 쪽이 append — 로그에서 재시도를 확인.
3. `commit.retry.num-retries=0` 테이블에서 같은 일 → `CommitFailedException`, refresh 후 성공.
4. 겹치는 delete / 안 겹치는 delete.
5. `ProcessPoolExecutor` 로 두 프로세스가 재시도 루프를 돌며 append.

## 헷갈렸던 점 / 함정

- 재시도 로그는 `logging.warning` 이라 pytest 의 `caplog` 로 잡는다.
- 스키마가 바뀐 뒤 옛 스키마(`name`)로 쓴 append 도 rebase 되어 성공한다. parquet 에는 `name` 으로 쓰였지만 열 ID 2 라 `nick` 으로 읽힌다 (03장). "스키마가 바뀌면 옛 writer 는 실패한다" 는 보장은 없다 — 열을 **지운** 경우는 어떻게 되는지 별도 확인이 필요.
- `ProcessPoolExecutor` 에 넘기는 함수는 모듈 수준이어야 한다. sqlite 카탈로그는 프로세스마다 새 연결을 만든다 (`reopen`).
- 같은 프로세스 안에서 같은 `Table` 객체를 두 스레드가 쓰는 건 다른 문제(객체 내부 상태 공유)다. 여기선 다루지 않았다.

## 오해 → 실제

- 오해: 오래된 `Table` 객체로 커밋하면 `CommitFailedException` 이 난다. → 실제: 기본값은 4번 자동 재시도(refresh + 재적용) 라 성공한다. 예외는 `num-retries=0` 일 때만.
- 오해: 요구조건 검사에서 떨어져도 새 metadata.json 은 써 버린 뒤 포인터 교체만 실패한다. → 실제: 검사가 먼저라 metadata.json 은 쓰지 않는다. parquet 만 고아로 남는다.
- (맞은 예측) 트랜잭션 = metadata.json 한 번. 예외 시 커밋 없음. 두 프로세스 동시 append 는 재시도로 무손실.

## 스스로 답해볼 질문

- 두 프로세스가 같은 테이블에 동시에 append 하면? → 한쪽이 먼저 포인터를 바꾸고, 다른 쪽은 요구조건 실패 → refresh → 상대 커밋 위에 다시 append. 둘 다 남는다.
- 락은 어디에 있나? → 없다. 카탈로그의 포인터 교체가 원자적(sqlite 의 UPDATE ... WHERE metadata_location = 옛값)이면 충분하다. 11장 REST 카탈로그도 같은 원리.
- Delta Lake 와 비교하면? → Delta 는 `_delta_log/N.json` 파일 생성의 원자성에 기댄다(S3 에선 conditional put). Iceberg 는 카탈로그가 그 역할을 한다 (13장).

## 대응 테스트

- [tests/test_08_concurrency.py](../tests/test_08_concurrency.py)

## 참고

- 스펙 — Optimistic concurrency / Commit requirements: https://iceberg.apache.org/spec/#optimistic-concurrency
- 테이블 속성 `commit.retry.*`: https://iceberg.apache.org/docs/latest/configuration/#table-behavior-properties
- pyiceberg Transaction API: https://py.iceberg.apache.org/api/#transactions
