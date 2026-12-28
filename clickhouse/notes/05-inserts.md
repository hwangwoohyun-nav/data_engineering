# 05. 적재: 포맷, 배치, async insert, 중복 제거

한 줄 요약: INSERT 는 **블록 단위** 로 파트가 되고 블록 단위로만 원자적이다. 입력 포맷은 70 종 넘게 받지만(`FORMAT CSV/JSONEachRow/Parquet/Native`) 규칙은 같다. 26.2 부터 **`async_insert` 가 기본으로 켜져** 서버가 작은 INSERT 들을 모아 파트 하나로 쓰고, 복제 안 하는 테이블의 **삽입 블록 중복 제거** 는 `non_replicated_deduplication_window` 를 켜야만 동작하며 "같은 블록" 의 기준은 행 순서까지 포함한 데이터 해시다.

## 핵심 개념

### 입력 포맷과 관대한 기본값
- HTTP 로 `INSERT INTO t FORMAT CSV` 를 query 에, 데이터를 본문에 보낸다. `JSONEachRow` 는 모르는 필드를 무시(`input_format_skip_unknown_fields = 1`), 빠진 필드는 기본값(`input_format_defaults_for_omitted_fields = 1`), 날짜는 `best_effort` 파싱이라 ISO 8601(`...T00:00:00Z`) 도 들어간다. `Parquet` 바이트도 그대로 (int64 → UInt32 처럼 타입은 변환된다). `NULL` 을 비 Nullable 열에 넣으면 기본값(`input_format_null_as_default = 1`).
- clickhouse-connect 의 `insert`/`insert_df`/`insert_arrow` 는 `Native` 포맷으로 간다. `input('a String, b String')` 테이블 함수로 입력을 SELECT 로 변환하며 넣을 수 있다. `VALUES` 에는 식(`upper('z')`, `now() - INTERVAL 1 DAY`) 도 된다.
- `INSERT … SELECT` 는 **위치** 로 맞춘다. 열 순서가 다르면 타입 오류(`Code: 6`) 또는 조용히 뒤바뀐 데이터. 열 목록 `INSERT INTO t (id, name)` 을 쓰는 습관.

### 원자성은 블록 단위
- 한 블록 안의 행 하나가 깨지면(`Code: 27 Cannot parse input … (at row 2)`) 그 INSERT 는 통째로 실패하고 아무 행도 안 들어간다. `input_format_allow_errors_num = 1` 을 주면 깨진 행만 버린다.
- 그러나 여러 블록짜리 `INSERT … SELECT` 는 블록마다 파트를 커밋하므로 중간에 실패하면 **앞 블록은 남는다**(300만 행 중 1,111,953행이 들어간 채 실패). 트랜잭션이 아니다. 실패 시 되돌리려면 파티션 DROP 이나 멱등 재시도(중복 제거) 로 설계한다.

### 삽입 블록 중복 제거 (멱등 재시도)
- 비복제 MergeTree 는 기본 `non_replicated_deduplication_window = 0` 이라 같은 블록을 두 번 넣으면 두 배가 된다. 테이블 설정으로 창(예: 100) 을 켜면 최근 100 블록의 해시를 기억해 **같은 블록을 조용히 버린다**. `system.part_log` 에는 `NewPart` 가 `error = 389, exception = 'The part was deduplicated'` 로 남는다.
- "같은 블록" = 데이터 바이트 해시. 포맷(`VALUES` vs Native) 이 달라도 같지만 **행 순서가 다르면 다른 블록** 이다. `insert_deduplication_token = 'tok'` 을 주면 데이터와 무관하게 토큰으로 판단한다(재시도용 id).
- `insert_deduplicate = 0` 은 Replicated 테이블용 설정이라 비복제 창에는 영향이 없다(16장에서 복제 테이블로 다시 본다).

### async insert: 26.2 부터 기본
- `async_insert = 1`, `wait_for_async_insert = 1` 이 기본이다(`system.settings_changes` 26.2 "Enable async inserts by default"). 서버가 INSERT 를 메모리 버퍼에 모았다가 `async_insert_busy_timeout_ms`(200ms, 적응형) 또는 `async_insert_max_data_size`(10MB) 에서 flush 한다. 스레드 20개가 동시에 1행씩 넣으면 파트 1~3개. `async_insert = 0` 으로 끄면 파트 20개.
- `wait_for_async_insert = 1` 이면 flush 가 끝나야 응답이 온다(기본). 0 이면 버퍼에 들어가자마자 응답이 오고 데이터는 잠시 뒤 보인다(실패도 못 돌려받는다).
- `system.asynchronous_insert_log` 에 요청마다 한 행, `flush_query_id` 로 어느 flush 에 묶였는지 본다. async 경로의 중복 제거는 `async_insert_deduplicate`(기본 0) 가 따로 있다.
- 그래서 01장의 "INSERT 마다 파트 하나" 는 정확히는 "**동기** INSERT 마다 파트 하나" 다. 01장 실험은 순차 INSERT 라 200ms 안에 겹치지 않아 파트가 따로 생겼다.

## 헷갈렸던 점 / 함정
- 26.2 이전 문서/블로그는 "async insert 를 켜라" 고 하지만 지금은 기본이다. 반대로 파트 수를 정확히 통제하려는 테스트/배치는 `async_insert = 0` 을 명시해야 한다.
- 중복 제거는 "같은 데이터" 가 아니라 "같은 블록" 이다. 재시도 때 배치 구성이 바뀌면(순서, 크기) 중복이 들어간다 → 토큰을 쓰거나 ReplacingMergeTree(06장).
- `INSERT SELECT` 실패 후 "아무것도 안 들어갔겠지" 는 틀리다. 파트 단위로 남는다.

## 오해 → 실제
- 오해: `async_insert` 는 기본 꺼져 있어서 켜야 배치가 된다. → 실제: 26.2 부터 기본 1. 동시 INSERT 20개가 파트 1~3개로 합쳐지는 것이 기본 동작이다.
- 오해: `insert_deduplicate = 0` 을 주면 그 INSERT 는 중복 제거를 건너뛴다. → 실제: 비복제 테이블의 `non_replicated_deduplication_window` 에는 영향이 없고 그대로 버려진다(`error 389`). 이 설정은 Replicated 테이블용이다.
- 오해: 깨진 행은 그 행만 빠진다. → 실제: 기본은 블록 전체 실패(`input_format_allow_errors_num = 0`).

## 대응 테스트
- [tests/test_05_inserts.py](../tests/test_05_inserts.py)

## 참고
- INSERT: https://clickhouse.com/docs/sql-reference/statements/insert-into
- 입력/출력 포맷: https://clickhouse.com/docs/interfaces/formats , 포맷 설정: https://clickhouse.com/docs/operations/settings/formats
- async insert: https://clickhouse.com/docs/optimize/asynchronous-inserts , 설정: https://clickhouse.com/docs/operations/settings/settings#async_insert
- 삽입 중복 제거: https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries , non_replicated_deduplication_window: https://clickhouse.com/docs/operations/settings/merge-tree-settings#non_replicated_deduplication_window
- input(): https://clickhouse.com/docs/sql-reference/table-functions/input
- system.asynchronous_insert_log: https://clickhouse.com/docs/operations/system-tables/asynchronous_insert_log
