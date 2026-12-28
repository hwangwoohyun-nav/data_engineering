# 10. 쿼리 실행: EXPLAIN, PREWHERE, query_log, 설정과 제한

한 줄 요약: ClickHouse 쿼리는 AST → 재작성된 SYNTAX → PLAN(논리 단계) → PIPELINE(스레드별 프로세서) 네 층으로 들여다볼 수 있고, 실행된 모든 쿼리는 `system.query_log` 에 읽은 행/바이트/메모리/ProfileEvents 와 "바뀐 설정" 까지 남는다. 설정은 사용자 프로필 → 세션(`SET`) → 쿼리(`SETTINGS`/HTTP 파라미터) 순으로 덮어쓰이며, `max_*` 제한은 기본이 `throw` 지만 `*_overflow_mode = 'break'` 로 부분 결과를 받을 수 있다.

## 핵심 개념

### EXPLAIN 네 종류
| | 보여 주는 것 | 예 |
|---|---|---|
| `EXPLAIN AST` | 파서 결과 트리 | `SelectWithUnionQuery (children 2) …` |
| `EXPLAIN SYNTAX` | 재작성된 SQL | `WHERE greater(dur, 990)` |
| `EXPLAIN PLAN` (기본) | 논리 단계. 위가 출력, 아래가 읽기 | `Limit → Sorting → Aggregating → ReadFromMergeTree (db.h)` |
| `EXPLAIN PIPELINE` | 프로세서 그래프와 병렬 수 | `AggregatingTransform × 2`, `MergingSortedTransform 2 → 1` |
| `EXPLAIN ESTIMATE` | 테이블별 (parts, rows, marks) | `(db, h, 1, 2000000, 245)` |
- `indexes = 1`(09장), `actions = 1`(식 세부) 등 옵션. `ORDER BY count() LIMIT 3` 은 PLAN 에 `Bucket top-K: 3 descending` 으로 집계 단계로 내려간다.
- clickhouse-connect 로 `EXPLAIN AST` 를 받으면 타입 헤더를 Native 로 못 읽는다 → `raw_query(..., fmt="TSVRaw")`.

### PREWHERE: 필터 열 먼저, 나머지는 통과한 행만
- `WHERE` 조건 가운데 싼 열의 조건을 옵티마이저가 자동으로 PREWHERE 로 옮긴다(`optimize_move_to_prewhere = 1`). `dur > 995` 로 거르면 200 바이트짜리 `big` 열은 통과한 행만 읽어 read_bytes 가 절반 이하. PLAN 에 `Prewhere filter column: …`.

### system.query_log
- 쿼리마다 `QueryStart` 와 `QueryFinish`(또는 `ExceptionWhileProcessing`) 행. `read_rows/read_bytes/result_rows/memory_usage/query_duration_ms`, 접근한 `tables/columns`, `ProfileEvents`(`SelectedMarks`, `SelectedParts`, …), `thread_ids`.
- `Settings` 맵엔 **기본값과 다른 설정만** 들어간다. `log_comment` 설정으로 쿼리에 꼬리표를 단다. 로그는 비동기(이 환경은 1초 flush, `SYSTEM FLUSH LOGS`).

### 설정의 계층
- `system.settings` 의 `changed`, `default`, `tier`. 우선순위: 프로필/사용자 기본 < `SET`(세션; HTTP 는 `session_id` 가 있어야 유지된다. clickhouse-connect 가 자동으로 붙인다) < 쿼리(`SETTINGS` 절, HTTP 파라미터). 같은 쿼리에서 둘 다 주면 `SETTINGS` 절이 이긴다.
- `readonly = 1` 은 쓰기 금지(`Code: 164`). HTTP 로 설정을 같이 보내면 1 이 2 처럼 처리돼 허용된다. 모르는 설정 이름은 `Code: 115`.

### 제한: throw 와 break
| 설정 | 넘으면 | break 모드 |
|---|---|---|
| `max_memory_usage` | 241 `MEMORY_LIMIT_EXCEEDED` | 없음 (대신 external group by/sort) |
| `max_rows_to_read` | 158 | `read_overflow_mode = 'break'` → 읽은 데까지의 부분 결과 |
| `max_execution_time` | 159 | `timeout_overflow_mode = 'break'` |
| `max_result_rows` | 396 | `result_overflow_mode = 'break'` → **블록 단위** 라 10행이 그대로 온다 |
- `max_bytes_before_external_group_by`(+ `max_bytes_ratio_before_external_group_by = 0`) 를 주면 해시 테이블을 디스크에 쏟고 합친다(`ExternalAggregationWritePart`/`ExternalAggregationMerge`). 결과는 같다.
- analyzer 는 서브쿼리에서 안 쓰는 열을 지운다. `SELECT count() FROM (SELECT groupArray(big) …)` 은 groupArray 를 아예 안 돌리므로 메모리 실험은 그 열을 써야 한다.

### 스레드
- `max_threads` 기본 `auto(코어 수)`. 1 → 8 로 올리면 `thread_ids` 가 1 → 9(주 스레드 + 8) 이고 GROUP BY 는 스레드마다 해시 테이블을 가져 메모리도 몇 배. PIPELINE 의 `× N` 이 그 수.

### 집계 함수 결합자와 근사 함수
- 결합자: `-If`(`countIf(dur > 990)`), `-Array`(`sumArray`), `-State`/`-Merge`(08장, `finalizeAggregation`), 겹쳐 쓸 수 있다(`groupArrayIf`).
- 근사: `uniq`/`uniqCombined`/`uniqHLL12` 는 10만 유니크에서 2% 안, `uniqExact` 가 정확. `quantile` 은 표본(reservoir) 기반 근사(Float64 반환) 라 `quantileExact`(열 타입 반환) 와 어긋날 수 있다 (10만 행 중앙값에서 우연히 같은 적도 있어 "다르다" 로 단정하지 않는다). `topK`, `argMax/argMin`, `any/anyLast`.
- `GROUP BY ROLLUP/CUBE/GROUPING SETS`, `WITH TOTALS`.

### 쿼리 캐시
- `use_query_cache = 1` 로 **쿼리마다 opt-in**. 첫 실행 miss(200만 행), 두 번째 hit(read_rows 1). `system.query_cache`, `SYSTEM DROP QUERY CACHE`. `now()` 같은 비결정 함수가 있으면 기본은 `Code: 704` 오류(`query_cache_nondeterministic_function_handling`). 09장의 condition cache(어느 granule 이 맞았나) 와는 별개다.

### 실행 중 쿼리
- `system.processes` 로 보고 `KILL QUERY WHERE … [SYNC]`. 죽은 쪽은 `Code: 394 QUERY_WAS_CANCELLED` 를 받고 query_log 엔 `ExceptionWhileProcessing 394`.

## 헷갈렸던 점 / 함정
- `FORMAT Null` 로 결과 없이 돌리고 싶을 때 clickhouse-connect 의 `query()` 는 `FORMAT Native` 를 덧붙여 문법 오류가 난다. `command()` 로 보낸다.
- `max_result_rows` 의 break 는 행 수가 아니라 블록 경계에서 끊는다.
- 같은 세션 안에서 `SET` 한 값은 다음 테스트로 샌다. 되돌린다.

## 오해 → 실제
- 오해: `readonly = 1` 사용자는 쿼리 설정을 바꿀 수 없다. → 실제: HTTP 인터페이스에서 설정을 파라미터로 보내면 허용된다(서버가 1 을 2 로 다룬다). 네이티브에선 금지.
- 오해: `result_overflow_mode = 'break'` 면 정확히 `max_result_rows` 행만 온다. → 실제: 블록 단위로 멈추므로 작은 결과는 전부 온다.

## 대응 테스트
- [tests/test_10_query_execution.py](../tests/test_10_query_execution.py)

## 참고
- EXPLAIN: https://clickhouse.com/docs/sql-reference/statements/explain
- PREWHERE: https://clickhouse.com/docs/sql-reference/statements/select/prewhere
- system.query_log: https://clickhouse.com/docs/operations/system-tables/query_log
- 설정 개요/제한: https://clickhouse.com/docs/operations/settings/overview , https://clickhouse.com/docs/operations/settings/query-complexity
- 쿼리 캐시: https://clickhouse.com/docs/operations/query-cache
- 결합자: https://clickhouse.com/docs/sql-reference/aggregate-functions/combinators , uniq 계열: https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniq
- KILL: https://clickhouse.com/docs/sql-reference/statements/kill
