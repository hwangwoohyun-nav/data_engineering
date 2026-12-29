# 03. 옵티마이저와 통계

**한 줄 요약**: DuckDB 는 인덱스보다 **통계** 로 산다. 세그먼트마다 있는 min/max(zonemap) 로 row group 을 건너뛰고, 필터/프로젝션을 스캔까지 내리고, 작은 쪽을 해시 조인의 build 로 두며 build 쪽 값으로 probe 스캔에 동적 필터를 건다. ART 인덱스는 **동등 조건 point lookup** 에만 쓰이고 범위·집계에는 아무 도움이 안 된다. 2.0 프로파일의 `row_groups_scanned`/`rows_scanned` 가 이 모든 결정의 결과를 숫자로 보여준다.

## 핵심 개념

### zonemap 프루닝 (`test_zonemap_skips_row_groups_only_when_sorted`)
- 5M 행 = 41 row group. `where i between 1000000 and 1000100`(삽입 순서대로 정렬된 열) → `row_groups_scanned 1 / 41`, `rows_scanned 28,672`(2,048 의 배수 — 벡터 단위로 센다). 같은 조건을 난수 열 `r` 에 걸면 41/41, 5,000,000 행.
- 정렬돼 있지 않으면 zonemap 은 쓸모없다. 큰 테이블은 자주 거르는 열로 정렬해 넣는 것이 "인덱스" 다.
- `stats(col)` 스칼라 함수(2.0 은 struct): `min/max/has_null/approx_unique`. `duckdb_tables().estimated_size` 는 행 수.

### pushdown (`test_filter_and_projection_pushdown`)
- 서브쿼리·뷰·CTE 어느 것을 거쳐도 `TABLE_SCAN.extra_info` 에 `Filters: (i < 10)`, `Projections: k` 로 내려가고 row group 1 개만 읽는다.
- `SET enable_optimizer=false` 면 `FILTER` 연산자가 스캔 위에 남고 `rows_scanned 5,000,000`. "필터를 스캔에 내린다" 는 것은 zonemap 프루닝 + 필요한 열만 디코딩, 두 가지 이득이다.

### 조인 (`test_join_build_side_and_filters_from_build_side`)
- 해시 조인은 **작은 쪽을 build(오른쪽 자식)** 로 둔다. FROM 순서를 바꿔도 같다.
- `small.k` 가 0,7,...,63 이면 계획 단계에서 이미 `t` 스캔에 `Filters: (k <= 63)` 이 붙는다 (build 쪽 통계 max). 실행 중에는 `Dynamic Filters: (k IN (0, 7, 14, …, 63)) AND k IN PRF(k)` 가 붙는다 — build 가 끝나야 아는 실제 키 집합. 결과 5M → 50,000 행.

### ART 인덱스 (`test_art_index_helps_point_lookup_only`)
| 쿼리 | 인덱스 전 | 인덱스 후 |
|---|---|---|
| `where r = <값>` | Sequential Scan, 5,000,000 행 | **Index Scan**, `rows_scanned` = 일치 행 수, `row_groups_scanned 0` |
| `where r between 100 and 1100`(~1,000 행) | 전체 스캔 | 전체 스캔 (범위는 안 쓴다) |
| `sum(r)` | 전체 스캔 | 전체 스캔 |

- `EXPLAIN` 텍스트는 인덱스가 있어도 `Type: Sequential Scan` 이라고 쓴다. 인덱스 사용 여부는 **실행 때**(`EXPLAIN ANALYZE` 의 `Type: Index Scan`) 정해진다. 기준 설정: `index_scan_max_count 2048`, `index_scan_percentage 0.001`.
- 인덱스는 메모리(블록) 를 먹고 쓰기 때마다 갱신된다. PK/UNIQUE 제약도 ART 다. 분석 쿼리(집계/범위) 를 위해 만들 이유가 없다.

### IN 리스트 (`test_in_list_rewrites`)
- 연속 상수 `IN (1..10)` → `((i >= 1) AND (i <= 10))` 범위 필터(정확, FILTER 연산자 없음). 흩어진 리스트는 `optional: (i IN (…))` 로 스캔에 내려가는데(정렬하고 중복은 남긴다) **'optional' 은 zonemap 프루닝 전용** 이다: 값이 든 row group 3 개를 통째로(368,640 행) 올리고 정확한 비교는 위의 `FILTER: IN (...)` 연산자가 해서 8 행을 남긴다. 30 개가 넘어도 같다.

### 그 밖에
- `PREPARE p AS … $1` / `EXECUTE p(100)`, `duckdb_prepared_statements()`. Python 의 `execute(sql, [..])`/`$name` 바인딩도 같은 메커니즘.
- 집계 전략도 통계로: 그룹 키 범위가 작으면(`k` 0~999) `PERFECT_HASH_GROUP_BY`(배열 인덱싱), 넓으면(`r`) `HASH_GROUP_BY`.

## 헷갈렸던 점 / 함정
- 난수 열에 `r = 12345` 를 걸면 없는 값일 수 있다. 인덱스 테스트는 실제로 있는 값을 뽑아 쓴다.
- 동적 필터가 붙어도 `row_groups_scanned` 는 41 그대로다. 동적 필터는 row group 을 건너뛰는 게 아니라 벡터 안에서 거른다(모든 row group 에 0~999 가 다 있으니 어차피 못 건너뛴다).
- `EXPLAIN` 만 보고 "인덱스를 안 쓴다" 고 판단하면 틀린다. `EXPLAIN ANALYZE` 로 봐야 한다.

## 오해 → 실제
- **오해**: 인덱스가 있으면 `EXPLAIN` 에 Index Scan 이 보인다.
  **실제**: 계획은 Sequential Scan 이고 실행 프로파일에서만 Index Scan 이다 (`test_art_index_helps_point_lookup_only`).
- **오해**: 흩어진 IN 리스트는 세미 조인으로 바뀐다.
  **실제**: `optional: (i IN (...))` 로 스캔에 내려가 row group 프루닝에만 쓰이고, 행 단위 비교는 FILTER 연산자에 남는다. 연속 값만 범위 필터로 바뀐다 (`test_in_list_rewrites`).
- **오해**: 인덱스가 있으면 ~1,000 행짜리 좁은 범위 조건도 인덱스를 쓴다.
  **실제**: 범위 조건은 전체 스캔이다. 동등 조건만 쓴다.
- **오해**: 조인 쪽 필터는 전부 실행 중 동적으로 붙는다.
  **실제**: build 쪽 통계로 알 수 있는 `k <= 63` 은 계획 때 이미 정적 필터로 붙고, 정확한 키 집합만 동적이다 (`test_join_build_side_and_filters_from_build_side`).

## 대응 테스트
- [tests/test_03_optimizer.py](../tests/test_03_optimizer.py)

## 참고
- 옵티마이저 개요(성능 가이드): https://duckdb.org/docs/stable/guides/performance/indexing , https://duckdb.org/docs/stable/guides/performance/schema
- 인덱스(ART) 문서: https://duckdb.org/docs/stable/sql/indexes
- 프로파일 지표(`duckdb_available_metrics`): https://duckdb.org/docs/stable/dev/profiling
- 조인 순서/동적 필터(1.2 공지 "join filter pushdown"): https://duckdb.org/2025/02/05/announcing-duckdb-120
- `stats()` 함수: https://duckdb.org/docs/stable/sql/functions/utility
