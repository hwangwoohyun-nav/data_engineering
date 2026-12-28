# 02. 정렬 키와 희소 기본 인덱스

한 줄 요약: MergeTree 의 `ORDER BY` 는 정렬 순서이자 **기본 인덱스** 다. 데이터는 파트 안에서 그 순서로 놓이고, 8192행(granule) 마다 첫 행의 키값 한 줄만 인덱스(`primary.cidx`, 메모리 상주) 에 적힌다. 그래서 인덱스는 "행을 찾는" 게 아니라 **"읽지 않아도 되는 granule 을 건너뛰는"** 도구이고, 키의 **접두사** 로 필터할 때만 제대로 듣는다.

## 핵심 개념

### granule, mark, 인덱스 크기
- 100만 행 파트는 granule 123개 + 끝 마크 = `marks = 124`. 인덱스 항목은 granule 당 하나라 `(UInt32, DateTime)` 키면 메모리 992바이트. 10억 행이라도 수 MB 다.
- `mergeTreeIndex(db, table)` 테이블 함수로 인덱스 내용을 직접 본다: `mark_number`, `rows_in_granule`, 키 열 값.
- `index_granularity`(기본 8192) 를 1024 로 줄이면 점 조회가 1024행만 읽지만 마크/인덱스가 8배 커진다.
- `ORDER BY tuple()` 은 인덱스가 없다 → 어떤 필터도 전체 스캔.

### 어떤 필터가 인덱스를 타나 (`EXPLAIN indexes = 1`, `summary.read_rows`)
| 필터 | 알고리즘 | 읽은 granule (123 중) |
|---|---|---|
| `user_id = 7` (첫 키 열) | binary search | 2 |
| `user_id = 7 AND ts < …` | binary search | 1 |
| `ts < …` (두 번째 키 열만) | generic exclusion search | 101 |
| `dur = 7` (키 아님) | 없음 | 123 |
- 접두사 조건은 인덱스를 이진 탐색한다. 두 번째 열만 주면 **generic exclusion search** 로 "이 granule 범위 안에서 첫 열이 바뀌지 않으면서 둘째 열이 조건 밖" 인 것만 뺀다. 첫 열 카디널리티가 낮을수록 잘 듣고, 높으면 사실상 전체 스캔이다.
- 키 열에 **단조 함수** 를 씌우면 조건이 키 범위로 변환된다 (`toDate(ts) = …` 는 인덱스 사용, `toHour(ts) = 3` 은 비단조라 못 쓴다).

### 키 설계: 카디널리티 낮은 열을 앞에
- `(site, uid, ts)` vs `(uid, site, ts)` 에 같은 200만 행을 넣고 비교: `site = 2` 는 앞에 있으면 1/4 만 읽고, 뒤에 있으면 전체(200만). `uid = 123` 은 `(site, uid, …)` 에서도 generic exclusion 으로 site 4구간 × granule 1개 = 32,768행만 읽는다. 둘 다 주면 어느 순서든 8192.
- 그래서 "자주 필터하는 낮은 카디널리티 열 → 높은 카디널리티 열" 순으로 둔다. 뒤 열은 generic exclusion 덕에 아주 못 쓰이진 않는다.

### PRIMARY KEY ≠ ORDER BY
- `PRIMARY KEY user_id ORDER BY (user_id, ts)` 처럼 인덱스 열을 정렬 키의 **접두사로 줄일 수** 있다 (`primary_key_bytes_in_memory` 절반). 접두사가 아니면 `Code: 36 Primary key must be a prefix of the sorting key`. SummingMergeTree 처럼 정렬 키는 길고 인덱스는 짧게 두고 싶을 때 쓴다.

### 인덱스 밖의 지름길
- `SELECT count() FROM t` 는 `Optimized trivial count` 로 파트의 `count.txt` 를 더해 1행만 읽는다. `optimize_trivial_count_query = 0` 으로 꺼도 **암묵 프로젝션 `_minmax_count_projection`** 이 받아서 여전히 1행이다. 진짜 스캔을 보려면 `optimize_use_implicit_projections = 0` 까지 꺼야 한다.
- `ORDER BY <정렬 키> LIMIT n` 은 `optimize_read_in_order` 로 첫 granule 만 읽는다. 다른 열로 정렬하면 전체를 읽는다.

## 헷갈렸던 점 / 함정
- "인덱스가 있다" 와 "그 열로 필터하면 빠르다" 는 다르다. 키의 두 번째 열만 쓰는 필터는 거의 전체 스캔이다 → 그런 쿼리가 많으면 프로젝션(08장) 이나 스킵 인덱스(09장).
- B-tree 처럼 점 조회가 1행만 읽지 않는다. 최소 granule 하나(8192행) 는 읽고 경계가 걸리면 2개.

## 오해 → 실제
- 오해: 정렬 키의 두 번째 열만으로 필터하면 인덱스를 전혀 못 쓴다. → 실제: generic exclusion search 로 일부 granule(123 중 22개) 은 건너뛴다. 다만 첫 열 카디널리티가 낮을 때만 의미 있다.
- 오해: `optimize_trivial_count_query = 0` 이면 `count()` 가 전체를 읽는다. → 실제: 암묵 프로젝션 `_minmax_count_projection` 이 1행으로 답한다. `optimize_use_implicit_projections = 0` 도 꺼야 전체 스캔이다.

## 대응 테스트
- [tests/test_02_primary_index.py](../tests/test_02_primary_index.py)

## 참고
- 기본 인덱스 심층 가이드: https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes
- 정렬 키 선택: https://clickhouse.com/docs/best-practices/choosing-a-primary-key
- EXPLAIN: https://clickhouse.com/docs/sql-reference/statements/explain
- mergeTreeIndex: https://clickhouse.com/docs/sql-reference/table-functions/mergeTreeIndex
- MergeTree(PRIMARY KEY/ORDER BY/index_granularity): https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree
