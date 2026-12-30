# 05. 인덱스: B+tree, 보조 인덱스, 통계

한 줄 요약: InnoDB 테이블은 PK 순서의 B+tree(클러스터드 인덱스) 자체이고, 보조 인덱스는 **"키 열 + PK"** 만 담은 별도 B+tree 다. 그래서 보조 인덱스로 `SELECT *` 를 하면 행마다 PK 로 한 번 더 내려가고(2단계 탐색), PK 가 길면 모든 보조 인덱스가 같이 커진다. 옵티마이저는 **샘플링한 통계**(`mysql.innodb_index_stats`, 기본 20 페이지) 로 인덱스를 고르며, 인덱스가 있어도 범위가 넓으면(수십 %) 풀스캔을 택한다. 열을 식으로 감싸거나 타입이 다르면 인덱스를 못 쓴다.

## 핵심 개념

### 클러스터드 vs 보조 인덱스
- `INNODB_INDEXES`: PRIMARY 는 TYPE 3, N_FIELDS = 열 6 + `DB_TRX_ID` + `DB_ROLL_PTR` = 8; 보조 `ab` 는 N_FIELDS 3(a, b, id), `c` 는 2. 행 전체(pad 100 바이트) 는 PK 트리에만 있어 PRIMARY 가 `ab` 의 5배 넘게 크다.
- `SELECT a, b FROM u WHERE a = 5`(커버링, `Using index`) 와 `SELECT *` 는 같은 1000 행인데 후자의 버퍼 풀 페이지 요청이 3배 넘게 많다: 보조 인덱스 → PK 탐색이 행마다 일어나기 때문. `EXPLAIN FORMAT=TREE` 는 `Index lookup on u using ab (a = 5)`.
- 같은 `INT k` 인덱스라도 PK 가 `CHAR(36)` 이면 `INT` PK 때보다 페이지 수가 3배 넘는다(`innodb_index_stats` 의 `size` 97 vs 353). UUID 를 PK 로 쓰면 보조 인덱스 전부에 36 바이트씩 들어간다.

### 복합 인덱스 (a, b)
| 조건 | EXPLAIN |
|---|---|
| `a = 5` | `ref`, key_len 4 |
| `a = 5 AND b = 5` | `ref`, key_len 8 |
| `b = 5` | `ALL` (선두 열이 없다, leftmost prefix) |
| `a > 95 AND b = 5` | `range`, key_len 4, `Using index condition` (범위 뒤 열은 탐색에 못 쓰고 ICP 로 엔진 안에서 거른다) |
| `a > 5 AND b = 5` | `ALL` (95% 범위라 인덱스를 버린다) |
| `a = 5 ORDER BY b` | 정렬 없음 / `ORDER BY b DESC` 는 `Backward index scan` / `ORDER BY c` 는 `Using filesort` |
| `ORDER BY a LIMIT 10` | `type=index`, rows 10 |

- `count(*)` 는 **가장 작은 보조 인덱스**(`c`) 를 훑고, `max(a)` 는 `Select tables optimized away`(인덱스 끝만 본다).
- ICP(`Using index condition`) 는 인덱스에 있는 열의 나머지 조건을 스토리지 엔진이 PK 룩업 전에 평가하는 것. `s LIKE 'name1%'` 처럼 인덱스에 없는 열은 `Using where`(서버) 로 남는다.

### 옵티마이저가 인덱스를 안 쓰는 경우
- 범위가 넓다: `a > 10`(90%) 은 `possible_keys = ab` 인데 `ALL`, `a > 95`(4%) 는 `range`. `FORCE INDEX (ab)` 로 강제하면 쓴다. `c IN (1..7)`(70%) 도 `ALL`.
- 열이 식 안에 있다: `a + 0 = 5`, `upper(s) = 'NAME5'`(함수 인덱스가 없을 때), 앞 와일드카드 `LIKE '%ame5'`.
- 타입이 다르다: `s = 5`(문자열 열 = 정수) 는 행마다 숫자로 CAST 해 비교하므로 `ALL`. `s = 'name5'` 는 `ref`.

### 특별한 인덱스
- **내림차순** `(a, b DESC)`: `ORDER BY b DESC` 만이면 옵티마이저는 기존 인덱스의 `Backward index scan` 으로 충분하다고 보고, `ORDER BY a, b DESC` 처럼 방향이 섞일 때 DESC 인덱스가 정렬을 없앤다.
- **prefix** `s(5)`: key_len 22(utf8mb4 5글자 20 + 길이 2), 찾은 뒤 행에서 다시 비교(`Using where`), 커버링 불가.
- **함수 기반** `((upper(s)))`: 숨은 VIRTUAL 생성 열(`INNODB_VIRTUAL`, BASE_POS = s) 에 인덱스를 건 것. `information_schema.COLUMNS` 엔 안 보이고 `SHOW CREATE TABLE` 에 `KEY fn ((upper(s)))`.
- **invisible**: `ALTER INDEX c INVISIBLE` 이면 `ALL`, `optimizer_switch = 'use_invisible_indexes=on'` 세션에서만 쓴다 → 지우기 전 시험용. PK 는 `3522` 로 거부.
- **multi-valued** `((CAST(tags -> '$' AS UNSIGNED ARRAY)))`: `3 MEMBER OF (tags -> '$')` 가 `ref`, `JSON_OVERLAPS` 도 쓴다.
- **FULLTEXT ... WITH PARSER ngram**: `ngram_token_size = 2` 로 한국어를 2글자 토큰으로 쪼개 `MATCH ... AGAINST('인덱스')` 가 `type = fulltext`. `LIKE '%인덱스%'` 는 `ALL`.

### 통계
- `innodb_stats_persistent = ON`, 샘플 `innodb_stats_persistent_sample_pages = 20` 페이지. `mysql.innodb_index_stats` 의 `n_diff_pfx01/02/03`(선두 1/2/3 열의 distinct 추정), `n_leaf_pages`, `size`; `information_schema.STATISTICS.CARDINALITY` 가 그 값이다. 100 개 값인 `a` 가 101, 전부 다른 `s` 가 106542 처럼 **추정치**다. `ALTER TABLE u STATS_SAMPLE_PAGES = 1000` 으로 리프를 다 읽게 하면 정확히 100 / 100000.
- `innodb_stats_auto_recalc = ON`: 행의 10% 넘게 바뀌면 백그라운드 스레드가 다시 계산하는데 **즉시가 아니다**(20000 행 UPDATE 뒤 30초). 그 사이 `n_diff` 는 옛 값이다. 바로 맞추려면 `ANALYZE TABLE`(빠르다, 샘플만 읽는다). `innodb_table_stats.n_rows` 도 추정치(19911).

### 기타
- **index merge**: `s = 'name5' OR a = 5` 는 `index_merge` + `Using union(s,ab)` / 정렬이 필요하면 `sort_union`. 한쪽이 넓으면(`c = 1 OR a = 5`) 그냥 `ALL`.
- 유니크 인덱스에 NULL 은 몇 개든 들어간다(`UNIQUE (a)` 에 NULL, NULL, 1). 중복은 `1062 Duplicate entry '1' for key 'un.a'`.
- 사용 통계: `performance_schema.table_io_waits_summary_by_index_usage` 의 `COUNT_FETCH` 가 그 인덱스로 가져온 행 수(a = 7 조회 → +1000), 한 번도 안 쓴 인덱스는 `sys.schema_unused_indexes`.

## 헷갈렸던 점 / 함정
- `EXPLAIN` 기본 형식이 TREE 라 전통 열(type/key/Extra) 을 보려면 `EXPLAIN FORMAT=TRADITIONAL`.
- 함수 인덱스의 숨은 열은 `INNODB_COLUMNS` 에 이름으로 안 나온다(`INNODB_VIRTUAL` 로 존재만 확인).
- 통계 단정은 샘플이라 흔들린다(`n_diff_pfx02` 가 992~1004). 범위로 단정한다.

## 오해 → 실제
- 오해: `(a, b DESC)` 인덱스를 만들면 `a = 5 ORDER BY b DESC` 가 그걸 쓴다. → 실제: 기존 `(a, b)` 의 `Backward index scan` 을 유지한다. 방향이 섞인 `ORDER BY a, b DESC` 에서 차이가 난다 (`test_descending_prefix_and_functional_indexes`).
- 오해: 함수 인덱스의 숨은 생성 열은 `INNODB_COLUMNS` 에 `!hidden!…` 으로 보인다. → 실제: `INNODB_VIRTUAL` 에만 있다 (같은 테스트).
- 오해: 자동 통계 재계산은 10% 변경 직후 수 초 안에 된다. → 실제: 30초쯤 뒤였다. 그 전까진 `n_diff_pfx01 = 1` 그대로 (`test_statistics_are_sampled_and_recalculated`).
- 오해: index merge 의 Extra 는 항상 `Using union(...)`. → 실제: `sort_union` 도 있어 문자열 포함으로 봐야 했다 (`test_index_merge_unique_nulls_and_usage_stats`).

## 대응 테스트
- [tests/test_05_indexes.py](../tests/test_05_indexes.py)

## 참고
- 클러스터드/보조 인덱스: https://dev.mysql.com/doc/refman/26.10/en/innodb-index-types.html
- 복합 인덱스/leftmost prefix: https://dev.mysql.com/doc/refman/26.10/en/multiple-column-indexes.html , ICP: https://dev.mysql.com/doc/refman/26.10/en/index-condition-pushdown-optimization.html
- EXPLAIN 출력(type/Extra): https://dev.mysql.com/doc/refman/26.10/en/explain-output.html , ORDER BY 최적화: https://dev.mysql.com/doc/refman/26.10/en/order-by-optimization.html
- 내림차순 인덱스: https://dev.mysql.com/doc/refman/26.10/en/descending-indexes.html , 함수 인덱스/prefix: https://dev.mysql.com/doc/refman/26.10/en/create-index.html
- invisible 인덱스: https://dev.mysql.com/doc/refman/26.10/en/invisible-indexes.html , multi-valued: https://dev.mysql.com/doc/refman/26.10/en/create-index.html#create-index-multi-valued
- ngram 파서: https://dev.mysql.com/doc/refman/26.10/en/fulltext-search-ngram.html
- 영속 통계와 샘플링/자동 재계산: https://dev.mysql.com/doc/refman/26.10/en/innodb-persistent-stats.html
- index merge: https://dev.mysql.com/doc/refman/26.10/en/index-merge-optimization.html , `sys.schema_unused_indexes`: https://dev.mysql.com/doc/refman/26.10/en/sys-schema-unused-indexes.html
