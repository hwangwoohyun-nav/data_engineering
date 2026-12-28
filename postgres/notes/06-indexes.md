# 06. 인덱스 종류와 선택

한 줄 요약: 인덱스는 "키 → 힙 ctid" 의 별도 구조이고, **플래너는 인덱스가 있어도 비용이 싸야 쓴다**(선택도, 테이블 크기, 열의 물리 상관관계). B-tree 가 기본이고(정렬·범위·접두사·18+ skip scan·INCLUDE·deduplication), 배열/jsonb 는 GIN, 범위/기하는 GiST, 큰 append 테이블의 상관관계 높은 열은 BRIN, `=` 만이면 Hash. `CONCURRENTLY` 는 쓰기를 막지 않지만 실패하면 invalid 인덱스를 남긴다.

## 핵심 개념

### B-tree 내부 (pageinspect)
- `bt_metap`: 메타 페이지(0) 가 `root`(10만 int → 페이지 3) 와 `level`(1 = 루트 + 리프) 을 가리킨다. `allequalimage = true` 면 deduplication 가능 타입.
- `bt_page_items(idx, n)`: 루트의 첫 항목은 키 없는 `−∞`(data `''`, 하향 링크 `(1,0)`), 리프 항목은 `(키, htid)` = 힙 ctid 하나. **deduplication**: 값이 10개뿐인 `grp` 인덱스는 같은 키의 ctid 를 `tids` 배열 하나(posting list) 로 합쳐 크기가 절반 이하.
- `amcheck` 의 `bt_index_check('idx', true)` 가 구조/순서/힙 대응을 검증한다 (문제 없으면 void).

### 플래너가 인덱스를 고르는 조건
- 1행(`id = 5`) → Index Scan, 거의 전부(`id > 10`) → Seq Scan. 중간(20%) 은 열에 따라 다르다: 물리 순서와 무관한 `rnd` 는 **Bitmap Index Scan → Bitmap Heap Scan**(ctid 를 모아 페이지 순으로 정렬해 힙을 한 번씩), `correlation = 1` 인 `id` 는 인덱스 순서 = 힙 순서라 그냥 Index Scan. `pg_stats.correlation` 이 이 판단을 좌우한다(7장).
- 1 페이지짜리 테이블은 인덱스가 있어도 Seq Scan(인덱스 페이지를 더 읽는 게 손해). `enable_seqscan = off` 로 강제 가능.
- 열에 연산을 씌우면(`id + 0 = 5`) 못 쓰고, 타입이 달라도 호환 연산자면(`id = 5::bigint`) 쓴다.
- 복합 `(grp, id)`: 접두사 `grp` 조건은 당연히 쓴다. **18+ skip scan**: 접두사 없이 `id = 500` 만 있어도 `grp` 가 10개 값이면 값마다 한 번씩(`Index Searches: 11`) 탐색해 인덱스를 쓴다. 접두사가 10만 값(`rnd`) 이면 skip 이 무의미해 인덱스 전체를 한 번에 훑는다(`Index Searches: 1`, 테이블보다 작아 Seq Scan 보단 싸다고 봄).
- `ORDER BY id LIMIT 10` 은 Sort 없이 Index Scan, DESC 는 `Index Scan Backward`.
- `INCLUDE (email)` 로 키가 아닌 열을 리프에 실으면(`indnkeyatts = 1`) `SELECT id, email WHERE id < 100` 이 **Index Only Scan** (VM 비트가 있어야 힙을 안 본다, 3장).
- 부분 인덱스 `WHERE status = 'active'` 는 1% 행만 담아 작고, 쿼리의 WHERE 가 술어를 함의할 때만 쓰인다(`status = 'done'` 엔 안 쓰임).
- 표현식 인덱스 `lower(email)` 은 쿼리에 **같은 식** 이 있어야 쓰이고, ANALYZE 뒤엔 `pg_stats` 에 그 식의 통계(`n_distinct = -1`) 도 생긴다.

### 다른 접근 방법 (access method)
- **Hash**: `=` 만. `email < 'User1'` 엔 못 쓴다. B-tree 보다 작고 긴 키에 유리.
- **GIN**(generalized inverted): 배열 `@>`, jsonb, 전문 검색. 항상 Bitmap 으로(`Recheck Cond`). `fastupdate = on`(기본) 이라 INSERT 는 **pending list** 에 쌓였다가(`gin_metapage_info.n_pending_pages`) VACUUM/`gin_pending_list_limit`/`gin_clean_pending_list()` 때 본 구조로 옮겨진다 — 쌓여 있는 동안 검색이 느려진다.
- **GiST**: range(`&&`), 기하, 전문 검색. `int4range` 의 겹침 검색.
- **BRIN**: `pages_per_range`(16) 마다 min/max 만 저장해 B-tree 의 1/50 미만. 물리 순서와 상관된 `id` 는 범위 1~2개(≤ 32 블록) 만 읽지만, 무작위 `rnd` 는 모든 범위가 걸려 **전 페이지 + recheck 9만 행** — append-only 시계열 같은 열에만. 같은 열에 B-tree 가 있으면 플래너는 그쪽을 쓴다.
- `pg_am`/`pg_indexes` 로 종류 확인. SP-GiST(트라이/쿼드트리), bloom(확장) 도 있다.

### CONCURRENTLY, invalid, 통계, REINDEX
- `CREATE INDEX` 는 `ShareLock`(쓰기 차단). `CONCURRENTLY` 는 `ShareUpdateExclusiveLock` 으로 쓰기를 허용하되 테이블을 두 번 스캔하고 트랜잭션 블록 밖에서만. **실패(중복 등) 하면 `pg_index.indisvalid = false` 인 인덱스가 남는다** — 플래너는 안 쓰지만 쓰기마다 유지 비용을 내므로 DROP 하고 다시 만든다.
- `pg_stat_user_indexes.idx_scan`/`idx_tup_read` 로 사용 횟수. `idx_scan = 0` 인데 크기가 큰 인덱스 = 지울 후보 (standby 에서 쓰는지도 확인).
- `REINDEX INDEX CONCURRENTLY` 는 새 인덱스를 만들어 바꿔치기하므로 oid 가 바뀐다. 3장의 bloat 해소용.

## 헷갈렸던 점 / 함정
- 같은 열에 B-tree 와 BRIN 이 있으면 BRIN 실험이 안 된다 (B-tree 를 고른다). 테스트는 BRIN 만 있는 테이블을 따로 만들었다.
- `tags @> ARRAY[3,5]` 의 정답을 `i % 7 = 3 AND i % 11 = 5` 로만 세면 절반이다 (`[i%7, i%11]` 이라 (5,3) 조합도 포함).
- void 함수 결과는 psycopg 에서 `None` 이 아니라 `''`.
- `int4range(i, i+5)` 는 상한 제외라 `[500,510)` 과 겹치는 i 는 496..509 의 14개.

## 오해 → 실제
- 오해: 복합 인덱스의 접두사가 고카디널리티면 `id` 단독 조건은 Seq Scan 이 된다. → 실제: 인덱스 전체 스캔(`Index Searches: 1`) 을 고른다. 테이블(텍스트 열 포함) 보다 인덱스가 작아서 (`test_composite_index_prefix_and_skip_scan`).
- 오해: `id BETWEEN 1 AND 20000`(20%) 은 Bitmap Scan 이다. → 실제: `correlation = 1` 이라 Index Scan. Bitmap 은 무작위 열 `rnd` 에서 (`test_planner_chooses_by_selectivity_and_table_size`).
- 오해: 루트 페이지 첫 항목의 `data` 는 NULL 이다. → 실제: 빈 문자열 `''` 에 하향 링크 `(1,0)`.
- 나머지(level 1·posting list, skip scan 11회, 부분/표현식 인덱스 조건, GIN pending list, BRIN 상관관계, CONCURRENTLY 실패 시 invalid, 1 페이지는 Seq Scan) 는 예측대로.

## 대응 테스트
- [tests/test_06_indexes.py](../tests/test_06_indexes.py)

## 참고
- 인덱스 장(종류, 복합, 부분, 표현식, INCLUDE, 사용 검사): https://www.postgresql.org/docs/19/indexes.html
- B-tree 내부(deduplication, skip scan): https://www.postgresql.org/docs/19/btree.html , GIN: https://www.postgresql.org/docs/19/gin.html , GiST: https://www.postgresql.org/docs/19/gist.html , BRIN: https://www.postgresql.org/docs/19/brin.html
- CREATE INDEX(CONCURRENTLY, invalid): https://www.postgresql.org/docs/19/sql-createindex.html , REINDEX: https://www.postgresql.org/docs/19/sql-reindex.html
- pageinspect(B-tree/GIN 함수): https://www.postgresql.org/docs/19/pageinspect.html , amcheck: https://www.postgresql.org/docs/19/amcheck.html
- `pg_stat_all_indexes`: https://www.postgresql.org/docs/19/monitoring-stats.html#MONITORING-PG-STAT-ALL-INDEXES-VIEW
- 플래너 비용/`enable_*`: https://www.postgresql.org/docs/19/runtime-config-query.html
