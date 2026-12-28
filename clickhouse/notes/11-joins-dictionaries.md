# 11. 조인과 딕셔너리

한 줄 요약: ClickHouse 의 기본 조인은 **오른쪽 테이블 전체를 메모리 해시 테이블로 올리는** 해시 조인이다. 26.x 는 플래너가 작은 쪽을 알아서 오른쪽으로 바꾸고(`query_plan_join_swap_table = auto`), 메모리 한도에 닿으면 grace hash 로 바꿔 디스크를 쓴다. 자주 쓰는 차원 테이블은 **딕셔너리** 로 메모리에 상주시키면 조인을 `dictGet` 한 번 또는 `DirectKeyValueJoin` 으로 바꿀 수 있다.

## 핵심 개념

### 오른쪽이 빌드 쪽이다
- `products(1만) JOIN fact(500만)` 처럼 큰 테이블을 오른쪽에 쓰면 500만 행 해시 테이블(약 100MB) 을 만든다. 기본 `auto` 는 플랜 단계에서 작은 `products` 를 오른쪽으로 바꿔 16MB 로 끝낸다. `query_plan_join_swap_table = 'false'` 로 끄거나 `'true'` 로 강제할 수 있다. `EXPLAIN PLAN` 에서 마지막 `ReadFromMergeTree` 가 오른쪽(빌드) 이다.
- 한도: `max_bytes_in_join`/`max_rows_in_join` 을 넘으면 `Code: 191`. `max_memory_usage` 에 닿으면 26.x 의 `SpillingHashJoin` 이 `GraceHashJoin` 으로 전환해(`JoinSpillingHashJoinSwitchedToGraceJoin`) 디스크 버킷으로 끝낸다(`max_bytes_ratio_before_external_join = 0.5`).

### 알고리즘 (`join_algorithm`, 기본 `direct,hash,inequality`)
| 값 | PLAN 의 Algorithm | 언제 |
|---|---|---|
| `hash`/`parallel_hash` | `SpillingHashJoin(HashJoin)` | 기본. 오른쪽이 메모리에 들어갈 때 |
| `grace_hash` | `GraceHashJoin` | 오른쪽이 커서 버킷으로 나눠 디스크 |
| `full_sorting_merge` | `FullSortingMergeJoin` | 양쪽 다 커서 정렬 병합(정렬 키면 유리), ASOF 도 지원 |
| `partial_merge` | `PartialMergeJoin` | 오른쪽을 정렬 블록으로 |
| `direct` | `DirectKeyValueJoin` | 오른쪽이 딕셔너리/키-값 저장소면 조회로 대체 |

### 조인 종류와 엄격도
- `INNER/LEFT/RIGHT/FULL/CROSS` 에 더해 `ANY`(오른쪽 첫 짝 하나), `SEMI`(짝 있는 왼쪽 행만), `ANTI`(짝 없는 왼쪽 행만), `ASOF`, `PASTE`(행 번호로 나란히 붙이기). 기본 엄격도 `ALL`.
- 짝이 없는 쪽은 **NULL 이 아니라 타입 기본값**(0, '') 이다. SQL 표준처럼 NULL 을 원하면 `join_use_nulls = 1`(타입이 `Nullable(String)` 으로 바뀐다).
- `ASOF JOIN ... ON a.sym = b.sym AND a.ts >= b.ts`: 등호 조건 + 부등호 하나로 "가장 가까운 이전 행" 을 붙인다. `>=` 는 같은 시각 포함, `>` 는 제외. 이전 행이 없으면 INNER 에선 탈락, LEFT 에선 기본값.
- `IN (서브쿼리)` 는 조인이 아니라 집합을 먼저 만들고(`CreatingSets` → `Filter column: uid IN subquery`) 거른다. 상관 `EXISTS` 서브쿼리도 analyzer 가 처리한다.

### 딕셔너리
- `CREATE DICTIONARY d (...) PRIMARY KEY k SOURCE(CLICKHOUSE(DB … TABLE … USER … PASSWORD …)) LAYOUT(HASHED()) LIFETIME(MIN a MAX b)`. 서버가 자기 자신을 소스로 써도 자격 증명을 적어야 한다(`system.tables.create_table_query` 엔 `[HIDDEN]`).
- **지연 로드**: 만들면 `NOT_LOADED`, 첫 `dictGet` 이 소스 전체를 읽어 `LOADED`(100만 행 hashed = 117MB). `system.dictionaries` 에 상태/행 수/바이트/`last_exception`/`hit_rate`.
- 함수: `dictGet(d, attr | (attr1, attr2), key)`, `dictGetOrDefault`, `dictGetOrNull`, `dictHas`. 테이블처럼 `SELECT * FROM d` 도 된다(`engine = Dictionary`).
- 조인 대체: `WHERE dictGet('users_dict', 'country', uid) = 'KR'` 또는 딕셔너리를 오른쪽에 두는 JOIN → `DirectKeyValueJoin`(해시 테이블을 또 만들지 않아 `join_algorithm = 'hash'` 보다 메모리 1/3 이하).
- 갱신: `LIFETIME(0)` 은 자동 갱신 없음 → `SYSTEM RELOAD DICTIONARY`. `LIFETIME(MIN 1 MAX 2)` 는 1~2초 사이 무작위 주기로 소스를 다시 읽는다(ClickHouse 소스는 `invalidate_query` 로 바뀐 때만 읽게 할 수 있다).
- 레이아웃: `FLAT`(배열, 키 < 500000 아니면 `Code: 69` 로 `FAILED`), `HASHED`/`SPARSE_HASHED`, `COMPLEX_KEY_HASHED`(키가 튜플), `RANGE_HASHED`(`RANGE(MIN start MAX end)`, 양끝 포함, 구간 밖은 기본값), 계층(`HIERARCHICAL` 속성 → `dictGetHierarchy/dictIsIn/dictGetChildren/dictGetDescendants`).

## 헷갈렸던 점 / 함정
- MergeTree 소스에 같은 키가 두 번 있으면 딕셔너리는 먼저 만난 행을 가진다. "갱신" 실험은 UPDATE 가 아니라 새 키로 해야 헷갈리지 않는다.
- `query_plan_join_swap_table` 은 `'auto'/'true'/'false'` 문자열이다. 플랜만 보고 "왼쪽/오른쪽" 을 말할 때 SQL 의 순서와 다를 수 있다.
- 딕셔너리는 노드마다 메모리에 통째로 올라간다. 수억 행 차원엔 `CACHE`/`SSD_CACHE` 레이아웃이나 그냥 조인.

## 오해 → 실제
- 오해: 큰 테이블을 오른쪽에 쓰면 그대로 메모리를 다 쓴다. → 실제: 26.x 기본 `auto` 는 플래너가 작은 쪽으로 바꾼다. 끄면(`false`) 메모리가 6배.
- 오해: LEFT JOIN 에서 짝이 없으면 NULL. → 실제: 기본값(0, ''). `join_use_nulls = 1` 이어야 NULL.
- 오해: `CREATE DICTIONARY` 가 바로 데이터를 올린다. → 실제: 첫 사용 때 올린다(`NOT_LOADED` → `LOADED`).

## 대응 테스트
- [tests/test_11_joins_dictionaries.py](../tests/test_11_joins_dictionaries.py)

## 참고
- JOIN: https://clickhouse.com/docs/sql-reference/statements/select/join , 알고리즘 선택: https://clickhouse.com/docs/guides/joining-tables
- join_algorithm / query_plan_join_swap_table: https://clickhouse.com/docs/operations/settings/settings#join_algorithm
- ASOF: https://clickhouse.com/docs/sql-reference/statements/select/join#asof-join-usage
- 딕셔너리: https://clickhouse.com/docs/dictionary , 레이아웃: https://clickhouse.com/docs/sql-reference/dictionaries#storing-dictionaries-in-memory , 함수: https://clickhouse.com/docs/sql-reference/functions/ext-dict-functions
- system.dictionaries: https://clickhouse.com/docs/operations/system-tables/dictionaries
