# 07. 파티셔닝

한 줄 요약: 파티션 테이블은 InnoDB 에겐 **파티션 수만큼의 독립 테이블**(`t#p#p1.ibd` 처럼 각자 .ibd) 이고, 서버가 파티션 식으로 행을 나눠 넣고 조건에서 **프루닝**(`EXPLAIN` 의 `partitions` 열) 한다. 그래서 모든 유니크 키(PK 포함) 는 파티션 열을 포함해야 하고(1503) 외래키는 쓸 수 없다(1506). 진짜 이득은 `DROP/TRUNCATE/EXCHANGE PARTITION` 같은 **파일 단위 관리**이고, 프루닝은 파티션 키를 가공하지 않은 조건에서만 된다.

## 핵심 개념

### 구조
- `PARTITION BY RANGE COLUMNS (ts)`(DATETIME 열을 그대로; `RANGE (YEAR(ts))` 처럼 정수 식도 가능), `LIST COLUMNS (region)`, `HASH (id) PARTITIONS 4`(MOD), `KEY () PARTITIONS 3`(PK 를 서버 해시). `information_schema.PARTITIONS` 에 메서드/식/경계(`PARTITION_DESCRIPTION`)/행 수(추정).
- 데이터 디렉터리엔 `ev#p#p2026_01.ibd` … 가 생기고 `INNODB_TABLES` 에도 `db/ev#p#p2026_01` 처럼 테이블 4개로 보인다. 서브파티션은 `sp#p#p2025#sp#p2025sp0.ibd`. HASH 1024 파티션이면 파일 1024개(`open_files_limit`, 열기 비용). 최대 8192(1499).

### 프루닝
| 조건 | `partitions` |
|---|---|
| `ts = '2026-02-10'` | `p2026_02` |
| `ts BETWEEN '02-10' AND '03-05'` | `p2026_02,p2026_03` |
| `v = 5` (파티션 키 없음) | 전부 |
| `date(ts) = …`, `year(ts) = 2026 AND month(ts) = 2` | 전부 (키를 함수로 감싸면 못 한다) |
| `ev PARTITION (p2026_02, p2026_03)` | 명시한 것만 |
| 조인 `ev.ts = l.ts` | 전부 (값이 실행 때 정해지는 **동적 프루닝**은 EXPLAIN 에 안 보인다; TREE 는 `Index lookup on ev using ts in partitions (…)`) |

- HASH 는 `id = 6` → `p2` 로 프루닝하고 짧은 범위(`BETWEEN 6 AND 7`) 는 값마다 계산하지만 긴 범위는 전부 본다.
- 명시 선택과 프루닝이 교차해 공집합이면 아무 파티션도 안 읽는다(`partitions` NULL).

### 제약
- 유니크 인덱스/PK 는 파티션 열을 **모두 포함**해야 한다(`1503 A UNIQUE INDEX must include all columns in the table's partitioning function`). 유일성 검사가 파티션 안에서만 되기 때문이다. `UNIQUE (v, ts)` 는 되지만 전역 유니크가 아니다.
- 외래키는 어느 방향이든 `1506 Foreign keys are not yet supported in conjunction with partitioning`.
- 범위 밖 값은 `1526 Table has no partition for value 25`(RANGE 에 MAXVALUE 가 없을 때) / `… from column_list`(LIST). `INSERT IGNORE` 는 조용히 버린다. RANGE 에서 NULL 은 가장 작은 값으로 첫 파티션에 들어가고, LIST 는 `VALUES IN (NULL)` 을 명시해야 한다(NOT NULL 열이면 1048).

### 관리
- `UPDATE` 로 파티션 키를 바꾸면 행이 다른 파티션으로 **이동**한다(삭제 + 삽입).
- `DROP PARTITION p` 은 행 삭제가 아니라 파일 삭제라 수초 만에 끝나고 undo/binlog 행 이벤트도 없다. MAXVALUE 파티션 뒤엔 `ADD PARTITION` 이 안 되므로(`1493 … must be strictly increasing`) `REORGANIZE PARTITION pmax INTO (p2026_04 …, pmax …)` 로 쪼갠다(행을 다시 나눠 담는다). `TRUNCATE PARTITION` 은 그 파티션만 비운다.
- `EXCHANGE PARTITION p WITH TABLE stage`: 파티션 없는 같은 구조의 테이블과 **메타데이터만 교환**한다(적재 테이블을 통째로 파티션 자리에, 또는 보관용으로 빼낸다). 기본은 행이 파티션 범위에 맞는지 검증해 `1737 Found a row that does not match the partition`, `WITHOUT VALIDATION` 이면 그냥 바꾼다. 그러면 잘못된 파티션에 들어간 행은 `v = -1` 로는 보이지만 `ts = …` 조건이 붙는 순간 프루닝이 다른 파티션만 봐서 **안 보인다**.
- `CREATE TABLE stage LIKE ev` 는 파티션 정의까지 복사하므로 `REMOVE PARTITIONING` 해야 교환 상대가 된다. `ALTER TABLE h ADD PARTITION PARTITIONS 2` 는 HASH 를 4 → 6 으로 재분배(전부 다시 쓴다).

## 헷갈렸던 점 / 함정
- `TABLE_ROWS` 는 추정치다. 정확한 수는 `SELECT count(*) FROM t PARTITION (p)`.
- 세션 시간대 변수는 `time_zone` 이다(`timezone` 아님).
- `INNODB_TABLES.NAME` 의 `#p#` 는 LIKE 패턴에 그대로 쓴다.

## 오해 → 실제
- 오해: 조인 조건으로 파티션 키를 주면 EXPLAIN `partitions` 가 줄어든다. → 실제: 전부 나열된다. 동적 프루닝은 실행 때 일어나고 TREE 에 `in partitions (전부)` 로 적힌다 (`test_pruning_shows_in_explain_partitions_column`).
- 오해: `EXCHANGE … WITHOUT VALIDATION` 으로 잘못 들어간 행도 `PARTITION (p) WHERE ts = …` 로 지정하면 찾는다. → 실제: 명시 선택 ∩ 프루닝이 공집합이라 아무것도 안 읽는다(`partitions` NULL). 파티션 키 조건을 빼야 보인다 (`test_exchange_partition_swaps_a_plain_table_in`).
- 오해: `CREATE TABLE … LIKE` 는 파티션 없는 복사본을 만든다. → 실제: 파티션 정의까지 복사한다 (같은 테스트).

## 대응 테스트
- [tests/test_07_partitioning.py](../tests/test_07_partitioning.py)

## 참고
- 파티션 유형: https://dev.mysql.com/doc/refman/26.10/en/partitioning-types.html , COLUMNS 파티션: https://dev.mysql.com/doc/refman/26.10/en/partitioning-columns.html
- 프루닝: https://dev.mysql.com/doc/refman/26.10/en/partitioning-pruning.html , 파티션 선택 `PARTITION (…)`: https://dev.mysql.com/doc/refman/26.10/en/partitioning-selection.html
- 파티션 관리(ADD/DROP/REORGANIZE/TRUNCATE): https://dev.mysql.com/doc/refman/26.10/en/partitioning-management-range-list.html , EXCHANGE: https://dev.mysql.com/doc/refman/26.10/en/partitioning-management-exchange.html
- 제약(유니크 키/FK/한계): https://dev.mysql.com/doc/refman/26.10/en/partitioning-limitations-partitioning-keys-unique-keys.html , https://dev.mysql.com/doc/refman/26.10/en/partitioning-limitations.html
- NULL 처리: https://dev.mysql.com/doc/refman/26.10/en/partitioning-handling-nulls.html , `information_schema.PARTITIONS`: https://dev.mysql.com/doc/refman/26.10/en/information-schema-partitions-table.html
