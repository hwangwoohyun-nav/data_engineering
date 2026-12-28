# 03. 파티션

한 줄 요약: `PARTITION BY` 는 **파트를 묶는 논리 단위** 다. 한 INSERT 도 파티션마다 파트가 따로 생기고, 머지는 파티션 경계를 넘지 않으며, `DROP/DETACH/ATTACH/MOVE PARTITION` 이 파트 디렉터리 단위의 즉시 연산이 된다. 쿼리 쪽 이득은 파트별 min/max 로 파트를 통째로 건너뛰는 **프루닝** 인데, 이건 정렬 키 인덱스와 별개로 작동한다. 파티션은 **데이터 관리(보존/삭제/이동) 를 위한 것** 이지 성능 인덱스가 아니다.

## 핵심 개념

### 파트 이름과 파티션 id
- `PARTITION BY toYYYYMM(ts)` → 파트 `202401_1_1_0`. `system.parts.partition`(사람용 값) 과 `partition_id`(이름에 쓰는 id). 튜플 키 `(toYYYYMM(ts), site)` 는 `partition = (202401,1)`, `partition_id = 202401-1`. 문자열 키는 해시(32자) 가 id 가 된다.
- 가상 열 `_partition_id`, `_part` 로 어느 행이 어느 파트에 있는지 볼 수 있다.
- 9만 행 한 번 INSERT → 월별 파트 4개. 블록 번호는 테이블 전체에서 이어진다(`202401_1_1_0`, `202402_2_2_0`, …).

### 프루닝: 정렬 키와 독립
- `ts` 가 정렬 키 `(site, uid)` 에 없어도 `WHERE ts BETWEEN 2월` 은 2월 파트만 읽는다. `EXPLAIN indexes = 1` 에 **Min-Max**(파트별 파티션 열 최소/최대) → **Partition**(파티션 식 조건) → PrimaryKey 순으로 나오고, 여기선 PrimaryKey 는 `Condition: true` 다.
- 파티션 열이 아닌 열 필터(`uid = 5`) 는 파트마다 정렬 키 인덱스를 따로 탄다.

### 머지 경계
- 1월에 작은 INSERT 3번을 더해도 `OPTIMIZE FINAL` 결과는 파티션당 파트 하나(`202401_1_7_1`, `202402_2_2_1`, …). 다른 파티션의 파트는 절대 합쳐지지 않는다. 그래서 파티션 수 × 파트 수가 곧 파일 수다.

### 파티션 단위 조작 (모두 mutation 없이 파트 디렉터리 조작)
- `DETACH PARTITION 202402` → 파트가 테이블의 `detached/` 디렉터리로 이동, `system.detached_parts` 에 보인다. `ATTACH PARTITION` 으로 되돌리면 **새 블록 번호** 를 받는다(`202402_8_8_0`).
- `DROP PARTITION 202404` → 즉시 사라진다. 대량 삭제는 `ALTER TABLE DELETE`(07장) 가 아니라 이것. 파티션 식은 키 타입 그대로 줘야 한다(`'2024-01'` 은 `Code: 53`).
- `MOVE PARTITION 202401 TO TABLE ev_arch` → 구조·파티션 키·정렬 키가 같은 테이블로 파트를 통째로 옮긴다(보관 테이블 패턴). `REPLACE PARTITION … FROM` 도 같은 계열.

### 너무 잘게 나누면
- 한 INSERT 블록이 100개 넘는 파티션에 걸치면 `Code: 252 Too many partitions for single INSERT block` (`max_partitions_per_insert_block`). 올려서 넣어 보면 행 150개가 파트 150개(행당 약 470바이트 메타데이터) 가 된다.
- `parts_to_throw_insert` 한도는 **파티션 단위** 라 파티션 4개에 파트 1개씩은 괜찮고, 한 파티션에 3개째에서 252 가 난다. 파티션이 많으면 전체 파트 수는 한도 × 파티션 수까지 커진다.
- 권장은 월/일 단위처럼 파티션 수백~천 개 안쪽, 그리고 "삭제/이동 단위" 로 자른다. 사용자 id 같은 고카디널리티 열은 파티션이 아니라 정렬 키에.

## 헷갈렸던 점 / 함정
- 파티션 프루닝은 파트 단위라, 파티션이 하나뿐이면 아무 이득이 없고 파티션이 너무 많으면 파트 폭발이다. "필터에 자주 쓰니까 파티션" 은 틀린 동기다.
- `DROP PARTITION` 은 되돌릴 수 없지만 `DETACH` 는 디스크에 남는다. 실수에 대비하려면 DETACH 를 먼저.
- DETACH/DROP 뒤 `system.parts` 를 `active` 없이 보면 비활성이 된 옛 파트와 "빈 덮개 파트"(레벨만 올라간 `202404_4_4_2`) 가 같이 보인다.

## 오해 → 실제
- (예측과 다른 결과 없음) DETACH 한 파트를 ATTACH 하면 같은 이름으로 돌아올 줄 알았는데 새 블록 번호(`202402_8_8_0`) 를 받는 것은 작은 차이라 "핵심 개념" 에 적었다.

## 대응 테스트
- [tests/test_03_partitions.py](../tests/test_03_partitions.py)

## 참고
- 사용자 정의 파티션 키: https://clickhouse.com/docs/engines/table-engines/mergetree-family/custom-partitioning-key
- 파티션 조작(ALTER PARTITION): https://clickhouse.com/docs/sql-reference/statements/alter/partition
- 파티션 가이드: https://clickhouse.com/docs/partitions
- system.detached_parts: https://clickhouse.com/docs/operations/system-tables/detached_parts
- max_partitions_per_insert_block: https://clickhouse.com/docs/operations/settings/settings#max_partitions_per_insert_block
