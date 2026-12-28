# 08. 파티셔닝

한 줄 요약: 선언적 파티셔닝은 부모(`relkind = p`, 데이터 없음) 아래 경계(`relpartbound`) 를 가진 자식 테이블들이다. INSERT 는 경계로 **라우팅** 되고, 파티션 키 조건은 **프루닝**(플랜 시점 / 실행 시점) 으로 자식을 건너뛴다. 유니크/PK 는 파티션 키를 포함해야 하고, 부모의 인덱스는 자식마다 복제되며, 파티션 교체(ATTACH/DETACH) 가 대량 DELETE 를 대신한다. 파티션이 수백 개면 프루닝 안 되는 쿼리의 플래닝 비용이 는다.

## 핵심 개념

### 라우팅과 카탈로그
- `PARTITION BY RANGE (ts)` + `CREATE TABLE ... PARTITION OF ... FOR VALUES FROM .. TO ..`(상한 제외). 어느 파티션인지는 `tableoid::regclass`. 경계 문자열은 **세션 타임존** 으로 해석된다(`relpartbound` 에 `+00`/`+09` 로 박힌다).
- `pg_inherits`(부모-자식), `pg_partition_tree('ev')`(level/isleaf), `pg_get_partkeydef`, `pg_get_expr(relpartbound, oid)`.
- 맞는 파티션이 없으면 `23514 no partition of relation "ev" found for row`. `DEFAULT` 파티션이 있으면 거기로 간다. 하지만 **DEFAULT 에 새 파티션 범위의 행이 있으면 새 파티션을 못 만든다**(`updated partition constraint for default partition ... would be violated by some row`) — 새 파티션을 만들 때마다 DEFAULT 를 스캔하기도 한다. LIST/HASH(`MODULUS 4, REMAINDER i`, 고르게 분산) 도 같은 방식.

### 프루닝
- **플랜 시점**: 상수 조건 `ts >= '2024-03-01'` 이면 1·2월이 계획에서 빠진다(하나만 남으면 `Append` 도 없다). `enable_partition_pruning = off` 로 끄면 전부 스캔. 키에 함수를 씌우면(`date_trunc('month', ts) = ...`) 프루닝이 안 되고, 키가 아닌 열도 전부.
- **DEFAULT 파티션은 플랜 시점에 못 뺀다**: 상수 조건에서도 `ev_default` 는 남고(안에 무엇이 있을지 모르므로), `now()` 같은 STABLE 식은 실행 시점에 판단한다.
- **실행 시점**: 값이 실행 중에 정해지면(`ts = (SELECT ...)` InitPlan) 자식 4개가 `(never executed)` 로 남고, generic plan 의 파라미터(`$1`) 처럼 실행 **시작** 때 알 수 있으면 `Subplans Removed: 4` 로 빠진다. 둘 다 계획에는 모든 자식이 들어 있다는 점(플래닝 비용) 이 플랜 시점 프루닝과 다르다.

### 행 이동, 제약, 인덱스
- 파티션 키를 바꾸는 UPDATE 는 **DELETE + INSERT 로 다른 파티션으로 옮긴다**(`tableoid` 와 ctid 가 바뀜; 행 트리거는 각각 DELETE/INSERT 로 본다, 동시성에서 `40001` 가능).
- `UNIQUE (id)` 는 `0A000 UNIQUE constraint on partitioned table must include all partitioning columns`. `(id, ts)` 처럼 키를 포함해야 하고, 그러면 파티션별 유니크 = 전역 유니크. **전역 유니크 인덱스는 없다**.
- 부모에 `CREATE INDEX` 하면 파티션드 인덱스(`relkind = I`, 데이터 없음) 아래 자식마다 실제 인덱스가 생기고(`pg_inherits` 로 연결), 새 파티션에도 자동으로 붙는다. 프루닝된 파티션은 자기 인덱스를 쓴다.
- `ATTACH PARTITION`: 기존 테이블을 파티션으로. 기본은 전체 스캔으로 경계를 검증하지만 **같은 조건의 valid CHECK 제약이 미리 있으면 스캔을 건너뛴다**(공식 문서). 파티션 경계 자체는 CHECK 가 아니라 `relpartbound` 라 `pg_constraint` 에 안 보인다.
- `DETACH PARTITION ... CONCURRENTLY`: 두 트랜잭션(SHARE UPDATE EXCLUSIVE 로 표시 → 기존 트랜잭션 대기 → 완료) 으로 읽기를 막지 않지만, **트랜잭션 블록 안에서 불가** 하고 **DEFAULT 파티션이 있으면 불가**(`cannot detach partitions concurrently when a default partition exists`). 떼어 낸 테이블은 독립 테이블로 남고 19 에서는 CHECK 제약이 추가되지 않는다(NOT NULL/UNIQUE 만 남음).

### partitionwise 와 플래닝 비용
- `enable_partitionwise_join = on`(기본 off): 경계가 똑같은 두 테이블의 조인을 파티션 쌍마다(`Append` 아래 `Hash Join` 3개) 한다. `enable_partitionwise_aggregate = on`: GROUP BY 에 파티션 키가 있으면 파티션마다 `HashAggregate`. 경계가 다르거나(DEFAULT 유무 등) 하면 안 된다. 메모리/플래닝 비용 때문에 기본 off.
- **파티션 300개** 에서 프루닝 못 하는 쿼리(`id = 7`) 의 플래닝 시간은 2개짜리의 10배 이상, 프루닝되는 쿼리(`k = 7`) 의 3배 이상 — 자식마다 잠금과 통계를 다룬다. autocommit 이라 문장이 끝나면 잠금은 풀린다. 파티션은 "필요한 만큼만"(수백 개까지), 그리고 쿼리에 파티션 키 조건을 넣는다.

## 헷갈렸던 점 / 함정
- `timestamptz` 경계는 세션 타임존으로 박힌다. 테스트는 `SET timezone = 'UTC'` 로 고정했다.
- DEFAULT 파티션은 편하지만 (1) 플랜 시점 프루닝에서 못 빼고 (2) 새 파티션 추가 때 스캔/충돌하고 (3) DETACH CONCURRENTLY 를 막는다. 운영에선 미리 파티션을 만들어 두는 쪽(롤링) 이 낫다.
- `pg_locks` 를 조회하는 문장 자체가 `pg_locks` 에 AccessShare 를 잡는다. "잠금 0개" 를 확인할 땐 그 행을 빼야 한다.

## 오해 → 실제
- 오해: DETACH CONCURRENTLY 는 떼어 낸 테이블에 옛 경계의 CHECK 제약을 남긴다. → 실제: 19 에선 남지 않는다(공식 문서에도 그런 설명이 없다). 다시 ATTACH 가 싸려면 CHECK 를 직접 건다 (`test_attach_and_detach_concurrently`).
- 오해: DETACH CONCURRENTLY 는 트랜잭션 밖이면 된다. → 실제: DEFAULT 파티션이 있으면 거부된다. 먼저 DEFAULT 를 떼어야 한다.
- 오해: 서브쿼리 조건의 실행 시점 프루닝은 `Subplans Removed` 로 보인다. → 실제: `(never executed)` 로 남는다. `Subplans Removed` 는 generic plan 파라미터처럼 실행 시작 때 아는 경우 (`test_execution_time_pruning`).
- 오해: 상수 조건이면 DEFAULT 파티션도 플랜에서 빠진다. → 실제: 남는다 (`test_plan_time_pruning`).
- 나머지(23514 라우팅 오류, 행 이동 tableoid 변경, UNIQUE 0A000, 부모 인덱스 자동 복제, DEFAULT 충돌로 파티션 추가 실패, 300개 파티션 플래닝 비용) 는 예측대로.

## 대응 테스트
- [tests/test_08_partitioning.py](../tests/test_08_partitioning.py)

## 참고
- 테이블 파티셔닝(선언적, 프루닝, 모범 사례): https://www.postgresql.org/docs/19/ddl-partitioning.html
- ALTER TABLE ATTACH/DETACH PARTITION: https://www.postgresql.org/docs/19/sql-altertable.html#SQL-ALTERTABLE-ATTACH-PARTITION
- CREATE TABLE ... PARTITION OF: https://www.postgresql.org/docs/19/sql-createtable.html#SQL-CREATETABLE-PARMS-PARTITION-OF
- `enable_partition_pruning`/`enable_partitionwise_*`: https://www.postgresql.org/docs/19/runtime-config-query.html
- `pg_partition_tree` 등: https://www.postgresql.org/docs/19/functions-info.html#FUNCTIONS-INFO-PARTITION
