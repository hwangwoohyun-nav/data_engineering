# 01. 테이블 키 모델 4종

**한 줄 요약**: StarRocks 테이블은 만들 때 고른 **키 모델** 이 "같은 키를 두 번 넣으면 무슨 일이 생기나" 를 결정한다. Duplicate 는 둘 다 남고, Aggregate 는 집계되고, Unique/Primary Key 는 마지막 값이 이긴다. Unique 는 사실 REPLACE 집계 테이블(읽을 때 병합)이고, Primary Key 만 쓸 때 병합해서 `UPDATE` 와 사전 집계를 지원한다.

## 핵심 개념
| 모델 | 같은 키 두 번 | 키의 의미 | UPDATE | DELETE 조건 | 쓰임 |
|---|---|---|---|---|---|
| `DUPLICATE KEY` | 2행 | 정렬 키(prefix index)일 뿐 | ✗ | 아무 열 | 로그/이벤트 원본 |
| `AGGREGATE KEY` | 1행, 값 열은 `SUM/MAX/MIN/REPLACE/REPLACE_IF_NOT_NULL/HLL_UNION/BITMAP_UNION` 로 합쳐짐 | 집계 차원 | ✗ | 키 열만 | 미리 집계된 지표 |
| `UNIQUE KEY` | 1행, 마지막 값 | 유일 키 (내부는 REPLACE 집계) | ✗ | 키 열만 | 갱신되는 차원 (옛 방식) |
| `PRIMARY KEY` | 1행, 마지막 값 | 유일 키, NOT NULL 강제 | ✓ | 아무 열 | 갱신이 잦은 실시간 테이블 (권장) |

- **Aggregate**: 값 열마다 집계 함수를 반드시 적는다 (없으면 생성 거부). `REPLACE` 는 NULL 로도 덮어쓰고 `REPLACE_IF_NOT_NULL` 은 NULL 을 무시한다. 집계는 적재/compaction/조회 시점에 일어나며 `SELECT` 결과는 항상 집계된 상태(`count(*)` 는 집계 후 행 수).
- **Unique vs Primary Key**: `EXPLAIN` 의 `PREAGGREGATION` 줄이 둘의 차이를 보여 준다. Unique 테이블에 `sum(v)` 를 하면 `OFF. Reason: Aggregate Operator not match: SUM <--> REPLACE` — 저장된 여러 버전을 읽으면서 REPLACE 로 병합해야 하므로(merge-on-read) 스캔 결과를 바로 집계하지 못한다. PK 테이블은 쓸 때 옛 행을 delete vector 로 지워 한 버전만 남기므로(merge-on-write) `PREAGGREGATION: ON`. 그래서 PK 가 조회도 빠르고 `UPDATE`/임의 조건 `DELETE` 도 된다.
- **Primary Key 제약**: 키 열은 NOT NULL (안 써도 바뀜), `enable_persistent_index=true` 가 기본이라 PK 인덱스는 디스크에 둔다(옛 버전은 메모리라 테이블 크기 제한이 있었다). NULL 키 행이 들어오면 적재 단계에서 걸러지고 INSERT 전체가 "Insert has filtered data" 로 실패한다 (03장 `max_filter_ratio`).
- **DELETE 조건 범위**: Duplicate/PK 는 아무 열, Aggregate/Unique 는 키 열만 (`DELETE FROM agg WHERE s = 30` 거부). 모델에 상관없이 `UPDATE` 는 PK 만: `table dup does not support update`.

## 헷갈렸던 점 / 함정
- `UNIQUE KEY` 는 "유니크 인덱스" 가 아니다. 중복을 거부하는 게 아니라 **마지막 쓰기가 이긴다**. 중복을 거부하는 모델은 없다.
- Aggregate 테이블에서 열의 집계 함수와 다른 함수로 조회하면(`max(s)` on `SUM` 열) 사전 집계를 못 써서(`MAX <--> SUM`) 느려질 뿐 결과는 맞다 — 집계된 값의 max 다.
- 모델은 만든 뒤 바꿀 수 없다. 새 테이블 + `INSERT INTO ... SELECT` 로 옮긴다.

## 오해 → 실제 (테스트로 확인)
- **오해**: PK 열을 `NOT NULL` 없이 선언하면 생성이 거부된다.
  **실제**: 조용히 `NOT NULL` 로 바뀐다 (`SHOW CREATE TABLE` 에 `int(11) NOT NULL`). 대신 NULL 키를 INSERT 하면 "Insert has filtered data" 로 실패한다. (`test_primary_key_last_write_wins_and_requires_not_null`)
- **오해**: Unique 테이블의 `count(*)` 도 PK 처럼 사전 집계가 켜진다.
  **실제**: Unique 는 `PREAGGREGATION: OFF` 이고 이유 문구가 `SUM <--> REPLACE` 처럼 **REPLACE 집계 테이블** 임을 드러낸다. PK/Duplicate 는 `ON`. (`test_unique_is_aggregate_with_replace_primary_key_is_not`)
- **오해**: 다른 모델에 `UPDATE` 하면 "only primary key table supports update" 류의 메시지가 온다.
  **실제**: `table dup does not support update`. (`test_update_only_on_primary_key`)

## 대응 테스트
- [tests/test_01_table_models.py](../tests/test_01_table_models.py)

## 참고
- 테이블 유형 개요: https://docs.starrocks.io/docs/table_design/table_types/table_types/
- Primary Key 테이블: https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
- Aggregate 테이블: https://docs.starrocks.io/docs/table_design/table_types/aggregate_table/
- Unique 테이블: https://docs.starrocks.io/docs/table_design/table_types/unique_key_table/
- DELETE: https://docs.starrocks.io/docs/sql-reference/sql-statements/table_bucket_part_index/DELETE/ , UPDATE: https://docs.starrocks.io/docs/sql-reference/sql-statements/table_bucket_part_index/UPDATE/
