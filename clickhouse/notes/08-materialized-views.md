# 08. Materialized View, Refreshable MV, Projection

한 줄 요약: ClickHouse 의 Materialized View 는 "저장된 쿼리 결과" 가 아니라 **INSERT 트리거** 다. 원본에 블록이 들어올 때마다 그 블록에만 SELECT 를 돌려 대상 테이블에 넣는다(기존 데이터 X, 블록 단위 집계). **Refreshable MV** 는 반대로 주기마다 전체 쿼리를 다시 계산하는 스냅샷이고, **Projection** 은 파트 안에 숨어 사는 또 하나의 정렬/집계 복사본으로 옵티마이저가 자동 선택한다.

## 핵심 개념

### Materialized View = INSERT 트리거
- `CREATE MATERIALIZED VIEW mv [TO target | ENGINE = …] AS SELECT … FROM src`. 만들기 전의 1000행은 들어가지 않는다. `POPULATE` 를 붙이면 기존 데이터를 채우지만 그동안 들어오는 INSERT 는 놓칠 수 있다(운영에선 `TO target` + 직접 `INSERT INTO target SELECT` 로 백필).
- `TO` 가 없으면 `.inner_id.<uuid>` 숨은 테이블이 생긴다. `system.tables` 에서 MV 자체의 엔진은 `MaterializedView`, 정의는 `as_select`.
- SELECT 는 **INSERT 블록 하나** 를 입력으로 돈다. `GROUP BY` 를 써도 블록 안에서만 합쳐지므로 대상은 `SummingMergeTree`/`AggregatingMergeTree` 여야 하고(06장), 읽을 때 `sum()`/`-Merge` 로 다시 합친다. INSERT 2번 × site 3 = `daily` 에 상태 6행.
- 표준 패턴: `AggregatingMergeTree(uniqState, SimpleAggregateFunction(sum))` 대상 + `uniqMerge` 조회. 원본이 커도 집계 테이블은 작게 유지된다.
- MV 의 대상 테이블에 또 MV 를 걸어 **체인** 을 만들 수 있다. `system.query_views_log` 에 INSERT 하나가 거친 뷰마다 한 행(`view_type`, `status`, `written_rows`).
- JOIN 이 있는 MV 는 **왼쪽(원본) 테이블 INSERT 에만** 발화한다. 오른쪽(차원) 테이블이 바뀌어도 아무 일 없다.
- MV 가 실패해도(`throwIf`) **원본 INSERT 는 이미 커밋된 뒤** 다. 클라이언트는 오류를 받지만 원본엔 행이 있다. `materialized_views_ignore_errors = 1` 이면 오류 없이 MV 쪽만 건너뛴다.

### Refreshable MV
- `CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR … AS SELECT` (26.12 에서 `allow_experimental_refreshable_materialized_view = 1` 기본). 만들자마자 전체를 한 번 계산하고(기존 데이터 포함), 이후 INSERT 에는 반응하지 않으며 주기마다 통째로 다시 계산한다. `SYSTEM REFRESH VIEW mv` 로 즉시, 상태는 `system.view_refreshes`(`status`, `next_refresh_time`).
- 블록 단위로 못 쓰는 쿼리(큰 JOIN, 윈도우, 전체 재정렬) 를 주기 배치로 돌릴 때. 증분이 필요하면 일반 MV.

### Projection = 파트 안의 복사본
- `ALTER TABLE p ADD PROJECTION by_uid (SELECT * ORDER BY uid)` 는 정의만 추가한다. 기존 파트에 채우려면 `MATERIALIZE PROJECTION`(mutation). 새 INSERT 파트에는 자동으로 같이 생긴다.
- 디스크에선 파트 디렉터리 안의 `by_uid.proj/` 하위 디렉터리, `system.projection_parts` 로 보인다. 저장 공간은 그만큼 늘어난다.
- 옵티마이저가 자동으로 고른다: `WHERE uid = 7` 이 1,000,000행 → 8,192행(`EXPLAIN` 에 `ReadFromMergeTree (by_uid)`). 집계 프로젝션 `SELECT cat, sum(v), count() GROUP BY cat` 은 5행만 읽는다. 단 **정의에 있는 집계만** 쓴다(`avg(v)` 는 전체 스캔). `optimize_use_projections = 0` 으로 끌 수 있다.
- 제약: 프로젝션이 있는 테이블엔 기본적으로 **경량 DELETE 가 금지** 된다(`Code: 344`, `lightweight_mutation_projection_mode = throw`; `drop`/`rebuild` 로 바꿀 수 있다). FINAL 과도 같이 못 쓴다.

### MV vs Projection
| | MV | Projection |
|---|---|---|
| 저장 위치 | 별도 테이블(엔진 자유) | 원본 파트 안 |
| 쿼리 | 대상 테이블을 직접 지정 | 자동 선택(쿼리 수정 없음) |
| 다른 테이블 JOIN/필터 | 가능 | 불가(같은 테이블 열만) |
| 파티션/TTL 독립 | 가능 | 원본과 같이 움직임 |
| 경량 DELETE | 영향 없음 | 기본 금지 |

## 헷갈렸던 점 / 함정
- MV 는 "원본 테이블을 읽지 않는다". 원본의 `ALTER UPDATE`/`DELETE`/머지는 MV 에 전파되지 않는다. MV 는 INSERT 블록만 본다.
- 집계 MV 에서 `count()`/`sum()` 을 평범한 숫자 열로 받는 SummingMergeTree 는 편하지만 `uniq`/`avg` 는 상태(`-State`) 로 저장해야 한다.
- 원본 INSERT 에 MV 가 10개 걸려 있으면 INSERT 지연도 10배다. `parallel_view_processing` 설정이 있다.

## 오해 → 실제
- 오해: MV 가 실패하면 INSERT 전체가 롤백돼 원본에도 안 들어간다. → 실제: 원본에는 들어가고 MV 쪽만 실패한다. 클라이언트가 오류를 받아도 재시도하면 원본에 중복이 생긴다.

## 대응 테스트
- [tests/test_08_materialized_views.py](../tests/test_08_materialized_views.py)

## 참고
- Materialized View 가이드: https://clickhouse.com/docs/materialized-view/incremental-materialized-view , CREATE VIEW: https://clickhouse.com/docs/sql-reference/statements/create/view
- Refreshable MV: https://clickhouse.com/docs/materialized-view/refreshable-materialized-view
- Projection: https://clickhouse.com/docs/data-modeling/projections , ALTER PROJECTION: https://clickhouse.com/docs/sql-reference/statements/alter/projection
- system.query_views_log: https://clickhouse.com/docs/operations/system-tables/query_views_log , system.projection_parts: https://clickhouse.com/docs/operations/system-tables/projection_parts
- lightweight_mutation_projection_mode: https://clickhouse.com/docs/operations/settings/merge-tree-settings#lightweight_mutation_projection_mode
