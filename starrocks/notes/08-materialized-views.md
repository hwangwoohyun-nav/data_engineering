# 08. Materialized View

**한 줄 요약**: StarRocks 의 MV 는 두 종류다. **동기 MV** 는 한 테이블의 집계를 rollup 인덱스로 같이 적재해 항상 최신이고, **비동기 MV** 는 조인·여러 테이블을 포함한 결과를 별도 테이블로 저장하고 수동/주기/기반 테이블 변경 시 리프레시한다. 둘 다 쿼리를 바꾸지 않아도 옵티마이저가 **자동으로 재작성** 하며, 비동기 MV 는 기반 테이블이 바뀌어 낡으면(stale) 기본적으로 쓰지 않는다.

## 핵심 개념
- **동기 MV (rollup)**: `CREATE MATERIALIZED VIEW smv AS SELECT k, sum(v) FROM sales GROUP BY k`. 생성은 비동기 작업(`SHOW ALTER MATERIALIZED VIEW` 의 `State=FINISHED`, `BaseIndexName=sales, RollupIndexName=smv`). `EXPLAIN` 에는 `TABLE: sales` 그대로이고 `rollup: smv` 가 바뀐다. 더 거친 집계(`sum(v)` 전체) 도 쓰지만 다른 함수(`max`) 는 못 쓴다. 적재와 같은 트랜잭션에서 갱신되므로 INSERT 직후 바로 반영된다. `SHOW MATERIALIZED VIEWS` 전체 목록에는 `refresh_type=SYNC` 로 나오지만 `WHERE name =` 필터에는 안 잡힌다.
- **비동기 MV**: `CREATE MATERIALIZED VIEW amv REFRESH MANUAL|ASYNC [EVERY (INTERVAL ...)] AS SELECT ... JOIN ...`. 만든 직후는 `last_refresh_state=PENDING` 이고 비어 있어 재작성에 안 쓰인다. `REFRESH MATERIALIZED VIEW amv WITH SYNC MODE` 로 채우면 `EXPLAIN` 의 스캔이 `TABLE: amv` 로 바뀐다(재작성). `SELECT * FROM amv` 로 직접 읽을 수도 있다.
- **staleness**: 기반 테이블에 INSERT 하면 MV 는 옛 값을 가지고 있지만 재작성은 중단돼 쿼리 결과는 항상 맞다. 직접 읽으면 옛 값. 리프레시하면 다시 재작성된다. 허용 지연을 두려면 MV 속성 `query_rewrite_consistency`/`mv_rewrite_staleness_second`.
- **파티션 MV 와 자동 리프레시**: `PARTITION BY dt REFRESH ASYNC`(주기 없음) 면 기반 테이블 파티션을 그대로 따라 만들고(`partition_type=RANGE`), 기반 테이블이 바뀌면 FE 가 감지해 **바뀐 파티션만** 다시 계산한다 (`last_refresh_base_refresh_partitions={sales=[p20260102]}`, `last_refresh_mv_refresh_partitions=[p20260102]`). 감지 주기 때문에 1분쯤 걸린다. 실행 기록은 `information_schema.task_runs`(`SUCCESS`/`SKIPPED`).
- **rollup 재작성**: MV 가 `GROUP BY dt, k` 면 `WHERE dt = ... GROUP BY k` 같은 더 거친 집계도 MV 위에서 다시 집계한다 (aggregation rollup rewrite).
- **비활성**: 기반 테이블을 DROP 하면 `is_active=false`, `inactive_reason="base-table dropped: dim"`. 재작성에는 안 쓰이지만 직접 조회는 된다. `ALTER MATERIALIZED VIEW ... ACTIVE` 로 되살린다.

## 헷갈렸던 점 / 함정
- 동기 MV 의 `rows` 는 `SHOW MATERIALIZED VIEWS` 에서 0 으로 나온다. 비동기 MV 도 리프레시 직후 0 이었다. 행 수는 직접 세는 편이 낫다.
- 비동기 MV 는 만들기만 하면 비어 있다(`PENDING`). "MV 를 만들었는데 EXPLAIN 이 안 바뀐다" 의 1순위 원인.
- 자동 리프레시(`REFRESH ASYNC`) 는 적재 즉시가 아니라 약 60초 뒤였다. 테스트는 넉넉히 기다린다.
- `SHOW MATERIALIZED VIEWS WHERE name = 'smv'` 는 동기 MV 를 못 찾는다. 전체 목록을 받아 필터한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `SHOW MATERIALIZED VIEWS WHERE name = 'smv'` 로 동기 MV 도 찾는다.
  **실제**: 빈 결과. 전체 목록에만 `('smv', 'SYNC')` 로 나온다. (`test_sync_mv_is_a_rollup_that_is_always_fresh`)
- **오해**: 기반 테이블(`dim`) 을 DROP 한 뒤 MV 에는 4행이 있다.
  **실제**: 5행 — 마지막 리프레시 때 `('2026-01-03','one')` 조합이 추가돼 있었다. 비활성 MV 는 "마지막 리프레시 시점" 의 스냅샷이다. (`test_mv_becomes_inactive_when_base_table_is_dropped`)

## 대응 테스트
- [tests/test_08_materialized_views.py](../tests/test_08_materialized_views.py) (자동 리프레시 대기로 1~2분)

## 참고
- 동기 MV: https://docs.starrocks.io/docs/using_starrocks/Materialized_view-single_table/
- 비동기 MV: https://docs.starrocks.io/docs/using_starrocks/async_mv/Materialized_view/
- 쿼리 재작성: https://docs.starrocks.io/docs/using_starrocks/async_mv/use_cases/query_rewrite_with_materialized_views/
- SHOW MATERIALIZED VIEWS: https://docs.starrocks.io/docs/sql-reference/sql-statements/materialized_view/SHOW_MATERIALIZED_VIEW/
