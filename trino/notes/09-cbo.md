# 09. 통계와 비용 기반 최적화

**한 줄 요약**: 테이블 통계(행 수·NDV·min/max)가 있어야 CBO 가 **조인 분배(broadcast vs 해시 분배)와 probe/build 쪽, 조인 순서**를 정한다. 통계가 없으면 "모르니 안전한" 해시 분배에 SQL 에 쓴 순서 그대로이고, 큰 테이블이 build(해시 테이블) 쪽에 갈 수도 있다. 동적 필터는 build 쪽 값으로 probe 스캔을 거르지만 기본은 필터를 기다리지 않는다.

## 핵심 개념
- **통계의 출처**: Hive 테이블은 CTAS/INSERT 때 Trino 가 통계를 모아 메타스토어에 쓴다(`SHOW STATS FOR` 로 행 수, NDV, min/max). `CALL hive.system.drop_stats(schema, table)` 로 지우면 EXPLAIN 추정이 `rows: ? (?)` 가 되고, `ANALYZE t WITH (columns = ARRAY[...])` 로 고른 열만 다시 모을 수 있다 (`test_stats_are_collected_on_write_and_can_be_dropped_and_analyzed`).
- **조인 분배와 순서**(`test_join_distribution_and_order_depend_on_stats`): `nation JOIN customer JOIN orders` 를 작은 것부터 썼을 때
  | 상태 | 최상위 조인 | probe(왼쪽) | build(오른쪽) |
  |---|---|---|---|
  | 통계 있음 (AUTOMATIC) | REPLICATED | orders | customer⋈nation |
  | 통계 없음 | PARTITIONED | nation⋈customer | **orders** (1.5M 행 해시 테이블) |
  | `join_distribution_type=BROADCAST` 강제, 통계 없음 | REPLICATED | nation⋈customer | orders (1.5M 행 broadcast) |
  | 통계 있음, `join_reordering_strategy=NONE` | REPLICATED | orders | customer⋈nation |
  통계가 없으면 `join_reordering_strategy=AUTOMATIC` 이라도 비용을 못 매겨 SQL 순서(ELIMINATE_CROSS_JOINS 수준)로 내려가고, 분배도 PARTITIONED 로 간다. `EXPLAIN (FORMAT JSON)` 은 fragment 별 트리라 RemoteSource 를 따라가면 어느 쪽이 probe/build 인지 정확히 읽을 수 있다 (`top_join()` 헬퍼).
- **동적 필터**(`test_dynamic_filtering_prunes_probe_side`): build 쪽(nation, `name = 'JAPAN'` 1행)의 nationkey 값이 probe(customer) 스캔의 `dynamicFilters = {nationkey = #df_N}` 로 전달된다. 적용되면 `Filtered: 96%`. 하지만 Hive 커넥터 기본 `hive.dynamic_filtering_wait_timeout = 0s` 라 스캔이 필터를 기다리지 않아, 필터가 늦으면 0% 다(같은 쿼리를 반복하면 0% 와 96% 가 섞인다). `10s` 로 주면 항상 걸러진다. `enable_dynamic_filtering = false` 면 플랜에서 사라진다. 파일이 row group 하나라 `Input` 행 수(150,000)는 그대로고 스캔 단계 필터만 줄인다.
- **PostgreSQL 조인 pushdown 과 통계**(`test_postgres_statistics_enable_join_pushdown`): 05장에서 조인이 안 내려간 이유가 통계였다. Trino 는 `pg_stats` 를 읽으므로 PostgreSQL 쪽에서 `ANALYZE` 하고(`CALL postgres.system.flush_metadata_cache()` 로 캐시 비움) 나면 `SHOW STATS` 에 행 수가 나오고 AUTOMATIC pushdown 이 `InnerJoin` 을 없앤다(조인 전체가 PostgreSQL 로).

## 헷갈렸던 점 / 함정
- `join_reordering_strategy = NONE` 은 **조인 순서**만 고정한다. probe/build 뒤집기(`DetermineJoinDistributionType`)는 통계로 여전히 한다.
- EXPLAIN 텍스트로 probe/build 를 읽으면 fragment 경계에서 헷갈린다. JSON 플랜의 `children[0]`(probe)/`children[1]`(build) 과 `sourceFragmentIds` 를 쓴다.
- 동적 필터의 효과는 타이밍에 달려 있어 테스트가 비결정적이 된다. 측정하려면 `hive.dynamic_filtering_wait_timeout` 을 준다.
- 통계를 지워도 메타스토어 캐시가 바로 반영된다(`hive.metastore-cache-ttl` 기본 0s). PostgreSQL 커넥터는 캐시가 있어 `flush_metadata_cache()` 가 필요하다.

## 오해 → 실제
- **오해**: `join_reordering_strategy = NONE` 이면 SQL 순서 그대로 `nation` 이 probe 가 된다.
  **실제**: 순서는 고정되지만 통계로 probe/build 를 뒤집어 `orders` 가 probe 다. (`test_join_distribution_and_order_depend_on_stats`)
- **오해**: 동적 필터가 플랜에 있으면 항상 스캔에서 걸러진다.
  **실제**: 기본은 기다리지 않아 0% 일 때가 많다. 대기 시간을 줘야 결정적이다. (`test_dynamic_filtering_prunes_probe_side`)
- **오해**: 동적 필터가 걸리면 읽는 행(`Input`) 자체가 준다.
  **실제**: row group 이 하나면 파일은 다 읽고 `Filtered` 만 는다. (`test_dynamic_filtering_prunes_probe_side`)
- **예측 (맞음)**: 통계 없이는 PARTITIONED + SQL 순서, 통계 있으면 큰 테이블이 probe 로 가는 REPLICATED, PostgreSQL `ANALYZE` 뒤 조인 pushdown.

## 대응 테스트
- [tests/test_09_cbo.py](../tests/test_09_cbo.py)

## 참고
- 비용 기반 최적화: https://trino.io/docs/current/optimizer/cost-based-optimizations.html
- 통계: https://trino.io/docs/current/optimizer/statistics.html, `ANALYZE`: https://trino.io/docs/current/sql/analyze.html
- 동적 필터: https://trino.io/docs/current/admin/dynamic-filtering.html
- EXPLAIN: https://trino.io/docs/current/sql/explain.html
