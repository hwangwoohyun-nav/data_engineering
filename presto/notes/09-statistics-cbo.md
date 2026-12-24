# 09. 통계와 비용 기반 최적화 (CBO)

**한 줄 요약**: 옵티마이저는 커넥터가 주는 **테이블/열 통계** 로 행 수를 추정해 조인 분산 방식(broadcast/partitioned) 과 조인 순서를 고른다. Hive 테이블은 CTAS 직후 행 수만 있고 열 통계는 `ANALYZE` 나 `collect_column_statistics_on_write` 로 채워야 한다. 통계가 없으면 `EXPLAIN` 에 `rows: ? (?)` 가 찍히고 `ELIMINATE_CROSS_JOINS` 로 물러난다.

## 핵심 개념
- **통계 종류** (`SHOW STATS FOR t`): 열마다 `data_size`(varchar 만), `distinct_values_count`(NDV), `nulls_fraction`, `low_value`/`high_value`(숫자·날짜만, varchar 는 Hive 에서 NULL), `histogram`. 요약 행(`column_name = NULL`) 에 `row_count`.
- **출처는 커넥터마다 다르다**:
  - `tpch`: 커넥터가 처음부터 전부 안다 (NDV 포함).
  - `hive`: CTAS 는 `numrows` 만 메타스토어에 남긴다. `ANALYZE hive.s.t` 가 열 통계를 모아 HMS 에 쓴다 (`"t$properties".column_stats_accurate` 에 열 목록). 세션 `hive.collect_column_statistics_on_write=true` 면 CTAS/INSERT 때 같이 모은다. ANALYZE 속성은 `partitions` 하나 (`system.metadata.analyze_properties`).
  - `iceberg`: 매니페스트의 min/max/null 수 덕에 **ANALYZE 없이** `low/high/nulls_fraction` 이 있고 NDV 만 없다. `ANALYZE` 가 NDV 를 채운다 (근사값: custkey 1000 → ±5%).
- **EXPLAIN 의 Estimates**: `{source: CostBasedSourceInfo, rows: 300 (5.27kB), cpu, memory, network}`. 모르면 `?`. `ScanFilterProject` 는 Scan/Filter/Project 세 단계 추정을 `/` 로 이어 보여준다. 필터 추정은 NDV 기반 (customer 1,500 행 / mktsegment NDV 5 = 300).
- **조인 분산**: `Distribution: REPLICATED`(build 쪽을 모든 노드에 복제) 또는 `PARTITIONED`(양쪽을 키로 재분배). `join_distribution_type` 세션 속성 `AUTOMATIC`(기본)/`BROADCAST`/`PARTITIONED`. AUTOMATIC 에선 `join_max_broadcast_table_size`(기본 100MB) 보다 큰 build 는 복제하지 않는다 — `1kB` 로 줄이면 같은 쿼리가 PARTITIONED 가 된다. 계획에서 `RemoteStreamingExchange[REPLICATE]` 아래가 build 쪽이고, 작은 customer(300 행) 가 거기 간다.
- **조인 순서**: `join_reordering_strategy` = `AUTOMATIC`(기본, 비용 기반)/`ELIMINATE_CROSS_JOINS`/`NONE`(문법 순서 그대로). `FROM nation, orders, customer WHERE nation-customer, customer-orders` 처럼 인접하지 않은 순서면 `NONE` 에선 `CrossJoin` 이 계획에 나타나고 나머지는 없앤다. 통계가 없을 땐 AUTOMATIC 도 `ELIMINATE_CROSS_JOINS` 처럼 동작한다.
- **`SHOW STATS FOR (SELECT ... WHERE ...)`**: WHERE 가 커넥터로 pushdown 되는 술어(Hive 는 파티션 열) 여야 한다. 일반 열 조건은 `Only predicates that can be pushed down are supported`.
- **HBO (history-based optimization)**: 같은 모양의 계획을 실행한 이력(실제 행 수) 을 Redis 등에 저장해 다음 추정에 쓴다 (`optimizer.use-history-based-plan-statistics`). 저장소가 필요해 이 장에선 다루지 않았다.

## 헷갈렸던 점 / 함정
- 통계가 없어도 이 예제는 REPLICATED 를 골랐다. 통계 없는 작은 테이블이 우연히 build 쪽이었을 뿐이고, 보장은 없다.
- ANALYZE 의 NDV 는 근사값(HyperLogLog) 이라 정확히 1000 이 아니다 (990 / 1000 / 14836 등). 테스트는 ±5% 로 본다.
- Hive 의 varchar 열은 `low/high` 가 없다 (`data_size` 만). Iceberg 는 varchar 도 min/max 가 있다 (`'F'`~`'P'`).

## 오해 → 실제
- **오해**: `SHOW STATS FOR (SELECT * FROM t WHERE orderstatus = 'F')` 로 필터 뒤 추정 행 수를 볼 수 있다.
  **실제**: Hive 일반 열 조건은 거부된다. 필터 추정은 `EXPLAIN` 의 Estimates 로 본다 (`test_analyze_fills_column_stats_and_estimates`).
- **오해**: Iceberg 테이블도 ANALYZE 전엔 행 수만 있다.
  **실제**: min/max/null 은 매니페스트에서 바로 나온다. NDV 만 ANALYZE 가 필요하다 (`test_iceberg_and_tpch_have_stats_without_analyze`).
- 맞은 예측: CTAS 직후 Hive 는 행 수만, 통계 없으면 `?`, ANALYZE 뒤 필터 추정 300, 세션 속성으로 분산 방식 강제, NONE 에서 CrossJoin.

## 대응 테스트
- [tests/test_09_statistics_cbo.py](../tests/test_09_statistics_cbo.py)

## 참고
- 비용 기반 최적화: https://prestodb.io/docs/current/optimizer/cost-based-optimizations.html
- 테이블 통계 / EXPLAIN 의 비용: https://prestodb.io/docs/current/optimizer/statistics.html , https://prestodb.io/docs/current/optimizer/cost-in-explain.html
- ANALYZE / SHOW STATS: https://prestodb.io/docs/current/sql/analyze.html , https://prestodb.io/docs/current/sql/show-stats.html
- Hive 커넥터 통계 수집: https://prestodb.io/docs/current/connector/hive.html#table-statistics
- HBO: https://prestodb.io/docs/current/optimizer/history-based-optimization.html
