# 09. 옵티마이저: Catalyst, explain 읽기, 조인 전략, AQE, 통계

**한 줄 요약**: 쿼리는 Parsed → Analyzed → Optimized(Catalyst 규칙) → Physical(전략 선택) 네 단계를 거치고, AQE 가 켜져 있으면 **실행 중** 셔플 통계로 물리 계획을 다시 고른다. 조인 전략은 "작은 쪽 크기를 아느냐" 로 결정되므로, 크기를 알려 주는 것(파일 통계, 힌트, ANALYZE)이 튜닝의 절반이다.

## 핵심 개념
- **explain 모드**: `simple`(물리만, 기본) / `extended`(4단계) / `formatted`(노드 번호 + 상세) / `cost`(통계 포함) / `codegen`. Parsed 단계에서 아직 해석 안 된 노드는 `'Filter ('x > 3)` 처럼 `'` 가 붙는다. Column API 로 만든 식은 이미 해석돼 있고 문자열 조건만 미해석.
- **Catalyst 규칙 (Optimized Logical Plan)**: 상수 접기(`1 + 1` → `2`), 필터 푸시다운(조인·프로젝션 아래로, 파일 스캔의 `PushedFilters` 까지), 컬럼 프루닝(`ReadSchema` 에 쓰는 컬럼만), 필터 합치기. 조인 키에는 `IsNotNull(k)` 를 **옵티마이저가 덧붙여** 푸시다운한다 (null 키는 매칭 안 되니까). `spark.sql.optimizer.excludedRules` 로 특정 규칙을 빼고 차이를 볼 수 있다.
- **조인 전략 (Physical Plan)**:
  - `BroadcastHashJoin`: 한쪽이 `spark.sql.autoBroadcastJoinThreshold`(기본 `10485760b` = 10MB, **단위가 붙은 문자열**) 보다 작다고 **추정** 되면. 셔플 없음. parquet 은 파일 크기로 추정하고, `createDataFrame` 으로 만든 것은 통계가 없다.
  - `SortMergeJoin`: 둘 다 크면. 양쪽 셔플 + 정렬. 임계값을 `-1` 로 두면 항상 이것.
  - `ShuffledHashJoin`: 힌트 `shuffle_hash` 로.
  - `BroadcastNestedLoopJoin`: 등호 조건이 아닌 조인(`a.k > b.k + 98`). 해시를 못 쓰니 곱 연산. 피할 것.
  - 힌트 `F.broadcast(df)` / `df.hint("broadcast" | "merge" | "shuffle_hash")` 는 임계값을 무시하고 강제한다.
- **AQE (`spark.sql.adaptive.enabled`, 기본 true)**: 실행 전 계획은 `AdaptiveSparkPlan isFinalPlan=false`. 셔플 스테이지가 끝날 때마다 실제 크기로 (1) 셔플 파티션 합치기(`AQEShuffleRead coalesced`), (2) 조인 전략/빌드 사이드 변경(정적 추정으로 `BuildLeft` 였던 것이 실행 후 `BuildRight`), (3) 편중 조인 분할. 실행 후 `explain` 은 `== Final Plan ==` 과 `== Initial Plan ==` 을 함께 보여 준다.
- **ReusedExchange**: 같은 서브트리(같은 집계)를 두 번 쓰면 셔플 결과를 재사용한다. AQE 에서는 **실행 후 최종 계획** 에만 보이고, AQE 를 끄면 계획 단계부터 보인다. 캐시 없이도 되는 재사용(07장 질문 2 의 답).
- **통계와 CBO**: `ANALYZE TABLE t COMPUTE STATISTICS` 는 카탈로그에 크기·행 수를 저장한다(`DESCRIBE EXTENDED` 의 `Statistics`). 그러나 `spark.sql.cbo.enabled` 가 **기본 false** 라 계획의 `Statistics(...)` 에는 `sizeInBytes` 만 쓰이고, 켜야 `rowCount=` 가 들어가 조인 순서·전략 추정에 쓰인다.

## 헷갈렸던 점 / 함정
- 실행 전 `explain()` 과 실행 후 `explain()` 이 다르다. "왜 UI 와 계획이 다르지" 는 대개 AQE. 최종 계획은 action 뒤 `df.explain()` 또는 UI 의 SQL 탭.
- 브로드캐스트 추정은 **압축된 parquet 파일 크기** 기준이다. 메모리에 풀면 수 배가 되어 driver OOM 이 날 수 있다. 임계값을 무턱대고 올리지 말 것.
- `createDataFrame` 결과는 통계가 없어 정적 계획이 엉뚱할 수 있다. 실제 데이터는 파일/테이블에서 읽거나 AQE 에 맡긴다.
- `ANALYZE TABLE` 만으로 계획이 바뀌지 않는다. CBO 를 켜지 않으면 행 수는 저장만 된다.
- 조인 전략 문자열(`BuildLeft/BuildRight`)은 "어느 쪽을 해시 테이블로 만들어 브로드캐스트하나" 다. 작은 쪽이어야 한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: Parsed Logical Plan 의 모든 노드에 `'` 가 붙는다.
  **실제**: `select((col("id") + 1).alias("x"))` 는 Column API 가 만든 시점에 해석돼 `Project [(id#0L + ...)]` 로 보이고, 문자열 `filter("x > 3")` 만 `'Filter ('x > 3)`. (`test_explain_modes_show_four_plans`)
- **오해**: 통계 없는 작은 DataFrame 과의 조인은 계획 시점에 `SortMergeJoin` 이고 AQE 가 BHJ 로 바꾼다.
  **실제**: 정적 추정으로도 BHJ 를 골랐지만 **빌드 사이드가 틀렸다** (`BuildLeft` = big 의 집계). 실행 후 `BuildRight` 로 바뀌었다. (`test_aqe_changes_join_strategy_at_runtime`)
- **오해**: `ReusedExchange` 는 실행 전 계획에 보인다.
  **실제**: AQE 에서는 실행 후에만. AQE 를 끄면 실행 전에도 보인다. (`test_reused_exchange_and_analyze_table_statistics`)
- **오해**: `ANALYZE TABLE` 뒤 `explain(mode="cost")` 에 `rowCount` 가 나온다.
  **실제**: `cbo.enabled=true` 여야 나온다. (같은 테스트)
- **오해**: `autoBroadcastJoinThreshold` 는 정수로 읽힌다.
  **실제**: `"10485760b"`. `int()` 하면 깨진다. (`test_join_strategy_broadcast_vs_sort_merge`)
- **오해**: 푸시된 필터는 내가 쓴 조건만이다.
  **실제**: 조인 키의 `IsNotNull(k)` 가 추가돼 있다. (`test_catalyst_rewrites_constant_folding_and_filter_pushdown`)

## 스스로 답해볼 질문
1. 편중된 키 하나가 조인을 지배할 때 AQE 의 skew join(`spark.sql.adaptive.skewJoin.enabled`)은 무엇을 쪼개고, 쪼갤 수 없는 경우는 언제인가?
2. 브로드캐스트 조인이 driver 를 거치는 이유는? executor 간 직접 전송이 아닌 이유는?
3. `explain(mode="codegen")` 의 `*(1)` 번호는 무엇을 뜻하고, 어떤 연산자가 코드 생성을 끊나?

## 대응 테스트
- [tests/test_09_optimizer.py](../tests/test_09_optimizer.py)

## 참고
- SQL Performance Tuning (broadcast, AQE, hints, CBO): https://spark.apache.org/docs/latest/sql-performance-tuning.html
- Join hints: https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-hints.html#join-hints
- `DataFrame.explain` 모드: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.explain.html
- ANALYZE TABLE: https://spark.apache.org/docs/latest/sql-ref-syntax-aux-analyze-table.html
- Catalyst 소개 (Databricks 블로그, 2015): https://www.databricks.com/blog/2015/04/13/deep-dive-into-spark-sqls-catalyst-optimizer.html
- Configuration — `spark.sql.optimizer.excludedRules`, `spark.sql.cbo.enabled`: https://spark.apache.org/docs/latest/configuration.html#runtime-sql-configuration
