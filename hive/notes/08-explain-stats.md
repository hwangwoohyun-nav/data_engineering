# 08. 실행 계획과 통계

**한 줄 요약**: `EXPLAIN` 은 쿼리가 Tez DAG 를 타는지, 아니면 HS2 가 바로 파일을 읽거나(fetch task) 메타스토어 통계만으로 답하는지를 보여 준다. 통계는 INSERT 때 자동 수집되지만 **통계만으로 답하는 최적화는 managed 테이블에만** 적용되고, Hive 4 의 `CREATE TABLE` 이 만드는 (번역된) external 테이블은 늘 스캔한다.

## 핵심 개념
- **세 가지 실행 경로**
  | 경우 | 계획 | 설정 |
  |---|---|---|
  | 단순 SELECT/필터/LIMIT (집계·조인 없음) | `Fetch Operator` 만, DAG 없음 — HS2 가 직접 읽는다 | `hive.fetch.task.conversion=more` (기본). `none` 이면 Tez |
  | managed 테이블의 `count(*)`/`min`/`max`, 통계가 정확할 때 | `Fetch Operator limit:1`, TableScan 없음 | `hive.compute.query.using.stats=true` (기본) |
  | 그 밖 | `Map 1`, `Reducer 2 …` vertex 로 된 Tez DAG | |
- **통계 수집**: INSERT/CTAS 는 `hive.stats.autogather=true` 로 `numRows`/`numFiles`/`totalSize` 와 열 통계를 수집하고 `COLUMN_STATS_ACCURATE={"BASIC_STATS":"true","COLUMN_STATS":{…}}` 를 남긴다. **`LOAD DATA` 는 행 수를 모르므로** `COLUMN_STATS_ACCURATE` 를 지우고(numRows 는 옛 값 그대로) 다음 `count(*)` 는 다시 센다. `ANALYZE TABLE t COMPUTE STATISTICS [FOR COLUMNS a, b]` 로 다시 모은다. 열 통계는 `DESCRIBE FORMATTED t col` 이 `(항목, 값)` 세로 목록으로 보여 준다 (`min`, `max`, `num_nulls`, `distinct_count`(HLL 근사), …).
- **계획 읽기** (`hive.explain.user=true` 기본, 트리 형식): `TableScan [TS_0] (rows=100 width=90)` 의 rows 는 통계 추정치. `Filter Operator (rows=51)` 는 `id < 50` 을 min/max 로 추정한 것. `EXPLAIN ANALYZE` 는 실제로 실행해 `rows=51/50`(추정/실제) 을 보여 준다. `EXPLAIN CBO` 는 Calcite 논리 계획(`HiveAggregate`/`HiveFilter`/`HiveTableScan`). 첫 줄 `Plan optimized by CBO.` 는 `hive.cbo.enable=false` 면 사라진다.
- **Predicate pushdown**: 고전 형식(`SET hive.explain.user=false`, `STAGE PLANS`) 에서만 `TableScan` 의 `filterExpr:` 가 보인다. ORC 는 이것으로 stripe/row group 을 건너뛰지만 블록 단위라 `Filter Operator` 는 그대로 남는다. `hive.optimize.ppd=false` 면 `filterExpr` 가 없어진다.
- **벡터화**: `hive.vectorized.execution.enabled=true` 기본. 트리 계획의 `Map 1 vectorized`/`Reducer 2 vectorized`, `EXPLAIN VECTORIZATION` 의 `Execution mode: vectorized`, `inputFileFormats: …OrcInputFormat`. 텍스트 테이블도 Map 은 벡터화된다.
- **세션 설정**: `SET k=v` 는 세션 범위(다른 연결엔 안 보인다), `SET k` 로 읽고, `SET -v` 는 전부(1000개 넘게), `RESET` 은 모두 기본값으로. 없는 키는 `k is undefined`.

## 헷갈렸던 점 / 함정
- `CREATE TABLE` 로 만든 테이블의 `count(*)` 가 통계로 안 풀린다면 external 로 번역됐기 때문이다 (`TRANSLATED_TO_EXTERNAL`). 외부에서 파일이 바뀔 수 있어 Hive 가 통계를 믿지 않는다. `SET TBLPROPERTIES ('EXTERNAL'='FALSE')` 또는 ACID 테이블이면 풀린다.
- 통계가 "정확" 해도 `COLUMN_STATS_ACCURATE` 가 없으면 추정치로만 쓴다. 외부에서 파일을 넣었거나 LOAD 한 뒤엔 `ANALYZE` 를 돌린다.
- `EXPLAIN` 의 rows 는 추정이다. `EXPLAIN ANALYZE` 로 실제와 비교해 통계가 틀렸는지 본다.

## 오해 → 실제
- **오해**: INSERT 로 통계가 모인 테이블은 `count(*)` 를 통계로 답한다.
  **실제**: managed 테이블만. 번역된 external 테이블은 `Map 1` + `TableScan` 으로 다시 센다. `test_insert_autogathers_stats_and_managed_count_star_is_answered_from_them`.
- **오해**: 트리 형식 `EXPLAIN` 에 `filterExpr` 가 나온다.
  **실제**: 고전 형식(`hive.explain.user=false`)에서만. `test_predicate_pushdown_into_orc_scan`.
- **오해**: `DESCRIBE FORMATTED t col` 은 헤더 행 + 값 행(가로)이다.
  **실제**: `(col_name, id)`, `(min, 0)` … 세로 목록. `test_column_stats_and_describe_formatted_column`.
- **오해**: CBO 를 끄면 `Plan not optimized by CBO.` 가 찍힌다 (04장의 multi-insert 처럼).
  **실제**: 아예 그 줄이 없다. `test_explain_shows_row_estimates_from_stats_and_cbo`.
- (맞은 예측) fetch task 경로와 `none` 으로 끄기, LOAD 뒤 통계 부정확, ANALYZE FOR COLUMNS 의 min/max, `EXPLAIN ANALYZE` 의 `rows=N/M`, 벡터화.

## 대응 테스트
- [tests/test_08_explain_stats.py](../tests/test_08_explain_stats.py)

## 참고
- EXPLAIN: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+Explain
- 통계: https://cwiki.apache.org/confluence/display/Hive/StatsDev , CBO: https://cwiki.apache.org/confluence/display/Hive/Cost-based+optimization+in+Hive
- 벡터화: https://cwiki.apache.org/confluence/display/Hive/Vectorized+Query+Execution
- 설정 (`hive.fetch.task.conversion`, `hive.compute.query.using.stats`, `hive.optimize.ppd`): https://cwiki.apache.org/confluence/display/Hive/Configuration+Properties
