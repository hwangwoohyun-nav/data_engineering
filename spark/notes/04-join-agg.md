# 04. 조인과 집계: join 종류, groupBy/agg, window, pivot

**한 줄 요약**: 조인은 "키가 같은 행의 곱" 이라 null 키는 어떤 종류에서도 서로 매칭되지 않고 중복 키는 행을 늘린다. 집계는 `groupBy().agg()` 로 여러 개를 한 번에, "그룹 안의 순위/누적/이전 행" 은 window 함수로 푼다. window 의 기본 프레임은 ROWS 가 아니라 **RANGE** 다.

## 핵심 개념
- **join(other, on, how)**: `how` = `inner`(기본) / `left` / `right` / `full` / `left_semi` / `left_anti` / `cross`.
  - `left_semi` 는 "오른쪽에 존재하는 왼쪽 행" (오른쪽 컬럼 없음, 중복 안 늘어남), `left_anti` 는 그 반대. `IN` / `NOT IN` 서브쿼리의 DataFrame 판.
  - `on="user"` 처럼 **문자열** 키를 주면 키 컬럼이 하나로 합쳐지고 **결과의 맨 앞** 으로 온다 (SQL `USING`). `orders.user == users.user` 처럼 **표현식** 키를 주면 양쪽 `user` 가 모두 남아 `select("user")` 가 `AMBIGUOUS_REFERENCE`. `users.user` 처럼 DataFrame 으로 한정한다.
  - null 키는 `inner/left/right/full` 어디서도 서로 매칭되지 않는다. null 끼리 묶고 싶으면 `eqNullSafe`.
  - 조건 없는 `join()` 과 `crossJoin()` 은 카티전 곱 (`spark.sql.crossJoin.enabled` 기본 true).
- **groupBy("k").agg(...)**: `F.sum/count/max/countDistinct/approx_count_distinct/collect_list` 등 여러 집계를 한 번에. null 도 하나의 그룹. `groupBy()` 없이 `agg` 면 전체 집계. `collect_list` 와 `first` 의 순서는 **보장되지 않는다**.
- **pivot("col", [values])**: 값 목록을 주면 job 하나가 줄고(안 주면 distinct 로 먼저 구함) 컬럼 순서가 고정된다.
- **window**: `Window.partitionBy(...).orderBy(...)` 위에 `F.row_number/rank/dense_rank/lag/lead/sum...().over(w)`.
  - `rank` 는 동점 뒤 순위를 건너뛰고(1,2,2,4), `dense_rank` 는 안 건너뛰고(1,2,2,3), `row_number` 는 동점도 임의로 가른다.
  - "그룹별 최신 행" = `row_number().over(partitionBy(key).orderBy(ts.desc())) == 1`. `dropDuplicates` 와 달리 결정적.
  - **기본 프레임**: `orderBy` 가 있으면 `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`. RANGE 는 "같은 정렬값" 을 한 덩어리로 보므로 **동점 행이 같은 누적값** 을 받는다. 행 단위 누적은 `rowsBetween(Window.unboundedPreceding, Window.currentRow)` 를 명시.
  - `partitionBy` 가 없는 window 는 전체가 파티션 하나로 모여 병렬성이 없다 (경고 `WindowExec: No Partition Defined`).

## 헷갈렸던 점 / 함정
- 조인 뒤 행 수가 늘었으면 오른쪽 키 중복을 의심한다. 차원 테이블은 조인 전에 `dropDuplicates` 또는 "최신 행" window 로 유일하게 만든다.
- `on="k"` 조인 결과의 컬럼 순서가 바뀐다(키가 앞). `select("*")` 로 파일에 쓰고 위치 기반으로 읽는 하류가 있으면 깨진다.
- 누적합 window 에 `rowsBetween` 을 빼먹으면 동점에서 값이 "뛴다". 금액·점수처럼 동점이 흔한 컬럼으로 정렬할 때 특히.
- `collect_list` 결과를 "시간순" 으로 믿지 말 것. 필요하면 struct 로 묶어 `array_sort` 하거나 window 로 먼저 정렬한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `left_semi` 결과의 컬럼은 왼쪽 DataFrame 과 순서까지 같다.
  **실제**: 문자열 키 조인은 키 컬럼을 맨 앞으로 옮긴다 (`["user", "id", "day", "amount"]`). inner/left 도 마찬가지. (`test_join_types`, `test_join_key_column_duplication_and_ambiguity`)
- **오해**: window `sum` 에 `orderBy` 만 주면 행 단위 누적합이다.
  **실제**: RANGE 프레임이라 amount=70 인 두 행이 둘 다 200 을 받는다. `rowsBetween` 을 주면 130, 200. (`test_window_default_frame_is_range_so_ties_share_running_sum`)
- (산수 실수) `rank` 에서 동점 다음 순위 계산을 잘못했다. Spark 동작은 예측대로였다.

## 스스로 답해볼 질문
1. 큰 테이블 두 개를 조인할 때 Spark 는 어떤 조인 전략을 고르는가? 작은 쪽을 broadcast 하면 무엇이 사라지나? (09장)
2. `countDistinct` 가 `approx_count_distinct` 보다 훨씬 비싼 이유는? 어느 수준에서 근사를 허용할 것인가?
3. `lag` 로 "직전 주문과의 차이" 를 구할 때 파티션 경계의 첫 행은 어떻게 처리할 것인가?

## 대응 테스트
- [tests/test_04_join_agg.py](../tests/test_04_join_agg.py)

## 참고
- DataFrame.join: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.join.html
- SQL JOIN 종류 (semi/anti 포함): https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-join.html
- GroupedData (agg, pivot): https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/grouping.html
- Window: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/window.html
- Window 함수와 프레임 (RANGE 기본): https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-window.html
- null 의미론 (조인·집계): https://spark.apache.org/docs/latest/sql-ref-null-semantics.html
