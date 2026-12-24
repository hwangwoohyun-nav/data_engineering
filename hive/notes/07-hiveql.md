# 07. HiveQL: 조인, 집계, 정렬

**한 줄 요약**: HiveQL 은 표준 SQL 에 "분산 실행이 드러나는" 문법이 섞여 있다. 조인은 작은 쪽을 브로드캐스트하는 MapJoin 이 기본이고, `ORDER BY` 는 reducer 하나로 모으는 전역 정렬이지만 `SORT BY` 는 reducer 마다 따로 정렬한다. `DISTRIBUTE BY`/`CLUSTER BY` 는 어느 reducer 로 보낼지를 직접 정하는 문법이다.

## 핵심 개념
- **조인 전략**: `hive.auto.convert.join=true`(기본) 면 작은 테이블(`hive.auto.convert.join.noconditionaltask.size` 이하)을 메모리에 올려 **Map Join Operator** 로 셔플 없이 조인한다. 끄면 양쪽을 조인 키로 셔플하는 **Merge Join Operator** (`Reducer 2 <- Map 1, Map 3`). `EXPLAIN` 으로 확인한다.
- **조인 종류**: INNER/LEFT/RIGHT/FULL OUTER, `LEFT SEMI JOIN`(= EXISTS, 오른쪽이 여러 번 매치돼도 중복 없음). **ANTI JOIN 문법은 없다** (Spark 전용) → `LEFT JOIN … WHERE 오른쪽 IS NULL` 또는 `NOT EXISTS`. ON 없는 cross product 와 부등호 조인(`ON a.x < b.y`) 도 된다 (`hive.strict.checks.cartesian.product=false` 기본).
- **정렬 네 가지** (`SET mapreduce.job.reduces=2` 로 reducer 를 둘로 두고 보면):
  | 문법 | 의미 | 결과 |
  |---|---|---|
  | `ORDER BY` | 전역 정렬 | reducer 하나 (`Reducer 2` 만) |
  | `SORT BY` | reducer 안에서만 정렬 | 각 조각은 정렬, 전체는 아님 |
  | `DISTRIBUTE BY k` | 같은 k 는 같은 reducer 로 | 출력에서 같은 k 가 연속 |
  | `CLUSTER BY k` | `DISTRIBUTE BY k SORT BY k` | |
- **집계**: `GROUPING SETS/ROLLUP/CUBE` 와 `grouping(col)` (소계 행이면 1). `count(DISTINCT)`, `collect_set/list`, `percentile`(정확), `percentile_approx`(히스토그램 근사, 5행에서 25.0 이 나온다).
- **window**: `row_number/lag/sum … OVER (PARTITION BY … ORDER BY … ROWS BETWEEN …)`. WHERE 에서는 못 쓰고 서브쿼리로 감싼다.
- **집합 연산**: `UNION`(중복 제거)/`UNION ALL`, `INTERSECT`, `EXCEPT` 모두 된다. CTE(`WITH`) 도.
- **LIMIT**: `LIMIT n OFFSET m` 과 MySQL 식 `LIMIT m, n` 둘 다. NULL 정렬은 ASC 에서 마지막, DESC 에서 처음 (`hive.default.nulls.last=true`), `NULLS LAST/FIRST` 로 바꾼다.
- **서브쿼리**: WHERE 의 `IN`, 상관 `EXISTS`, 스칼라 서브쿼리(`> (SELECT avg(…))`) 지원 (Hive 2.3+).

## 헷갈렸던 점 / 함정
- **4.2.1 버그**: `count(DISTINCT x)` 와 컬렉션 상태를 가진 UDAF(`collect_set`, `collect_list`, `percentile`) 를 **한 쿼리에 섞으면** reducer 병합에서 `ClassCastException: LazyBinaryArray` / `argument type mismatch` 로 Tez vertex 가 실패한다. 각각 따로 하거나 서브쿼리로 나눈다. `max` 같은 스칼라 상태 UDAF 나 `percentile_approx` 는 섞어도 된다.
- `SORT BY` 결과를 "정렬됐다" 고 믿으면 안 된다. reducer 가 하나일 때만 우연히 전역 정렬이다.
- `DISTRIBUTE BY` 는 같은 키를 같은 reducer 로 보낼 뿐 reducer 안의 순서는 보장하지 않는다 (그래서 `SORT BY` 를 붙인다).

## 오해 → 실제
- **오해**: `LEFT ANTI JOIN` 이 된다.
  **실제**: `ParseException … 'LEFT' 'ANTI'`. `test_join_kinds`.
- **오해**: `count(DISTINCT)` 와 `collect_set`/`percentile` 을 한 SELECT 에 쓸 수 있다.
  **실제**: 4.2.1 에서 Tez vertex 실패. `test_grouping_sets_rollup_cube`.
- **오해**: `percentile_approx(amt, 0.5)` 는 5개 값 중간값 30 을 준다.
  **실제**: 25.0 (근사). 정확한 값은 `percentile`. `test_grouping_sets_rollup_cube`.
- (맞은 예측) MapJoin 기본/끄면 Merge Join + 셔플, SEMI JOIN 중복 없음, SORT BY 는 reducer 별, UNION 중복 제거, INTERSECT/EXCEPT, 부등호/cross 조인 허용, `LIMIT n OFFSET m`.

## 대응 테스트
- [tests/test_07_hiveql.py](../tests/test_07_hiveql.py)

## 참고
- 조인: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+Joins , MapJoin 최적화: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+JoinOptimization
- SORT BY/DISTRIBUTE BY/CLUSTER BY: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+SortBy
- GROUPING SETS: https://cwiki.apache.org/confluence/display/Hive/Enhanced+Aggregation%2C+Cube%2C+Grouping+and+Rollup , window: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+WindowingAndAnalytics
- 서브쿼리: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+SubQueries
