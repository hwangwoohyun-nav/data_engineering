# 06. 쿼리 실행과 통계

**한 줄 요약**: StarRocks 의 CBO 는 `_statistics_` DB 에 모아 둔 열 통계(행 수·min/max·null·ndv)로 `cardinality` 를 추정해 조인 순서·분산 방식을 고른다. 통계는 **첫 적재 때 자동으로** 모이고, 치우친 분포는 **히스토그램** 이 있어야 맞게 추정한다. 추정은 `EXPLAIN`, 실측은 **쿼리 프로파일**(`SHOW PROFILELIST` → `ANALYZE PROFILE`) 로 본다.

## 핵심 개념
- **통계가 생기는 때**: FE 설정 `enable_statistic_collect_on_first_load=true`(기본) 라 테이블에 처음 적재하면 즉시 FULL 통계가 생긴다 (`SHOW STATS META` 의 `Properties: {full_once_times=1}`). 이후는 자동 수집 스케줄러(`enable_statistic_collect`, 작은 테이블은 수시로, 큰 테이블은 12시간 이상 간격·건강도 기준) 또는 `ANALYZE TABLE t [WITH SYNC MODE]`. 저장소는 `_statistics_.column_statistics`(ndv 는 HLL 이라 `hll_cardinality(ndv)` 로 읽는다).
- **추정 공식**: 등호 조건은 `행 수 / ndv` (200000/100 = 2000), 범위 조건은 min/max 비율. 분포가 치우치면(k=5 가 20만 행) 기본 통계로는 여전히 `400000/100 = 4000` 으로 틀린다. `ANALYZE TABLE t UPDATE HISTOGRAM ON k` 로 히스토그램(MCV 포함, `_statistics_.histogram_statistics`) 을 만들면 실제(202000)에 가깝게 추정한다.
- **EXPLAIN 단계**: `EXPLAIN LOGICAL`(논리 트리 + `Estimates: {row, cpu, memory, network, cost}`) < `EXPLAIN`(프래그먼트/노드, `cardinality=`) < `EXPLAIN VERBOSE`(타입·nullable·**runtime filter**) < `EXPLAIN COSTS`(노드마다 `column statistics: [min, max, null 비율, 평균 크기, ndv] ESTIMATE`).
- **조인 플랜 읽기**: `|----N:EXCHANGE` 가 조인의 오른쪽(build, 해시 테이블 쪽) 입력이고, 그 `EXCHANGE ID: N` 을 가진 프래그먼트가 build 테이블이다. 작은 테이블을 어느 순서로 써도 build 쪽으로 간다. `s.k < 10` 같은 조건은 등호 조인을 타고 반대편 스캔에도 붙는다(predicate propagation). `GROUP BY` 가 조인 키와 관련 있으면 조인 전에 먼저 부분 집계한다.
- **runtime filter**: build 쪽에서 모은 조인 키 집합(bloom/in filter)을 probe 쪽 스캔에 내려보내 읽을 행을 줄인다. `EXPLAIN VERBOSE` 의 `build runtime filters: filter_id = 0, build_expr = (4: k)` / `probe runtime filters: ... probe_expr = (2: k)`.
- **프로파일**: `SET enable_profile = true` 로 돌린 쿼리는 `SHOW PROFILELIST` 에 남고 `ANALYZE PROFILE FROM '<QueryId>'` 가 트리로 보여 준다. `Summary`(TotalTime, Scan/Network 비율, 가장 느린 노드 Top N, 기본값과 다른 세션 변수), 노드마다 `Estimates`(추정) 와 `OutputRows`(실측) 를 나란히 둔다. 출력에 ANSI 색 코드가 섞여 있다.
- **병렬도**: 파이프라인 엔진(`enable_pipeline_engine=1`) 에서는 `pipeline_dop`(0 = 자동, BE 코어/2) 가 병렬도이고 `parallel_fragment_exec_instance_num`(1) 은 옛 엔진 변수다.

## 헷갈렸던 점 / 함정
- "통계 없는 플랜" 을 보려고 `enable_statistic_collect=false` 로 바꿔도 소용없다. 첫 적재 통계는 별도 설정(`enable_statistic_collect_on_first_load`) 이다.
- `ANALYZE TABLE` 을 다시 돌려도 `cardinality` 가 안 바뀌면 분포 문제다 — 기본 통계는 ndv 뿐이라 균등 가정이다. 히스토그램은 자동 수집 대상이 아니므로 직접 만든다.
- 행 수는 통계와 별개로 tablet 메타에서 바로 반영된다(두 번째 적재 뒤 `ANALYZE` 없이도 200000→400000). ndv/min/max 만 낡는다.
- `SHOW PROFILELIST` 의 `Statement` 는 잘려 있다. query id 로 찾으려면 `SELECT last_query_id()` 를 쓴다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 새 테이블에 INSERT 만 한 상태에는 통계가 없다.
  **실제**: 적재 직후 `SHOW STATS META` 에 `FULL`, `full_once_times=1`. (`test_statistics_are_collected_on_first_load`)
- **오해**: 치우친 데이터를 더 넣고 `ANALYZE TABLE` 을 다시 하면 `k = 5` 추정이 맞아진다.
  **실제**: 4000 그대로. `UPDATE HISTOGRAM ON k` 뒤에야 201986. (`test_skew_needs_a_histogram`)
- **오해**: runtime filter 는 기본 `EXPLAIN` 에도 나온다.
  **실제**: `EXPLAIN VERBOSE` 에만. (`test_runtime_filters_only_in_verbose`)

## 대응 테스트
- [tests/test_06_query_plan.py](../tests/test_06_query_plan.py)

## 참고
- CBO 통계 수집: https://docs.starrocks.io/docs/using_starrocks/Cost_based_optimizer/
- EXPLAIN: https://docs.starrocks.io/docs/sql-reference/sql-statements/cluster-management/plan_profile/EXPLAIN/
- 쿼리 프로파일: https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_overview/ , ANALYZE PROFILE: https://docs.starrocks.io/docs/sql-reference/sql-statements/cluster-management/plan_profile/ANALYZE_PROFILE/
- 파이프라인 엔진/병렬도: https://docs.starrocks.io/docs/administration/management/resource_management/pipeline_engine/ (옛 문서는 `parallel_fragment_exec_instance_num` 을 말한다)
