# 06. 파티션과 셔플: narrow/wide, stage/task, repartition/coalesce

**한 줄 요약**: 파티션 수 = task 수 = 병렬도 = 출력 파일 수. 파티션 경계를 넘지 않는 연산(narrow)은 한 stage 에 묶이고, 키 기준으로 데이터를 다시 나누는 연산(wide)은 `Exchange`(셔플)로 stage 를 가른다. 셔플 뒤 파티션 수는 `spark.sql.shuffle.partitions` 이지만 AQE 가 작은 파티션을 합친다.

## 핵심 개념
- **파티션**: RDD/DataFrame 을 쪼갠 단위. `df.rdd.getNumPartitions()`, 내용은 `rdd.glom()`, 파티션별 처리는 `mapPartitions`, 어느 파티션인지는 `F.spark_partition_id()`. `spark.range(0, n, 1, 4)` 처럼 소스에서 정해지거나, 파일 소스는 파일 크기/`maxPartitionBytes` 로 정해진다.
- **narrow vs wide**: `filter/select/withColumn/map/coalesce` 는 파티션을 그대로 두고(물리 계획에 `Exchange` 없음) 한 stage 안에서 task 하나가 파이프라인으로 처리한다. `groupBy/join/distinct/orderBy/repartition` 은 `Exchange` 를 만들고 stage 가 나뉜다 → task 수가 `[입력 파티션 수, shuffle.partitions]` 로 바뀐다.
- **shuffle.partitions**: 셔플 출력 파티션 수 (기본 200). **AQE(기본 ON)** 는 실행 중 작은 셔플 파티션을 합치므로(`AdaptiveSparkPlan`, `CoalesceShufflePartitions`) 결과 파티션이 설정값보다 작을 수 있다. AQE 를 끄면 정확히 설정값.
- **설정 변경 시점**: DataFrame 은 처음 계획을 만들 때(`.rdd`, action, `explain`) `QueryExecution` 을 고정한다. 그 뒤 `shuffle.partitions` 를 바꿔도 **같은 DataFrame 객체** 에는 반영되지 않고, 새로 만든 DataFrame 부터 반영된다.
- **repartition(n)**: RoundRobin 셔플로 n 개로 **늘리거나 줄인다** (균등). `repartition(n, "k")` 는 해시 파티셔닝이라 같은 키가 같은 파티션에 모이지만 해시 충돌로 두 키가 한 파티션에 갈 수 있고 키가 편중되면 파티션도 편중된다. `repartitionByRange(n, "id")` 는 정렬 범위로 나눠 파티션끼리 범위가 겹치지 않는다.
- **coalesce(n)**: 셔플 없이 이웃 파티션을 합친다. **늘리지 못한다** (요청보다 많으면 조용히 무시). 그리고 **앞 stage 까지 task 수를 끌어내린다**: `withColumn(...).coalesce(1)` 은 변환까지 task 1개로 돈다. 병렬 처리 후 파일만 합치고 싶으면 `repartition(1)` (셔플 한 번, 앞 stage 는 4 task).
- **출력 파일 수** = 쓰는 시점의 파티션 수. 작은 파일 폭발/거대 파일 하나 모두 여기서 결정된다.

## 헷갈렸던 점 / 함정
- `groupBy(expr.alias("k"))` 의 Exchange 는 `hashpartitioning(_groupingexpression#…)` 로 찍힌다. 계획 문자열을 `k` 로 찾으면 못 찾는다.
- "AQE 를 켜면 shuffle.partitions 는 상한일 뿐" 이다. 결과 파티션 수가 설정과 다르다고 당황하지 말 것. 반대로 큰 셔플에서는 200 이 너무 작아 파티션 하나가 수 GB 가 되기도 한다.
- `coalesce(1)` 로 파일 하나를 만들면 그 앞 변환까지 단일 스레드가 된다. 큰 데이터는 `repartition(1)` 혹은 쓰고 나서 합친다.
- 설정 바꾼 뒤 "안 먹는다" 의 또 다른 원인: 이미 계획이 굳은 DataFrame 재사용 (01장의 `spark.master` 와 다른 종류의 함정).

## 오해 → 실제 (테스트로 확인)
- **오해**: `spark.conf.set("spark.sql.shuffle.partitions", 7)` 은 이후 실행되는 모든 DataFrame 에 적용된다.
  **실제**: 이미 `.rdd` 로 계획이 만들어진 `wide` 는 4 그대로, 같은 식으로 새로 만든 `fresh` 는 7. (`test_wide_transformation_adds_exchange_and_shuffle_partitions`)
- **오해**: 물리 계획의 Exchange 는 사용자가 붙인 alias 이름으로 표시된다.
  **실제**: 표현식 키는 `_groupingexpression#N` 임시 컬럼으로 바뀐다. (같은 테스트)
- (테스트 설계 실수) AQE off fixture 를 module 스코프로 두면 AQE 테스트까지 꺼진 채로 돈다. 설정을 바꾸는 fixture 는 function 스코프.
- 예측이 맞은 것 중 확신이 낮았던 것: `coalesce(10)` 은 4 그대로(무시), `coalesce(1)` 은 앞 stage task 도 1개, AQE 가 4 → 1 로 합침.

## 스스로 답해볼 질문
1. 파일 소스에서 파티션 수를 정하는 설정(`spark.sql.files.maxPartitionBytes`, `openCostInBytes`)과 작은 파일 수백 개가 만나면 어떻게 되나?
2. `repartition("date")` 뒤 `partitionBy("date")` 로 쓰면 왜 파일 수가 줄어드나? 그 대가는?
3. 셔플 데이터는 어디에 쓰이나(`spark.local.dir`)? 디스크가 느리면 무엇이 병목이 되나?

## 대응 테스트
- [tests/test_06_partition_shuffle.py](../tests/test_06_partition_shuffle.py)

## 참고
- RDD Programming Guide — Shuffle operations: https://spark.apache.org/docs/latest/rdd-programming-guide.html#shuffle-operations
- Performance tuning — AQE (coalescing partitions): https://spark.apache.org/docs/latest/sql-performance-tuning.html#coalescing-post-shuffle-partitions
- `repartition` / `coalesce` / `repartitionByRange`: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.repartition.html
- `spark_partition_id`: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.spark_partition_id.html
- StatusTracker (job/stage 정보): https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.StatusTracker.html
- Configuration — `spark.sql.shuffle.partitions`, `spark.sql.files.maxPartitionBytes`: https://spark.apache.org/docs/latest/sql-performance-tuning.html#other-configuration-options
