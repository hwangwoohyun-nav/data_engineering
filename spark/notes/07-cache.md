# 07. 캐시와 persist: storage level, 계획 매칭, stale 캐시, checkpoint

**한 줄 요약**: `cache()/persist()` 는 "다음 action 때 결과를 저장해 두라" 는 표시이고(lazy), 그 뒤 **같은 논리 계획** 을 가진 모든 쿼리가 `InMemoryTableScan` 으로 읽는다. 캐시는 원본 변화를 모르므로(단, Spark 가 직접 쓴 경우는 갱신), 다 썼으면 `unpersist()` 한다.

## 핵심 개념
- **lazy**: `rdd.cache()`/`df.cache()` 는 플래그만 세운다. 첫 action 이 계산하며 채우고, 그 뒤 action 은 재계산하지 않는다(accumulator 로 확인). `unpersist()` 하면 다시 계산.
- **storage level**: DataFrame 기본 `cache()` = `MEMORY_AND_DISK_DESER`(메모리에 안 들어가면 디스크, 역직렬화 상태). `persist(StorageLevel.DISK_ONLY / MEMORY_ONLY / …)` 로 바꾼다. 이미 persist 된 DataFrame 에 다른 레벨로 `persist` 하면 **에러 없이 경고만 찍고 레벨은 그대로**. 바꾸려면 `unpersist()` 먼저.
- **계획 매칭**: CacheManager 는 **분석된 논리 계획** 으로 캐시를 찾는다. 같은 경로·같은 필터로 새로 만든 DataFrame(`b`)은 `is_cached=False` 지만 물리 계획은 `InMemoryTableScan`. 필터가 다르면(`id > 4`) 못 쓴다. 파생 쿼리(`df.filter().select()`)도 캐시에서 읽는다. 계획 문자열에 `InMemoryRelation` 아래 원천(`Range`, `FileScan`)이 보이는 것은 "어떻게 만들어졌나" 의 설명이지 재실행이 아니다.
- **캐시에서 읽어도 job 은 돈다**: 계산이 없을 뿐 task 는 실행된다.
- **SQL `CACHE TABLE t`** 는 **eager**(즉시 job). `CACHE LAZY TABLE t` 와 Python `spark.catalog.cacheTable("t")` 는 lazy. `UNCACHE TABLE`, `spark.catalog.clearCache()`.
- **stale 캐시**: 캐시된 DataFrame 의 원본 파일을 **Spark 밖에서** 바꾸면 에러 없이 옛 데이터를 돌려준다. `spark.catalog.refreshByPath(path)` 가 고친다 (05장에서 효과가 없던 이유: 그때는 캐시가 아니라 파일 목록 문제였다). Spark 가 **직접** `mode("overwrite")` 로 쓰면 쓰기 커맨드가 그 경로의 캐시를 알아서 무효화한다.
- **checkpoint**: `sc.setCheckpointDir()` 뒤 `df.checkpoint()` 는 **기본 eager** 로 실행해 디스크에 쓰고, 계획이 `Scan ExistingRDD` 로 바뀌어 **계보(lineage)가 끊긴다**. 긴 반복 계산(루프 안 join)에서 계획 폭발을 막는 용도. `localCheckpoint()` 는 executor 로컬 저장(빠르지만 executor 가 죽으면 복구 불가).

## 헷갈렸던 점 / 함정
- `is_cached` 는 **객체** 플래그라 캐시 사용 여부를 말해 주지 않는다. 실제로 쓰는지는 `explain()` 의 `InMemoryTableScan` 으로 본다.
- 캐시는 "빠르게" 가 아니라 "재계산 방지" 다. 한 번만 쓰는 DataFrame 을 캐시하면 저장 비용만 든다. 두 번 이상 action 하거나 분기(join 양쪽, 여러 출력)에 쓸 때만.
- 캐시된 데이터는 세션 메모리를 계속 차지한다. 배치 끝에 `unpersist()` 또는 `clearCache()`. 테스트에서는 autouse fixture 로 매번 비웠다.
- `CACHE TABLE` 이 eager 라서 "SQL 한 줄 실행했는데 왜 job 이 돌지" 가 생긴다.
- 외부 시스템(다른 잡, 수동 복사)이 파일을 바꾸면 캐시는 모른다. 장시간 세션(노트북, Thrift server)에서 특히.

## 오해 → 실제 (테스트로 확인)
- **오해**: 캐시된 DataFrame 의 파생 쿼리 계획에는 원천 스캔(`Range`)이 안 보인다.
  **실제**: `InMemoryTableScan → InMemoryRelation → Range` 순으로 보인다. 원천은 설명으로 남을 뿐이다. (`test_dataframe_cache_shows_in_plan_and_default_storage_level`)
- **오해**: 이미 persist 된 DataFrame 에 다른 레벨로 `persist` 하면 예외.
  **실제**: 경고만 찍고 레벨 유지(`DISK_ONLY`). (`test_persist_levels_and_unpersist`)
- **오해**: 캐시한 뒤 Spark 로 같은 경로를 `overwrite` 해도 캐시는 옛 데이터를 돌려준다.
  **실제**: Spark 의 쓰기 커맨드가 그 경로의 캐시를 무효화해 새 데이터(7건)가 나온다. 외부에서 파일을 교체했을 때만 stale(3건)이고 `refreshByPath` 로 고쳐진다. (`test_cached_dataframe_serves_stale_data_until_refreshed`)

## 스스로 답해볼 질문
1. `MEMORY_ONLY` 로 캐시했는데 메모리가 부족하면 어떤 일이 생기나? `MEMORY_AND_DISK` 와의 차이는 성능인가 안정성인가?
2. join 양쪽에 같은 DataFrame 을 쓰면 캐시 없이도 Spark 가 재사용하나? (`ReusedExchange`, 09장)
3. checkpoint 와 "중간 결과를 parquet 로 쓰고 다시 읽기" 의 차이는?

## 대응 테스트
- [tests/test_07_cache.py](../tests/test_07_cache.py)

## 참고
- RDD Persistence (storage levels, 어느 레벨을 고를지): https://spark.apache.org/docs/latest/rdd-programming-guide.html#rdd-persistence
- `DataFrame.cache` / `persist` / `unpersist`: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.persist.html
- StorageLevel: https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.StorageLevel.html
- CACHE TABLE (eager/LAZY): https://spark.apache.org/docs/latest/sql-ref-syntax-aux-cache-cache-table.html
- Catalog.refreshByPath / cacheTable / clearCache: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/catalog.html
- `DataFrame.checkpoint` / `localCheckpoint`: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.checkpoint.html
- Performance tuning — Caching Data In Memory: https://spark.apache.org/docs/latest/sql-performance-tuning.html#caching-data-in-memory
