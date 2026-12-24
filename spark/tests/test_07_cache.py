"""notes/07-cache.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import shutil

import pytest
from pyspark import StorageLevel
from pyspark.sql import functions as F


def physical_plan(df):
    return df._jdf.queryExecution().executedPlan().toString()


def new_jobs(spark, action):
    tracker = spark.sparkContext.statusTracker()
    before = len(tracker.getJobIdsForGroup())
    action()
    return len(tracker.getJobIdsForGroup()) - before


@pytest.fixture(autouse=True)
def clean_cache(spark):
    yield
    spark.catalog.clearCache()


def test_cache_is_lazy_and_stops_recomputation(spark):
    calls = spark.sparkContext.accumulator(0)

    def touch(x):
        calls.add(1)
        return x

    rdd = spark.sparkContext.parallelize(range(10), 2).map(touch)
    rdd.cache()
    assert calls.value == 0 and rdd.is_cached                         # cache() 는 표시만 한다
    assert rdd.count() == 10 and calls.value == 10                   # 첫 action 이 계산하면서 채운다
    assert rdd.count() == 10 and calls.value == 10                   # 두 번째는 재계산 없음
    rdd.unpersist()
    assert rdd.count() == 10 and calls.value == 20                   # 풀면 다시 계산


def test_dataframe_cache_shows_in_plan_and_default_storage_level(spark):
    df = spark.range(100).withColumn("x", F.col("id") * 2)
    assert not df.is_cached and df.storageLevel == StorageLevel.NONE
    df.cache()
    assert df.is_cached and "InMemoryTableScan" in physical_plan(df)
    assert df.storageLevel == StorageLevel.MEMORY_AND_DISK_DESER     # DataFrame 기본은 MEMORY_AND_DISK (역직렬화)
    assert new_jobs(spark, df.count) >= 1                            # 아직 안 채워졌으니 job 이 돈다
    assert spark.sparkContext._jsc.sc().getRDDStorageInfo()          # 저장된 RDD 가 생겼다

    filtered = df.filter("x > 100").select("id")
    plan = physical_plan(filtered)
    assert plan.index("InMemoryTableScan") < plan.index("InMemoryRelation") < plan.index("Range")
    # 파생 쿼리는 InMemoryTableScan 에서 읽는다. 그 아래 Range 는 "캐시가 어떻게 만들어졌나" 의 설명이지 다시 실행되는 게 아니다
    assert new_jobs(spark, filtered.count) >= 1                      # 캐시에서 읽어도 job 은 돈다 (계산이 없을 뿐)


def test_cache_matches_by_logical_plan_not_by_object(spark, tmp_path):
    path = str(tmp_path / "p")
    spark.range(10).write.parquet(path)
    a = spark.read.parquet(path).filter("id > 3")
    a.cache().count()
    b = spark.read.parquet(path).filter("id > 3")                     # 같은 계획, 다른 객체
    assert not b.is_cached                                           # 플래그는 객체 기준이지만
    assert "InMemoryTableScan" in physical_plan(b)                    # 실행은 캐시를 쓴다 (계획 매칭)
    c = spark.read.parquet(path).filter("id > 4")
    assert "InMemoryTableScan" not in physical_plan(c)                # 다른 계획은 못 쓴다


def test_persist_levels_and_unpersist(spark):
    df = spark.range(10)
    df.persist(StorageLevel.DISK_ONLY)
    assert df.storageLevel == StorageLevel.DISK_ONLY
    df.count()
    df.persist(StorageLevel.MEMORY_ONLY)                             # 에러 없이 경고만 찍고…
    assert df.storageLevel == StorageLevel.DISK_ONLY                 # 레벨은 그대로. 바꾸려면 unpersist 먼저
    df.unpersist(blocking=True)
    assert df.storageLevel == StorageLevel.NONE
    df.persist(StorageLevel.MEMORY_ONLY)
    assert df.storageLevel == StorageLevel.MEMORY_ONLY


def test_sql_cache_table_is_eager_but_catalog_cachetable_is_lazy(spark):
    spark.range(10).createOrReplaceTempView("ten")
    assert new_jobs(spark, lambda: spark.sql("CACHE TABLE ten")) >= 1          # SQL CACHE TABLE 은 즉시 채운다
    assert spark.catalog.isCached("ten")
    spark.sql("UNCACHE TABLE ten")
    assert new_jobs(spark, lambda: spark.sql("CACHE LAZY TABLE ten")) == 0     # LAZY 를 붙이면 미룬다
    spark.sql("UNCACHE TABLE ten")
    assert new_jobs(spark, lambda: spark.catalog.cacheTable("ten")) == 0       # Python API 는 lazy
    assert spark.catalog.isCached("ten")
    spark.catalog.dropTempView("ten")


def test_cached_dataframe_serves_stale_data_until_refreshed(spark, tmp_path):
    src, other = tmp_path / "src", tmp_path / "other"
    spark.range(3).write.parquet(str(src))
    spark.range(5).write.parquet(str(other))
    df = spark.read.parquet(str(src))
    df.cache().count()

    shutil.rmtree(src)
    shutil.copytree(other, src)                                      # Spark 밖에서 교체 (다른 프로세스가 썼다고 치자)
    assert df.count() == 3                                           # 캐시가 옛 데이터를 돌려준다 (에러도 없다)
    spark.catalog.refreshByPath(str(src))                            # 05장과 달리 "캐시된" 경로에는 효과가 있다
    assert df.count() == 5

    spark.range(7).write.mode("overwrite").parquet(str(src))         # Spark 자신이 쓰면 캐시를 알아서 갱신한다
    assert df.count() == 7


def test_checkpoint_truncates_lineage(spark, tmp_path):
    spark.sparkContext.setCheckpointDir(str(tmp_path / "ckpt"))
    df = spark.range(20).withColumn("x", F.col("id") * 2).filter("x > 10")
    assert "Range" in physical_plan(df)
    assert new_jobs(spark, lambda: df.checkpoint()) >= 1             # 기본 eager: 바로 실행해서 저장
    cp = df.checkpoint()
    assert "Range" not in physical_plan(cp) and "Scan ExistingRDD" in physical_plan(cp)   # 계보가 끊긴다
    assert cp.count() == 14
    lazy = df.localCheckpoint(eager=False)
    assert "Scan ExistingRDD" in physical_plan(lazy)
