"""notes/06-partition-shuffle.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import pytest
from pyspark.sql import functions as F


def physical_plan(df):
    return df._jdf.queryExecution().executedPlan().toString()


def run_and_get_stage_task_counts(spark, action):
    """action 을 실행하고 그 job 들의 stage 별 task 수를 돌려준다."""
    tracker = spark.sparkContext.statusTracker()
    before = set(tracker.getJobIdsForGroup())
    action()
    new_jobs = sorted(set(tracker.getJobIdsForGroup()) - before)
    stage_ids = [sid for j in new_jobs for sid in tracker.getJobInfo(j).stageIds]
    return [tracker.getStageInfo(s).numTasks for s in sorted(stage_ids)]


@pytest.fixture
def aqe_off(spark):
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    yield
    spark.conf.set("spark.sql.adaptive.enabled", "true")


def test_narrow_transformations_keep_partitions_and_run_in_one_stage(spark, aqe_off):
    df = spark.range(0, 100, 1, 4)
    assert df.rdd.getNumPartitions() == 4
    narrow = df.filter("id % 2 = 0").withColumn("x", F.col("id") * 2)
    assert narrow.rdd.getNumPartitions() == 4
    assert "Exchange" not in physical_plan(narrow)
    assert run_and_get_stage_task_counts(spark, narrow.collect) == [4]       # stage 1개, task 4개


def test_wide_transformation_adds_exchange_and_shuffle_partitions(spark, aqe_off):
    df = spark.range(0, 100, 1, 4)
    wide = df.groupBy((F.col("id") % 3).alias("k")).count()
    assert "Exchange hashpartitioning(_groupingexpression" in physical_plan(wide)   # 표현식 키는 임시 컬럼으로
    assert spark.conf.get("spark.sql.shuffle.partitions") == "4"
    assert wide.rdd.getNumPartitions() == 4                                   # 셔플 뒤 파티션 수 = shuffle.partitions
    assert run_and_get_stage_task_counts(spark, wide.collect) == [4, 4]       # stage 2개: map(4) → reduce(4)
    spark.conf.set("spark.sql.shuffle.partitions", "7")
    try:
        assert wide.rdd.getNumPartitions() == 4                               # 이미 계획이 만들어진 DataFrame 은 그대로
        fresh = df.groupBy((F.col("id") % 3).alias("k")).count()
        assert fresh.rdd.getNumPartitions() == 7                              # 새 DataFrame 은 바뀐 설정을 쓴다
    finally:
        spark.conf.set("spark.sql.shuffle.partitions", "4")


def test_aqe_coalesces_small_shuffle_partitions(spark):
    assert spark.conf.get("spark.sql.adaptive.enabled") == "true"
    wide = spark.range(0, 100, 1, 4).groupBy((F.col("id") % 3).alias("k")).count()
    assert wide.rdd.getNumPartitions() < 4                                    # 작은 셔플 출력은 AQE 가 합친다
    assert "AdaptiveSparkPlan" in physical_plan(wide)


def test_repartition_shuffles_but_coalesce_only_merges(spark, aqe_off):
    df = spark.range(0, 100, 1, 4)
    assert df.repartition(8).rdd.getNumPartitions() == 8
    assert "Exchange RoundRobinPartitioning(8)" in physical_plan(df.repartition(8))
    assert df.coalesce(2).rdd.getNumPartitions() == 2
    assert "Exchange" not in physical_plan(df.coalesce(2))                    # coalesce 는 셔플 없이 합친다
    assert df.coalesce(10).rdd.getNumPartitions() == 4                        # 늘리지는 못한다 (조용히 무시)
    assert run_and_get_stage_task_counts(spark, df.coalesce(1).collect) == [1]
    # coalesce(1) 은 앞 단계까지 task 1개로 끌어내린다: 병렬성이 사라진다
    assert run_and_get_stage_task_counts(spark, df.withColumn("y", F.col("id") + 1).coalesce(1).collect) == [1]
    assert run_and_get_stage_task_counts(spark, df.withColumn("y", F.col("id") + 1).repartition(1).collect) == [4, 1]


def test_repartition_by_column_colocates_keys(spark, aqe_off):
    df = spark.createDataFrame([(i, ["a", "b", "c"][i % 3]) for i in range(30)], "id INT, k STRING")
    by_key = df.repartition(3, "k").withColumn("pid", F.spark_partition_id())
    key_to_pids = {r.k: r.pids for r in by_key.groupBy("k").agg(F.collect_set("pid").alias("pids")).collect()}
    assert all(len(p) == 1 for p in key_to_pids.values())                     # 같은 키는 한 파티션에
    assert len({p[0] for p in key_to_pids.values()}) <= 3                     # 해시 충돌로 한 파티션에 두 키가 갈 수도 있다
    assert "Exchange hashpartitioning(k" in physical_plan(df.repartition(3, "k"))

    ranged = df.repartitionByRange(3, "id").withColumn("pid", F.spark_partition_id())
    per_pid = ranged.groupBy("pid").agg(F.min("id").alias("lo"), F.max("id").alias("hi")).orderBy("pid").collect()
    assert all(a.hi < b.lo for a, b in zip(per_pid, per_pid[1:]))             # 범위 파티션은 서로 겹치지 않는다

    skewed = spark.createDataFrame([(i, "hot" if i < 90 else "cold") for i in range(100)], "id INT, k STRING")
    sizes = skewed.repartition(4, "k").withColumn("pid", F.spark_partition_id()).groupBy("pid").count().collect()
    assert max(r["count"] for r in sizes) >= 90                               # 키 편중 = 파티션 편중


def test_partition_count_drives_output_files_and_mappartitions(spark, aqe_off, tmp_path):
    df = spark.range(0, 100, 1, 4)
    df.repartition(3).write.parquet(str(tmp_path / "three"))
    assert len(list((tmp_path / "three").glob("part-*.parquet"))) == 3

    sizes = df.rdd.mapPartitions(lambda it: [sum(1 for _ in it)]).collect()
    assert sizes == [25, 25, 25, 25]                                          # range 는 균등 분할
    assert df.rdd.glom().map(len).collect() == [25, 25, 25, 25]
