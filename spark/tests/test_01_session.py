"""notes/01-session.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import pyspark
import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


def test_pyspark_version_is_pinned():
    assert pyspark.__version__ == "4.3.0"


def test_session_is_local_and_singleton(spark):
    assert spark.sparkContext.master == "local[2]"
    assert spark.sparkContext.defaultParallelism == 2
    assert SparkSession.getActiveSession() is spark
    assert SparkSession.builder.getOrCreate() is spark   # 같은 JVM 안에서는 새로 만들지 않는다


def test_transformation_is_lazy_and_action_runs(spark):
    calls = spark.sparkContext.accumulator(0)

    def touch(x):
        calls.add(1)
        return x

    lazy = spark.sparkContext.parallelize(range(5)).map(touch)
    assert calls.value == 0            # map 만으로는 아무것도 실행되지 않는다
    assert lazy.count() == 5
    assert calls.value == 5            # action 이 호출돼야 실행된다
    lazy.count()
    assert calls.value == 10           # action 마다 처음부터 다시 계산한다 (캐시 없음, 07장)


def test_dataframe_is_immutable_and_each_action_is_a_job(spark):
    df = spark.range(10)
    doubled = df.select((col("id") * 2).alias("v"))
    assert df.columns == ["id"] and doubled.columns == ["v"]     # 원본은 바뀌지 않는다

    tracker = spark.sparkContext.statusTracker()
    before = len(tracker.getJobIdsForGroup())
    assert doubled.schema is not None                            # 스키마 조회는 job 을 만들지 않는다
    spark.createDataFrame([(1, "a")], "id INT, s STRING").columns
    assert len(tracker.getJobIdsForGroup()) == before
    assert doubled.collect()                                      # 셔플 없는 action: job 하나
    assert len(tracker.getJobIdsForGroup()) == before + 1
    before = len(tracker.getJobIdsForGroup())
    assert doubled.count() == 10                                  # count 는 부분집계→셔플→최종집계
    assert len(tracker.getJobIdsForGroup()) == before + 2         # AQE 가 셔플 스테이지마다 job 을 쪼갠다
    with_aqe_off = spark.conf.get("spark.sql.adaptive.enabled")
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    try:
        before = len(tracker.getJobIdsForGroup())
        doubled.count()
        assert len(tracker.getJobIdsForGroup()) == before + 1     # AQE 를 끄면 action 하나 = job 하나
    finally:
        spark.conf.set("spark.sql.adaptive.enabled", with_aqe_off)


def test_explain_prints_plan_and_returns_none(spark, capsys):
    df = spark.range(10).filter(col("id") > 5).select((col("id") * 2).alias("v"))
    assert df.explain() is None                                   # 반환값이 아니라 stdout 에 찍는다
    out = capsys.readouterr().out
    assert "== Physical Plan ==" in out
    assert "Range" in out and "Filter" in out and "Project" in out
    df.explain(mode="extended")
    out = capsys.readouterr().out
    assert "== Parsed Logical Plan ==" in out and "== Optimized Logical Plan ==" in out


def test_runtime_conf_can_change_but_static_conf_cannot(spark):
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    assert spark.conf.get("spark.sql.shuffle.partitions") == "8"
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    with pytest.raises(AnalysisException, match="CANNOT_MODIFY_STATIC_CONFIG"):
        spark.conf.set("spark.sql.warehouse.dir", "/tmp/x")       # static SQL config: 세션이 뜬 뒤 변경 불가
    with pytest.raises(AnalysisException, match="CANNOT_MODIFY_CONFIG"):
        spark.conf.set("spark.driver.memory", "2g")               # core config 도 마찬가지
    spark.conf.set("spark.master", "local[4]")                    # 에러가 없다! 그러나…
    assert spark.conf.get("spark.master") == "local[4]"
    assert spark.sparkContext.master == "local[2]"                # 실제 컨텍스트는 그대로. 조용히 무시된다


def test_collect_brings_rows_to_driver_as_python_objects(spark):
    rows = spark.range(3).select((col("id") + 1).alias("n")).collect()
    assert [r.n for r in rows] == [1, 2, 3]
    assert rows[0].asDict() == {"n": 1}
    assert type(rows[0].n) is int                                 # JVM Long → Python int
    assert spark.range(3).rdd.getNumPartitions() == 2             # local[2] 라 기본 2개 파티션
