"""notes/09-optimizer.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import pytest
from pyspark.sql import functions as F


def optimized_plan(df):
    return df._jdf.queryExecution().optimizedPlan().toString()


def physical_plan(df):
    return df._jdf.queryExecution().executedPlan().toString()


@pytest.fixture(scope="module")
def tables(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("opt")
    big = spark.range(0, 200_000).withColumn("k", F.col("id") % 100).withColumn("payload", F.col("id").cast("string"))
    small = spark.createDataFrame([(i, f"name{i}") for i in range(100)], "k BIGINT, name STRING")
    big.write.parquet(str(base / "big"))
    small.write.parquet(str(base / "small"))
    return spark.read.parquet(str(base / "big")), spark.read.parquet(str(base / "small"))


def test_explain_modes_show_four_plans(spark, capsys):
    df = spark.range(10).select((F.col("id") + 1).alias("x")).filter("x > 3")
    df.explain(mode="extended")
    out = capsys.readouterr().out
    for section in ("== Parsed Logical Plan ==", "== Analyzed Logical Plan ==", "== Optimized Logical Plan ==", "== Physical Plan =="):
        assert section in out
    assert "'Filter ('x > 3)" in out                                 # Parsed: 문자열 조건은 아직 해석 안 됨 (' 표시)
    assert "Project [(id#" in out                                     # Column API 로 만든 Project 는 이미 해석돼 있다
    df.explain(mode="formatted")
    assert "(1) Range" in capsys.readouterr().out                     # formatted: 노드 번호 + 상세 정보


def test_catalyst_rewrites_constant_folding_and_filter_pushdown(spark, tables):
    big, small = tables
    df = big.select("id", (F.lit(1) + F.lit(1)).alias("two"))
    assert "(1 + 1)" not in optimized_plan(df) and "2 AS two" in optimized_plan(df)        # 상수 접기

    spark.conf.set("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.ConstantFolding")
    try:
        assert "(1 + 1)" in optimized_plan(big.select((F.lit(1) + F.lit(1)).alias("two")))   # 규칙을 빼면 남는다
    finally:
        spark.conf.unset("spark.sql.optimizer.excludedRules")

    joined = big.join(small, "k").select("id", "name").filter("name = 'name7'").filter("id < 1000")
    plan = optimized_plan(joined)
    assert plan.index("Join") < plan.index("isnotnull(name") or "Filter" in plan.split("Join")[1]   # 필터가 조인 아래로 내려간다
    physical = physical_plan(joined)
    assert "PushedFilters: [IsNotNull(name), EqualTo(name,name7), IsNotNull(k)]" in physical   # 파일 스캔까지. 조인 키의 IsNotNull 은 옵티마이저가 덧붙인 것
    assert "PushedFilters: [IsNotNull(id), LessThan(id,1000), IsNotNull(k)]" in physical
    assert "ReadSchema: struct<id:bigint,k:bigint>" in physical                              # payload 는 안 읽는다 (컬럼 프루닝)


def test_join_strategy_broadcast_vs_sort_merge(spark, tables):
    big, small = tables
    assert spark.conf.get("spark.sql.autoBroadcastJoinThreshold") == "10485760b"            # 단위가 붙은 문자열
    auto = big.join(small, "k")
    assert "BroadcastHashJoin" in physical_plan(auto)                 # 작은 parquet 은 통계로 자동 브로드캐스트

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    try:
        assert "SortMergeJoin" in physical_plan(big.join(small, "k"))  # 끄면 양쪽 셔플 + 정렬
        hinted = big.join(F.broadcast(small), "k")
        assert "BroadcastHashJoin" in physical_plan(hinted)           # 힌트는 임계값을 무시한다
        assert "BroadcastHashJoin" in physical_plan(big.join(small.hint("broadcast"), "k"))
        assert "ShuffledHashJoin" in physical_plan(big.join(small.hint("shuffle_hash"), "k"))
    finally:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))

    non_equi = big.join(small, big.k > small.k + 98)
    assert "BroadcastNestedLoopJoin" in physical_plan(non_equi)       # 등호 조인이 아니면 해시를 못 쓴다
    assert non_equi.count() == 2000                                   # big.k=99 인 2000행 × small.k=0 한 행


def test_aqe_changes_join_strategy_at_runtime(spark, tables):
    big, _ = tables
    small_unknown = spark.createDataFrame([(i, f"n{i}") for i in range(100)], "k BIGINT, name STRING")   # 통계 없음
    df = big.groupBy("k").count().join(small_unknown.groupBy("k").agg(F.first("name")), "k")
    before = physical_plan(df)
    assert "AdaptiveSparkPlan isFinalPlan=false" in before
    assert "BroadcastHashJoin" in before and "BuildLeft" in before    # 계획 시점: 정적 추정으로 왼쪽(big 집계)을 브로드캐스트하기로
    df.collect()
    after = physical_plan(df)
    assert "isFinalPlan=true" in after and "== Final Plan ==" in after and "== Initial Plan ==" in after
    final = after.split("== Initial Plan ==")[0]
    assert "BuildRight" in final and "BuildLeft" not in final         # 실행 중 실제 셔플 크기를 보고 build side 를 바꿨다
    assert "AQEShuffleRead coalesced" in final                        # 셔플 파티션 합치기도 여기서 일어난다


def test_reused_exchange_and_analyze_table_statistics(spark, tables, capsys):
    big, _ = tables
    agg = big.groupBy("k").agg(F.sum("id").alias("s"))
    self_joined = agg.alias("a").join(agg.alias("b"), F.col("a.k") == F.col("b.k") + 1)
    assert "ReusedExchange" not in physical_plan(self_joined)         # AQE 에서는 실행 전 계획에 안 보이고
    self_joined.collect()
    assert "ReusedExchange" in physical_plan(self_joined)             # 실행 후 최종 계획에서 같은 셔플을 재사용했음이 드러난다
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    try:
        assert "ReusedExchange" in physical_plan(agg.alias("a").join(agg.alias("b"), F.col("a.k") == F.col("b.k") + 1))   # AQE 없이는 계획 단계부터
    finally:
        spark.conf.set("spark.sql.adaptive.enabled", "true")

    big.write.mode("overwrite").saveAsTable("big_t")
    big_t = spark.table("big_t")
    big_t.explain(mode="cost")
    assert "rowCount=" not in capsys.readouterr().out                  # 통계 전: 크기만 추정
    spark.sql("ANALYZE TABLE big_t COMPUTE STATISTICS")
    stats = spark.sql("DESCRIBE EXTENDED big_t").filter("col_name = 'Statistics'").first().data_type
    assert "200000 rows" in stats                                      # 카탈로그에는 행 수가 저장됐지만
    spark.table("big_t").explain(mode="cost")
    assert "rowCount=" not in capsys.readouterr().out                  # CBO 가 꺼져 있으면(기본) 계획은 여전히 크기만 쓴다
    spark.conf.set("spark.sql.cbo.enabled", "true")
    try:
        spark.table("big_t").explain(mode="cost")
        assert "rowCount=2.00E+5" in capsys.readouterr().out           # CBO 를 켜야 행 수가 계획에 들어간다
    finally:
        spark.conf.set("spark.sql.cbo.enabled", "false")
    spark.sql("DROP TABLE big_t")
