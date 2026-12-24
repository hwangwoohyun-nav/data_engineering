"""notes/02-dataframe.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import pytest
from pyspark.errors import AnalysisException, ArithmeticException, NumberFormatException
from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType


@pytest.fixture(scope="module")
def people(spark):
    return spark.createDataFrame(
        [("kim", 34, "seoul"), ("lee", None, "busan"), ("park", 27, None), ("choi", 45, "seoul")],
        "name STRING, age INT, city STRING",
    )


def test_schema_from_python_values_vs_ddl_string(spark):
    inferred = spark.createDataFrame([(1, 1.5, "a", None), (2, 2.5, "b", "x")], ["i", "f", "s", "n"])
    assert inferred.schema["i"].dataType == LongType()          # Python int → Long (Int 가 아니다)
    assert inferred.schema["f"].dataType == DoubleType()
    assert inferred.schema["n"].dataType == StringType()        # 첫 행이 None 이어도 뒤 행까지 보고 추론
    assert all(f.nullable for f in inferred.schema)

    explicit = spark.createDataFrame([(1, "a")], "i INT, s STRING")
    assert explicit.schema["i"].dataType == IntegerType()
    assert explicit.schema == StructType([StructField("i", IntegerType()), StructField("s", StringType())])

    with pytest.raises(Exception):                              # 값과 선언 타입이 다르면 만들 때 실패한다
        spark.createDataFrame([("not-int", "a")], "i INT, s STRING").collect()


def test_select_filter_withcolumn_are_pure(people):
    adults = people.filter(F.col("age") >= 30).select("name", (F.col("age") + 1).alias("next_age"))
    assert adults.columns == ["name", "next_age"]
    assert people.columns == ["name", "age", "city"]            # 원본 불변
    assert {r.name for r in adults.collect()} == {"kim", "choi"}

    assert people.filter("age >= 30").count() == people.where(F.col("age") >= 30).count() == 2   # 셋 다 같다
    renamed = people.withColumnRenamed("city", "town").withColumn("age", F.col("age") * 10)       # 같은 이름이면 교체
    assert renamed.columns == ["name", "age", "town"]
    assert renamed.filter("name = 'kim'").first().age == 340
    assert people.drop("city", "no_such_column").columns == ["name", "age"]                       # 없는 컬럼 drop 은 무시


def test_null_semantics_three_valued_logic(people):
    # null 과의 비교는 null 이고, filter 는 null 을 false 처럼 버린다
    assert people.filter(F.col("age") > 30).count() == 2
    assert people.filter(~(F.col("age") > 30)).count() == 1     # NOT(null) 도 null → lee 는 양쪽 어디에도 없다
    assert people.filter(F.col("age") == None).count() == 0     # == None 은 isNull 이 아니다 (항상 null)
    assert people.filter(F.col("age").isNull()).count() == 1
    assert people.filter(F.col("age").eqNullSafe(None)).count() == 1   # <=> 는 null 끼리 true

    assert people.na.drop().count() == 2                        # 어느 컬럼이든 null 이면 제거
    assert people.na.drop(subset=["age"]).count() == 3
    filled = people.na.fill({"age": -1, "city": "unknown"})
    assert filled.filter("name = 'lee'").first().age == -1
    assert people.select(F.coalesce("city", F.lit("?")).alias("c")).filter("c = '?'").count() == 1

    # 집계는 null 을 건너뛴다: avg 는 3명의 평균, count(col) 은 null 제외, count(*) 는 포함
    agg = people.agg(F.avg("age").alias("avg"), F.count("age").alias("n_age"), F.count("*").alias("n")).first()
    assert agg.avg == (34 + 27 + 45) / 3 and agg.n_age == 3 and agg.n == 4


def test_ansi_mode_is_on_by_default_in_spark4(spark):
    assert spark.conf.get("spark.sql.ansi.enabled") == "true"
    one = spark.range(1)
    with pytest.raises(ArithmeticException, match="DIVIDE_BY_ZERO"):
        one.select(F.lit(1) / F.lit(0)).collect()
    assert one.select(F.try_divide(F.lit(1), F.lit(0)).alias("v")).first().v is None
    with pytest.raises(NumberFormatException, match="CAST_INVALID_INPUT"):
        one.select(F.lit("abc").cast("int")).collect()
    assert one.select(F.lit("abc").try_cast("int").alias("v")).first().v is None
    with pytest.raises(ArithmeticException, match="ARITHMETIC_OVERFLOW"):
        one.select((F.lit(2147483647).cast("int") + F.lit(1).cast("int"))).collect()

    spark.conf.set("spark.sql.ansi.enabled", "false")                   # 3.x 처럼 조용히 null
    try:
        assert one.select((F.lit(1) / F.lit(0)).alias("v")).first().v is None
        assert one.select(F.lit("abc").cast("int").alias("v")).first().v is None
    finally:
        spark.conf.set("spark.sql.ansi.enabled", "true")


def test_column_expressions_when_otherwise_cast_expr(people):
    df = people.select(
        "name",
        F.when(F.col("age") >= 40, "senior").when(F.col("age") >= 30, "adult").otherwise("young").alias("band"),
        F.when(F.col("age") >= 30, "y").alias("no_otherwise"),           # otherwise 없으면 null
        F.col("age").cast("string").alias("age_s"),
        F.expr("upper(name) || '-' || coalesce(city, 'na')").alias("tag"),
        F.lit(1).alias("one"),
    )
    rows = {r.name: r for r in df.collect()}
    assert rows["kim"].band == "adult" and rows["choi"].band == "senior" and rows["park"].band == "young"
    assert rows["lee"].band == "young"                                # null age 는 모든 when 이 null → otherwise
    assert rows["lee"].no_otherwise is None
    assert rows["kim"].age_s == "34" and df.schema["age_s"].dataType == StringType()
    assert rows["park"].tag == "PARK-na"
    assert rows["kim"].one == 1


def test_sort_distinct_and_dotted_column_names(spark, people):
    ages = [r.age for r in people.orderBy("age").collect()]
    assert ages == [None, 27, 34, 45]                                   # 오름차순은 null 이 먼저
    assert [r.age for r in people.orderBy(F.col("age").desc()).collect()] == [45, 34, 27, None]
    assert [r.age for r in people.orderBy(F.col("age").asc_nulls_last()).collect()] == [27, 34, 45, None]

    dup = spark.createDataFrame([Row(k=1, v="a"), Row(k=1, v="b"), Row(k=1, v="a")])
    assert dup.distinct().count() == 2
    assert dup.dropDuplicates(["k"]).count() == 1                       # k 기준 임의의 한 행이 남는다

    dotted = spark.createDataFrame([(1,)], ["a.b"])
    with pytest.raises(AnalysisException):
        dotted.select("a.b").collect()                                  # a 구조체의 b 필드로 해석된다
    with pytest.raises(AnalysisException):
        dotted.select(dotted["a.b"]).collect()                          # df["..."] 도 똑같이 점을 해석한다
    assert dotted.select("`a.b`").first()[0] == 1                       # 백틱만이 답
    assert dotted.select(F.col("`a.b`")).first()[0] == 1
