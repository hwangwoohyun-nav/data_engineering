"""notes/08-udf.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import time

import pandas as pd
import pytest
from pyspark.errors import PythonException
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf, udf
from pyspark.sql.types import IntegerType, LongType, StringType

ARROW_UDF = "spark.sql.execution.pythonUDF.arrow.enabled"


def physical_plan(df):
    return df._jdf.queryExecution().executedPlan().toString()


@pytest.fixture(scope="module")
def words(spark):
    return spark.createDataFrame([("spark", 1), ("pandas", 2), (None, 3), ("arrow", None)], "w STRING, n INT")


@pytest.fixture
def legacy_udf(spark):
    """Spark 4 기본은 Arrow UDF. 3.x 식 pickle 행 단위 UDF 로 돌려 비교한다."""
    spark.conf.set(ARROW_UDF, "false")
    yield
    spark.conf.set(ARROW_UDF, "true")


def test_python_udf_basics_and_null_handling(spark, words):
    assert spark.conf.get(ARROW_UDF) == "true"                        # Spark 4: 일반 udf 도 Arrow 로 실행

    @udf(returnType=StringType())
    def shout(s):
        return s.upper() + "!"

    with pytest.raises(PythonException, match="AttributeError"):
        words.select(shout("w")).collect()                           # None 이 그대로 들어온다. 직접 막아야 한다

    @udf(returnType=StringType())
    def shout_safe(s):
        return None if s is None else s.upper() + "!"

    rows = words.select("w", shout_safe("w").alias("s")).collect()
    assert {r.w: r.s for r in rows} == {"spark": "SPARK!", "pandas": "PANDAS!", None: None, "arrow": "ARROW!"}

    as_is = words.select("n", udf(lambda n: n)("n").alias("x"))
    assert as_is.schema["x"].dataType == StringType()                 # returnType 기본은 StringType
    assert {r.n: r.x for r in as_is.collect()} == {1: "1", 2: "2", 3: "3", None: None}


def test_return_type_mismatch_arrow_raises_but_legacy_returns_null(spark, words):
    as_int = udf(lambda s: s, IntegerType())                         # 문자열을 돌려주면서 int 라고 선언
    with pytest.raises(PythonException, match="ArrowInvalid"):
        words.select(as_int("w")).collect()                          # Arrow: 캐스트 실패가 예외로 드러난다
    too_big = udf(lambda n: 2**40, IntegerType())
    with pytest.raises(PythonException):
        words.select(too_big("n")).collect()
    assert words.select(udf(lambda n: 2**40, LongType())("n").alias("v")).first().v == 2**40

    spark.conf.set(ARROW_UDF, "false")
    try:
        with pytest.raises(PythonException, match="ArrowInvalid"):
            words.select(as_int("w")).collect()                      # 이미 만든 udf 객체는 생성 시점 설정(Arrow)을 유지한다
        legacy_as_int = udf(lambda s: s, IntegerType())              # 설정을 바꾼 뒤 다시 만들어야 legacy
        assert [r.v for r in words.select(legacy_as_int("w").alias("v")).collect()] == [None] * 4   # legacy: 조용히 null
        assert words.select(udf(lambda n: 2**40, IntegerType())("n").alias("v")).first().v == 0   # legacy: 오버플로는 0 으로 잘린다 (null 도 아니다)
    finally:
        spark.conf.set(ARROW_UDF, "true")


def test_udf_is_a_black_box_to_the_optimizer(spark, tmp_path, legacy_udf):
    path = str(tmp_path / "p")
    spark.range(100).withColumn("s", F.col("id").cast("string")).write.parquet(path)
    df = spark.read.parquet(path)

    native = df.filter(F.length("s") > 1)
    assert "PushedFilters: []" not in physical_plan(native) or "DataFilters: [(length(s" in physical_plan(native)
    is_long = udf(lambda s: len(s) > 1, "boolean")
    with_udf = df.filter(is_long("s"))
    plan = physical_plan(with_udf)
    assert "BatchEvalPython" in plan                                  # legacy: 행을 pickle 로 Python 워커에 보낸다
    assert "PushedFilters: []" in plan                                # 파일 스캔까지 못 내려간다
    assert with_udf.count() == native.count() == 90

    spark.conf.set(ARROW_UDF, "true")
    assert "BatchEvalPython" in physical_plan(df.filter(is_long("s")))   # 설정을 켜도 이 udf 객체는 legacy 그대로
    assert "ArrowEvalPython" in physical_plan(df.filter(udf(lambda s: len(s) > 1, "boolean")("s")))   # 새로 만들면 Arrow


def test_pandas_udf_is_vectorized_and_uses_arrow(words):
    @pandas_udf("string")
    def shout(s: pd.Series) -> pd.Series:
        return s.str.upper() + "!"                                    # 배치 단위 Series 연산, null 은 pandas 가 전파

    rows = words.select("w", shout("w").alias("s")).collect()
    assert {r.w: r.s for r in rows} == {"spark": "SPARK!", "pandas": "PANDAS!", None: None, "arrow": "ARROW!"}
    assert "ArrowEvalPython" in physical_plan(words.select(shout("w")))

    @pandas_udf("double")
    def mean_n(n: pd.Series) -> float:                                # Series → 스칼라: 집계 UDF
        return float(n.mean())

    assert words.agg(mean_n("n")).first()[0] == 2.0                  # null 은 pandas mean 이 건너뛴다


def test_grouped_map_and_map_in_pandas(spark):
    df = spark.createDataFrame([("a", 1), ("a", 3), ("b", 10)], "k STRING, v INT")

    def demean(pdf: pd.DataFrame) -> pd.DataFrame:
        return pdf.assign(v=pdf.v - pdf.v.mean())

    out = df.groupBy("k").applyInPandas(demean, schema="k STRING, v DOUBLE").orderBy("k", "v").collect()
    assert [(r.k, r.v) for r in out] == [("a", -1.0), ("a", 1.0), ("b", 0.0)]

    def add_len(batches):
        for pdf in batches:                                           # 파티션을 Arrow 배치 단위로 받는다
            yield pdf.assign(n=pdf.k.str.len())

    assert df.mapInPandas(add_len, schema="k STRING, v INT, n INT").filter("n = 1").count() == 3


def test_legacy_row_udf_is_slower_than_arrow_and_pandas(spark):
    n = 5_000_000
    df = spark.range(n).withColumn("x", F.col("id") * 1.5)

    @pandas_udf("double")
    def vec_udf(x: pd.Series) -> pd.Series:
        return x * 2 + 1

    def timed(expr):
        best = float("inf")
        for _ in range(2):                                            # 2회 중 최소값으로 흔들림을 줄인다
            t = time.perf_counter()
            df.select(expr.alias("y")).agg(F.sum("y")).collect()
            best = min(best, time.perf_counter() - t)
        return best

    timed(F.col("x") * 2 + 1)                                         # JVM 예열
    builtin, vec = timed(F.col("x") * 2 + 1), timed(vec_udf("x"))
    arrow_row = timed(udf(lambda x: x * 2 + 1, "double")("x"))
    spark.conf.set(ARROW_UDF, "false")
    try:
        legacy_row = timed(udf(lambda x: x * 2 + 1, "double")("x"))  # 설정을 끈 뒤 새로 만든 udf
    finally:
        spark.conf.set(ARROW_UDF, "true")
    print(f"n={n}: builtin={builtin:.2f}s pandas_udf={vec:.2f}s arrow_udf={arrow_row:.2f}s legacy_udf={legacy_row:.2f}s")
    assert builtin < vec < legacy_row and arrow_row < legacy_row      # 내장 < pandas_udf < legacy, Arrow udf < legacy
