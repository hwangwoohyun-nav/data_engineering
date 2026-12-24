"""11장 예제: 테스트하기 좋은 Spark 잡의 모양.
I/O 는 가장자리(main)에, 변환은 DataFrame → DataFrame 순수 함수로."""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

INPUT_SCHEMA = StructType([
    StructField("order_id", IntegerType(), False),
    StructField("user", StringType(), True),
    StructField("amount", IntegerType(), True),
    StructField("updated_at", TimestampType(), True),
])


def latest_per_order(df: DataFrame) -> DataFrame:
    """같은 order_id 가 여러 번 오면 updated_at 이 가장 늦은 행만 남긴다 (결정적)."""
    w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc(), F.col("amount").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def user_totals(df: DataFrame) -> DataFrame:
    """사용자별 합계. user 가 null 이면 'unknown' 으로 묶는다."""
    return (df.withColumn("user", F.coalesce("user", F.lit("unknown")))
            .groupBy("user").agg(F.sum("amount").alias("total"), F.count("*").alias("n_orders")))


def add_amount_band(df: DataFrame) -> DataFrame:
    """셔플이 없어야 하는 변환: 행 단위 분류."""
    return df.withColumn("band", F.when(F.col("amount") >= 100, "large").when(F.col("amount") >= 10, "medium").otherwise("small"))


def main(spark: SparkSession, src: str, dst: str) -> None:
    df = spark.read.schema(INPUT_SCHEMA).json(src)
    user_totals(latest_per_order(df)).write.mode("overwrite").parquet(dst)
