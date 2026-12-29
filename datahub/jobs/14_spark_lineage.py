"""DataHub Spark 리스너(acryl-spark-lineage) 를 단 로컬 Spark 잡. parquet 을 쓰고 → 읽어 필터해 → 다시 쓴다.
사용: uv run --group spark python jobs/14_spark_lineage.py <작업 디렉터리> <emitter: file|rest> [app 이름]"""
import os
import sys

from pyspark.sql import SparkSession

work, emitter = sys.argv[1], sys.argv[2]
app = sys.argv[3] if len(sys.argv) > 3 else "learn-14-spark"
spark = (SparkSession.builder.master("local[2]").appName(app)
         .config("spark.jars.packages", "io.acryl:acryl-spark-lineage_2.13:1.9.0.8")      # Spark 4 는 Scala 2.13 빌드
         .config("spark.jars.ivy", os.path.expanduser("~/.ivy2.5.2"))
         .config("spark.extraListeners", "datahub.spark.DatahubSparkListener")
         .config("spark.datahub.emitter", emitter)
         .config("spark.datahub.file.filename", f"{work}/spark_mcps.json")
         .config("spark.datahub.rest.server", os.environ.get("DATAHUB_GMS_URL", "http://127.0.0.1:17080"))
         .config("spark.datahub.metadata.dataset.materialize", "true")                  # 입출력 dataset 엔터티를 만든다 (기본 false)
         .config("spark.datahub.metadata.dataset.include_schema_metadata", "true")
         .config("spark.driver.extraJavaOptions", "--add-opens=java.base/java.security=ALL-UNNAMED")   # Java 17 모듈 접근 (없으면 onApplicationStart 에 InaccessibleObjectException)
         .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
         .getOrCreate())
df = spark.createDataFrame([(1, "a", 10.0), (2, "b", 20.0)], ["id", "name", "amount"])
df.write.mode("overwrite").parquet(f"{work}/in/orders")
spark.read.parquet(f"{work}/in/orders").filter("amount > 15").select("id", "amount").write.mode("overwrite").parquet(f"{work}/out/big_orders")
spark.stop()
