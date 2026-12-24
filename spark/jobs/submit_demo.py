"""12장: spark-submit 으로 실행되는 스크립트. 받은 설정이 무엇인지 JSON 으로 찍는다."""
import json
import sys

from pyspark.sql import SparkSession

builder = SparkSession.builder
if "--set-in-code" in sys.argv:
    builder = builder.config("spark.learn.source", "code").appName("from-code")
spark = builder.getOrCreate()
jvm_max_mb = spark._jvm.java.lang.Runtime.getRuntime().maxMemory() // (1024 * 1024)
print("RESULT " + json.dumps({
    "master": spark.sparkContext.master,
    "app_name": spark.sparkContext.appName,
    "source": spark.conf.get("spark.learn.source", "unset"),
    "executor_memory": spark.conf.get("spark.executor.memory", "unset"),
    "driver_memory": spark.conf.get("spark.driver.memory", "unset"),
    "jvm_max_mb": jvm_max_mb,
    "count": spark.range(100).count(),
}))
spark.stop()
