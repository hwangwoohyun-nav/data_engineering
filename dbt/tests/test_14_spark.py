"""notes/14-spark.md 의 증거. 같은 프로젝트를 Spark 어댑터(session)로 돌리고, 결과 Delta 테이블을 delta-rs 로 읽는다."""
import shutil

import pytest

pytestmark = pytest.mark.skipif(shutil.which("java") is None, reason="Spark 에는 Java 17/21 이 필요하다")

C = "compiled/learn_dbt/models"


@pytest.fixture(scope="module")
def spark(dbt):
    """Delta 가 켜진 로컬 SparkSession. dbt-spark 의 session 방식은 SparkSession.builder.getOrCreate() 로 이 세션을 재사용한다."""
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (SparkSession.builder.master("local[2]").appName("learn-dbt-spark")
               .config("spark.sql.warehouse.dir", str(dbt.workdir / "warehouse"))
               .config("spark.local.dir", str(dbt.workdir / "spark-tmp"))
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    session = configure_spark_with_delta_pip(builder).getOrCreate()       # delta-spark jar 를 spark.jars.packages 로 (첫 실행은 다운로드)
    session.sparkContext.setLogLevel("WARN")
    yield session
    session.stop()


def test_unchanged_sql_model_runs_on_spark(dbt, spark):
    res = dbt.run("seed", "--select", "raw_orders", "--target", "spark")       # dbt run 은 seed 를 돌리지 않는다 (+orders 로 골라도)
    assert spark.sql("describe extended dbt_spark.raw_orders").filter("col_name = 'Provider'").collect()[0][1] == "delta"   # seeds: +file_format: delta
    res = dbt.run("run", "--select", "orders", "--target", "spark")
    assert [(r.node.name, r.status) for r in res.result.results] == [("orders", "success")]
    assert "from dbt_spark.raw_orders" in (dbt.target / C / "04_tests/orders.sql").read_text()      # ref 가 2단계(schema.table) 이름, 따옴표 없음
    assert spark.sql("select count(*) from dbt_spark.orders").collect()[0][0] == 5
    assert spark.sql("describe extended dbt_spark.orders").filter("col_name = 'Provider'").collect()[0][1] == "parquet"   # 기본 file_format


def test_dispatch_picks_the_default_implementation_on_spark(dbt, spark):
    dbt.run("compile", "--select", "jinja_context", "--target", "spark")
    sql = (dbt.target / C / "06_jinja/jinja_context.sql").read_text()
    assert "cast(current_timestamp as varchar) as compiled_at" in sql      # duckdb__ 가 아닌 default__now_text
    assert "md5(" in sql                                                   # dbt_utils 도 spark 구현으로


def test_incremental_merge_needs_delta_and_writes_a_delta_log(dbt, spark):
    res = dbt.run("run", "--select", "spark_orders_merge", "--target", "spark")
    assert res.result.results[0].status == "success"
    loc = spark.sql("describe extended dbt_spark.spark_orders_merge").filter("col_name = 'Location'").collect()[0][1]
    assert spark.sql("describe extended dbt_spark.spark_orders_merge").filter("col_name = 'Provider'").collect()[0][1] == "delta"
    spark.sql("insert into dbt_spark.raw_orders values (6, 3, 99.0, 'paid', timestamp '2024-03-07 10:00:00')")
    spark.sql("update dbt_spark.raw_orders set status = 'refunded', ordered_at = timestamp '2024-03-08 10:00:00' where id = 1")  # seed 도 delta 라 UPDATE 가 된다
    res = dbt.run("run", "--select", "spark_orders_merge", "--target", "spark")
    run_sql = (dbt.target / "run/learn_dbt/models/14_spark/spark_orders_merge.sql").read_text().lower()
    assert "merge into" in run_sql and "when matched then update" in run_sql
    assert spark.sql("select count(*), count(distinct order_id) from dbt_spark.spark_orders_merge").collect()[0][:] == (6, 6)
    assert spark.sql("select status from dbt_spark.spark_orders_merge where order_id = 1").collect()[0][0] == "refunded"

    from deltalake import DeltaTable                                       # delta-rs 로 같은 테이블 읽기 (deltalake 주제)
    dt = DeltaTable(loc.replace("file:", ""))
    assert dt.version() == 1 and dt.to_pyarrow_table(engine="datafusion").num_rows == 6
    assert [h["operation"] for h in dt.history()] == ["MERGE", "CREATE OR REPLACE TABLE AS SELECT"]   # dbt-spark 의 table DDL


def test_merge_on_a_parquet_table_is_rejected(dbt, spark):
    res = dbt.run("run", "--select", "spark_orders_merge", "--target", "spark", "--vars", "{merge_format: parquet}", ok=False)
    r = res.result.results[0]
    assert r.status == "error" and "merge" in r.message.lower() and "delta" in r.message.lower()
