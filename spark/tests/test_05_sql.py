"""notes/05-sql.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
from pathlib import Path

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F

from conftest import SCRATCH


@pytest.fixture(scope="module")
def sales(spark):
    df = spark.createDataFrame([("a", 10), ("b", 20), ("a", 5)], "item STRING, qty INT")
    df.createOrReplaceTempView("sales")
    return df


def test_temp_view_is_a_named_plan_not_a_copy(spark, sales, tmp_path):
    assert spark.catalog.tableExists("sales")
    assert spark.sql("SELECT item, sum(qty) AS q FROM sales GROUP BY item ORDER BY item").collect()[0].q == 15

    # view 는 계획에 이름을 붙인 것이지만, 파일 소스는 "파일 목록" 을 읽기 시점에 캐시한다
    path = str(tmp_path / "src")
    spark.createDataFrame([(1,)], "x INT").write.parquet(path)
    spark.read.parquet(path).createOrReplaceTempView("src")
    assert spark.sql("SELECT count(*) AS n FROM src").first().n == 1
    spark.createDataFrame([(1,), (2,)], "x INT").write.mode("append").parquet(path)
    assert spark.sql("SELECT count(*) AS n FROM src").first().n == 1               # 새 파일을 모른다
    spark.createDataFrame([(1,), (2,)], "x INT").write.mode("overwrite").parquet(path)
    with pytest.raises(Exception, match="FILE_NOT_EXIST"):
        spark.sql("SELECT count(*) AS n FROM src").collect()                        # 옛 파일 목록으로 읽으려다 실패
    spark.catalog.refreshByPath(path)
    with pytest.raises(Exception, match="FILE_NOT_EXIST"):
        spark.sql("SELECT count(*) AS n FROM src").collect()                        # refreshByPath 는 캐시된 테이블용. 안 고쳐진다
    spark.sql("REFRESH TABLE src")
    assert spark.sql("SELECT count(*) AS n FROM src").first().n == 2               # REFRESH TABLE 또는 DataFrame 재생성

    t = [x for x in spark.catalog.listTables() if x.name == "sales"][0]
    assert t.isTemporary and t.tableType == "TEMPORARY" and t.database is None
    assert spark.sql("SELECT * FROM sales").filter(F.col("qty") > 5).count() == 2   # SQL 결과도 그냥 DataFrame

    spark.catalog.dropTempView("src")
    with pytest.raises(AnalysisException, match="TABLE_OR_VIEW_NOT_FOUND"):
        spark.sql("SELECT * FROM src").collect()


def test_global_temp_view_lives_in_global_temp_database(spark, sales):
    sales.createOrReplaceGlobalTempView("gsales")
    with pytest.raises(AnalysisException, match="TABLE_OR_VIEW_NOT_FOUND"):
        spark.sql("SELECT * FROM gsales").collect()                                    # DB 이름 없이는 안 보인다
    assert spark.sql("SELECT count(*) AS n FROM global_temp.gsales").first().n == 3
    other = spark.newSession()
    assert other.sql("SELECT count(*) AS n FROM global_temp.gsales").first().n == 3   # 다른 세션에서도 보인다
    with pytest.raises(AnalysisException):
        other.sql("SELECT * FROM sales").collect()                                     # 일반 temp view 는 세션 전용
    spark.catalog.dropGlobalTempView("gsales")


def test_parameterized_sql(spark, sales):
    named = spark.sql("SELECT * FROM sales WHERE qty > :min AND item = :item", args={"min": 5, "item": "a"})
    assert named.count() == 1
    positional = spark.sql("SELECT * FROM sales WHERE qty > ? AND item = ?", args=[5, "a"])
    assert positional.count() == 1
    assert spark.sql("SELECT * FROM {df} WHERE qty > {lo}", df=sales, lo=5).count() == 2   # kwargs 는 {} 치환: DataFrame 도 끼운다
    injected = spark.sql("SELECT * FROM sales WHERE item = :v", args={"v": "a' OR '1'='1"})
    assert injected.count() == 0                                                        # 값으로 바인딩되므로 주입 안 됨


def test_saveastable_managed_vs_external(spark, sales, tmp_path):
    assert spark.conf.get("spark.sql.catalogImplementation") == "in-memory"             # Hive 없이도 카탈로그는 있다
    assert spark.catalog.currentDatabase() == "default"

    sales.write.saveAsTable("sales_managed")
    managed = spark.catalog.getTable("sales_managed")
    assert managed.tableType == "MANAGED" and not managed.isTemporary
    managed_dir = SCRATCH / "warehouse" / "sales_managed"
    assert managed_dir.is_dir() and list(managed_dir.glob("*.parquet"))               # 기본 포맷은 parquet, warehouse 아래
    assert spark.table("sales_managed").count() == 3
    assert spark.sql("DESCRIBE sales_managed").filter("col_name = 'qty'").first().data_type == "int"

    ext_path = tmp_path / "ext"
    sales.write.option("path", str(ext_path)).saveAsTable("sales_external")
    assert spark.catalog.getTable("sales_external").tableType == "EXTERNAL"

    spark.sql("DROP TABLE sales_managed")
    assert not managed_dir.exists()                                                     # managed: 데이터까지 삭제
    spark.sql("DROP TABLE sales_external")
    assert list(ext_path.glob("*.parquet"))                                             # external: 메타데이터만 삭제
    assert not spark.catalog.tableExists("sales_external")
    assert not Path("metastore_db").exists()                                            # in-memory 카탈로그는 Derby 를 안 만든다


def test_sql_ddl_insert_and_catalog_functions(spark):
    spark.sql("CREATE TABLE inv (sku STRING, n INT) USING parquet")
    spark.sql("INSERT INTO inv VALUES ('x', 1), ('y', 2)")
    spark.sql("INSERT OVERWRITE inv VALUES ('z', 3)")
    assert [r.sku for r in spark.table("inv").collect()] == ["z"]
    cols = {c.name: c.dataType for c in spark.catalog.listColumns("inv")}
    assert cols == {"sku": "string", "n": "int"}
    spark.sql("DROP TABLE inv")

    names = {f.name for f in spark.catalog.listFunctions()}
    assert {"date_add", "regexp_extract", "try_divide", "array_sort"} <= names
    assert spark.sql("SELECT try_divide(1, 0) AS v, date_add('2024-01-31', 1) AS d").first().asDict() == {"v": None, "d": __import__("datetime").date(2024, 2, 1)}
    assert spark.sql("WITH t AS (SELECT explode(array(1, 2, 3)) AS x) SELECT sum(x) AS s FROM t").first().s == 6
