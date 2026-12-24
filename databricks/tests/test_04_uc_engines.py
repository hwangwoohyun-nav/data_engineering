"""notes/04-uc-engines.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상.
UC OSS 서버(docker) + Spark(unitycatalog-spark 커넥터, 첫 실행 때 Maven 에서 jar 다운로드) + DuckDB(uc_catalog 확장) + delta-rs."""
import os

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake
from py4j.protocol import Py4JJavaError
from pyspark.sql import SparkSession

from conftest import SCRATCH

COLUMNS = [{"name": "id", "type_name": "LONG", "type_text": "bigint", "type_json": '{"name":"id","type":"long","nullable":true,"metadata":{}}', "position": 0, "nullable": True},
           {"name": "name", "type_name": "STRING", "type_text": "string", "type_json": '{"name":"name","type":"string","nullable":true,"metadata":{}}', "position": 1, "nullable": True}]


@pytest.fixture(scope="module")
def catalog(uc):
    assert uc.call("POST", "/catalogs", json={"name": "learn"})[0] == 200
    assert uc.call("POST", "/schemas", json={"name": "s", "catalog_name": "learn"})[0] == 200
    return uc


@pytest.fixture(scope="module")
def spark(catalog):
    session = (SparkSession.builder.master("local[2]").appName("learn-uc")
               .config("spark.jars.packages", "io.unitycatalog:unitycatalog-spark_4.3_2.13:0.8.0,io.delta:delta-spark_2.13:4.5.0")
               .config("spark.jars.ivy", str(SCRATCH / "ivy")).config("spark.sql.warehouse.dir", str(SCRATCH / "warehouse"))
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")   # 없으면 Delta DDL 이 거부된다
               .config("spark.sql.catalog.learn", "io.unitycatalog.spark.UCSingleCatalog")
               .config("spark.sql.catalog.learn.uri", catalog.host)
               .config("spark.sql.catalog.learn.token", "")
               .config("spark.sql.defaultCatalog", "learn")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").config("spark.ui.showConsoleProgress", "false")
               .getOrCreate())
    yield session
    session.stop()


@pytest.fixture(scope="module")
def duck(catalog):
    con = duckdb.connect()
    con.execute("INSTALL uc_catalog; INSTALL delta; LOAD uc_catalog; LOAD delta;")
    con.execute(f"CREATE SECRET (TYPE UC, TOKEN 'none', ENDPOINT '{catalog.host}'); ATTACH 'learn' AS learn (TYPE UC_CATALOG);")
    return con


def test_a_table_written_by_delta_rs_and_registered_in_uc_is_read_by_spark_and_duckdb(catalog, spark, duck):
    write_deltalake(catalog.data_dir / "t1", pa.table({"id": [1, 2, 3], "name": ["a", "b", "c"]}))
    status, body = catalog.call("POST", "/tables", json={"name": "t1", "catalog_name": "learn", "schema_name": "s", "table_type": "EXTERNAL",
                                                         "data_source_format": "DELTA", "storage_location": catalog.location("t1"), "columns": COLUMNS})
    assert status == 200
    location = catalog.call("GET", "/tables/learn.s.t1")[1]["storage_location"]
    assert DeltaTable(location.removeprefix("file://")).to_pyarrow_table().to_pydict() == {"id": [1, 2, 3], "name": ["a", "b", "c"]}   # delta-rs: 위치만 받아 연다
    assert [r.tableName for r in spark.sql("SHOW TABLES IN learn.s").collect()] == ["t1"]
    assert [tuple(r) for r in spark.sql("SELECT * FROM learn.s.t1 ORDER BY id").collect()] == [(1, "a"), (2, "b"), (3, "c")]
    assert duck.execute("SELECT * FROM learn.s.t1 ORDER BY id").fetchall() == [(1, "a"), (2, "b"), (3, "c")]
    assert duck.execute("SELECT table_schema, table_name FROM information_schema.tables WHERE table_catalog='learn'").fetchall() == [("s", "t1")]


def test_spark_writes_through_the_catalog_and_other_engines_see_the_commit(catalog, spark, duck):
    spark.sql("INSERT INTO learn.s.t1 VALUES (4, 'd')")
    dt = DeltaTable(catalog.data_dir / "t1")
    assert dt.version() == 1 and dt.to_pyarrow_table().num_rows == 4                      # 같은 _delta_log 에 커밋 1개 추가
    assert duck.execute("SELECT count(*) FROM learn.s.t1").fetchone() == (4,)

    spark.sql(f"CREATE TABLE learn.s.t2 (id INT, v STRING) USING delta LOCATION '{catalog.location('t2')}'")
    spark.sql("INSERT INTO learn.s.t2 VALUES (1, 'x'), (2, 'y')")
    status, body = catalog.call("GET", "/tables/learn.s.t2")
    assert status == 200 and body["table_type"] == "EXTERNAL" and body["data_source_format"] == "DELTA"
    assert body["columns"] == []                                                               # Spark 커넥터는 위치만 등록하고 컬럼은 비워 둔다
    assert spark.table("learn.s.t2").columns == ["id", "v"]                                     # 엔진은 _delta_log 에서 스키마를 읽는다
    assert DeltaTable(catalog.data_dir / "t2").to_pyarrow_table().to_pydict() == {"id": [1, 2], "v": ["x", "y"]}


def test_catalog_columns_do_not_follow_schema_changes_made_directly_on_the_files(catalog, spark):
    write_deltalake(catalog.data_dir / "t1", pa.table({"id": [5], "name": ["e"], "extra": [True]}), mode="append", schema_mode="merge")   # 카탈로그를 거치지 않은 스키마 변경
    assert [c["name"] for c in catalog.call("GET", "/tables/learn.s.t1")[1]["columns"]] == ["id", "name"]          # 카탈로그는 모른다
    assert spark.table("learn.s.t1").columns == ["id", "name", "extra"]                                            # 엔진은 _delta_log 의 스키마를 본다
    assert spark.sql("SELECT count(*) FROM learn.s.t1 WHERE extra").collect()[0][0] == 1


def test_managed_table_needs_a_storage_root_and_drop_external_keeps_files(catalog, spark):
    with pytest.raises(Py4JJavaError, match="has managed location configured"):
        spark.sql("CREATE TABLE learn.s.t3 (id INT) USING delta")                            # MANAGED: 위치를 카탈로그가 정해 줘야 한다
    spark.sql("DROP TABLE learn.s.t2")
    assert catalog.call("GET", "/tables/learn.s.t2")[0] == 404
    assert os.path.isdir(catalog.data_dir / "t2" / "_delta_log")                               # EXTERNAL drop: 등록만 지운다
