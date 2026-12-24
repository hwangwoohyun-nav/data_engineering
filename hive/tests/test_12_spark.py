"""notes/12-spark.md 의 증거. Spark 가 같은 HMS 를 쓴다. uv sync --group spark, scripts/hive-local.sh fetch (Hive 4.2.1 jar + Java 21) 가 필요."""
import glob
import os
import shutil
from pathlib import Path

import pytest
from impala.error import Error as ImpalaError

from conftest import HMS_PORT, HOST, HOST_DATA, connect, describe_formatted, run, session_cursor, unique

pytest.importorskip("pyspark", reason="uv sync --group spark")

ROOT = Path(__file__).resolve().parent.parent
HIVE_LIB = ROOT / ".hive" / "hive" / "lib"
JRE = ROOT / ".hive" / "jre"
if not (HIVE_LIB.is_dir() and (JRE / "bin" / "java").exists()):
    pytest.skip("scripts/hive-local.sh fetch 가 받은 Hive 4.2.1 jar 와 Java 21 이 필요하다", allow_module_level=True)


@pytest.fixture(scope="module")
def sdb(hive):
    """external/managed 위치를 모두 호스트 경로로 둔 DB (Spark 와 HS2 가 같은 경로를 본다)."""
    name = unique("12")
    base = HOST_DATA / "custom" / name
    run(hive, f"CREATE DATABASE {name} LOCATION '{base}/ext' MANAGEDLOCATION '{base}/managed'")
    yield name
    run(hive, f"DROP DATABASE IF EXISTS {name} CASCADE")
    shutil.rmtree(base, ignore_errors=True)


@pytest.fixture
def conn(sdb):
    c = connect(database=sdb)
    yield c
    session_cursor(c).close()
    c.close()


@pytest.fixture(scope="module")
def spark(sdb):
    from pyspark.sql import SparkSession

    os.environ["JAVA_HOME"] = str(JRE)                                                     # Hive 4.2.1 jar 는 Java 21 로 컴파일돼 있다
    s = (SparkSession.builder.master("local[2]").appName("learn-hive")
         .config("spark.hadoop.hive.metastore.uris", f"thrift://{HOST}:{HMS_PORT}")
         .config("spark.sql.hive.metastore.version", "4.1.0")                             # Spark 4.1 이 아는 최신 shim
         .config("spark.sql.hive.metastore.jars", "path")
         .config("spark.sql.hive.metastore.jars.path", ",".join(glob.glob(f"{HIVE_LIB}/*.jar")))
         .config("spark.sql.warehouse.dir", f"{HOST_DATA}/warehouse")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.local.dir", f"{ROOT}/.spark/tmp")
         .enableHiveSupport().getOrCreate())
    s.sql(f"USE {sdb}")
    yield s
    s.stop()


def sql(spark, q):
    return [tuple(r) for r in spark.sql(q).collect()]


def plan(spark, q):
    return spark.sql(f"EXPLAIN {q}").collect()[0][0]


def test_builtin_hive_client_cannot_talk_to_hms_4(sdb):
    """Spark 4 내장 Hive 2.3.10 클라이언트는 HMS 4.2 가 없앤 get_table 을 부른다 → 별도 프로세스로 확인."""
    import subprocess, sys
    code = f"""
import os; os.environ["JAVA_HOME"] = {str(JRE)!r}
from pyspark.sql import SparkSession
s = (SparkSession.builder.master("local[1]").config("spark.hadoop.hive.metastore.uris", "thrift://{HOST}:{HMS_PORT}")
     .config("spark.ui.enabled", "false").config("spark.local.dir", "{ROOT}/.spark/tmp").enableHiveSupport().getOrCreate())
print("DBS", s.sql("SHOW DATABASES LIKE '{sdb}'").count())
try:
    s.sql("SELECT * FROM {sdb}.nope").collect()
except Exception as e:
    print("ERR", str(e).split(chr(10))[0])
s.stop()
"""
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=300).stdout
    assert "DBS 1" in out                                                                   # 데이터베이스 목록은 되지만
    assert "Invalid method name: 'get_table'" in out                                       # 테이블을 못 가져온다


def test_spark_reads_hive_tables_with_native_readers(spark, conn, sdb):
    run(conn, "CREATE TABLE t_text (id INT, v STRING)")
    run(conn, "INSERT INTO t_text VALUES (1, 'a'), (2, 'b')")
    run(conn, "CREATE TABLE t_orc (id INT, v STRING) PARTITIONED BY (dt STRING) STORED AS ORC")
    run(conn, "INSERT INTO t_orc VALUES (1, 'a', '2024-01-01'), (2, 'b', '2024-01-02')")
    run(conn, "CREATE TABLE t_parquet STORED AS PARQUET AS SELECT * FROM t_text")
    assert sorted(sql(spark, "SELECT * FROM t_text")) == [(1, "a"), (2, "b")]
    assert sql(spark, "SELECT * FROM t_orc WHERE dt = '2024-01-02'") == [(2, "b", "2024-01-02")]
    p = plan(spark, "SELECT * FROM t_orc WHERE dt = '2024-01-02'")
    assert "FileScan orc" in p and "PartitionFilters: [isnotnull(dt" in p                  # Hive SerDe 가 아니라 Spark 네이티브 ORC 리더 + 파티션 프루닝
    assert "FileScan parquet" in plan(spark, "SELECT * FROM t_parquet")
    assert "Scan hive " in plan(spark, "SELECT * FROM t_text") and "LazySimpleSerDe" in plan(spark, "SELECT * FROM t_text")   # 텍스트는 Hive SerDe 로 읽는다
    spark.conf.set("spark.sql.hive.convertMetastoreOrc", "false")
    assert "Scan hive " in plan(spark, "SELECT * FROM t_orc") and "OrcSerde" in plan(spark, "SELECT * FROM t_orc")
    spark.conf.set("spark.sql.hive.convertMetastoreOrc", "true")
    desc = dict((r[0], r[1]) for r in sql(spark, "DESCRIBE EXTENDED t_orc") if r[0])
    assert desc["Type"] == "EXTERNAL" and desc["Provider"] == "hive" and "OrcSerde" in desc["Serde Library"]


def test_spark_created_tables_as_hive_sees_them(spark, conn, sdb):
    spark.sql("CREATE TABLE s_parquet USING parquet PARTITIONED BY (dt) AS SELECT 1 AS id, 'a' AS v, '2024-01-01' AS dt")
    spark.sql("CREATE TABLE s_orc_hive (id INT, v STRING) STORED AS ORC")
    spark.sql("INSERT INTO s_orc_hive VALUES (1, 'a')")
    spark.sql("CREATE TABLE s_default AS SELECT 1 AS id")
    spark.range(4).selectExpr("id", "cast(id AS string) v").write.bucketBy(2, "id").sortBy("id").format("parquet").saveAsTable("s_bucket")

    info = describe_formatted(conn, "s_parquet")
    assert info["Table Type:"] == "EXTERNAL_TABLE" and info["params"]["TRANSLATED_TO_EXTERNAL"] == "TRUE"   # HMS 의 번역은 Spark 가 만든 테이블에도 적용
    assert info["InputFormat:"].endswith("MapredParquetInputFormat") and info["SerDe Library:"].endswith("ParquetHiveSerDe")   # Hive 호환 SerDe 로 등록
    assert info["params"]["spark.sql.sources.provider"] == "parquet" and info["params"]["spark.sql.partitionProvider"] == "catalog"
    assert info["params"]["spark.sql.sources.schema.partCol.0"] == "dt" and info["partition_columns"] == [("dt", "string")]
    assert run(conn, "SELECT * FROM s_parquet") == [(1, "a", "2024-01-01")] and run(conn, "SHOW PARTITIONS s_parquet") == [("dt=2024-01-01",)]
    assert describe_formatted(conn, "s_default")["InputFormat:"].endswith("MapredParquetInputFormat")      # Spark 기본 포맷은 parquet
    assert run(conn, "SELECT * FROM s_default") == [(1,)]
    info = describe_formatted(conn, "s_orc_hive")
    assert "spark.sql.sources.provider" not in info["params"] and info["SerDe Library:"].endswith("OrcSerde")   # STORED AS 는 Hive 테이블
    assert run(conn, "SELECT * FROM s_orc_hive") == [(1, "a")]

    info = describe_formatted(conn, "s_bucket")
    assert info["Num Buckets:"] == "-1" and info["params"]["spark.sql.sources.schema.numBuckets"] == "2"   # Hive 는 Spark 버킷을 모른다 (파일 이름 해시가 다르다)
    assert sorted(run(conn, "SELECT * FROM s_bucket")) == [(0, "0"), (1, "1"), (2, "2"), (3, "3")]
    assert "Bucketed: false (disabled by query planner)" in plan(spark, "SELECT * FROM s_bucket WHERE id = 1")   # 셔플을 아낄 데가 없으면 버킷 스캔을 안 쓴다
    assert "Bucketed: true" in plan(spark, "SELECT id, count(*) FROM s_bucket GROUP BY id") and "Exchange" not in plan(spark, "SELECT id, count(*) FROM s_bucket GROUP BY id")
    assert sorted(f.name for f in (Path(describe_formatted(conn, "s_bucket")["Location:"].replace("file:", ""))).iterdir() if f.suffix == ".parquet")[0].startswith("part-0000")   # 파일 이름도 Hive 의 000000_0 과 다르다


def test_hive_bucketed_table_from_spark(spark, conn, sdb):
    run(conn, "CREATE TABLE h_bucket (id INT, v STRING) CLUSTERED BY (id) INTO 2 BUCKETS STORED AS ORC")
    run(conn, "INSERT INTO h_bucket VALUES (1, 'a'), (2, 'b')")
    assert sorted(sql(spark, "SELECT * FROM h_bucket")) == [(1, "a"), (2, "b")]                # 읽기는 되지만 버킷 정보는 안 쓴다
    assert "Bucketed:" not in plan(spark, "SELECT id, count(*) FROM h_bucket GROUP BY id") and "Exchange" in plan(spark, "SELECT id, count(*) FROM h_bucket GROUP BY id")
    spark.sql("INSERT INTO h_bucket VALUES (3, 'c')")                                        # 쓰기도 막지 않는다 (Spark 4)
    files = sorted(f.name for f in Path(describe_formatted(conn, "h_bucket")["Location:"].replace("file:", "")).iterdir() if not f.name.startswith(".") and f.name != "_SUCCESS")
    assert files[:2] == ["000000_0", "000001_0"] and files[2].startswith("part-00000-") and len(files) == 3   # 버킷 규칙을 안 따르는 파일이 섞인다
    assert run(conn, "SELECT * FROM h_bucket ORDER BY id") == [(1, "a"), (2, "b"), (3, "c")]  # Hive 는 다 읽지만 버킷 가정(TABLESAMPLE/bucket join)은 깨진다


def test_spark_cannot_read_full_acid_tables(spark, conn, sdb):
    run(conn, "CREATE TABLE t_acid (id INT, v STRING) STORED AS ORC TBLPROPERTIES ('transactional' = 'true')")
    run(conn, "INSERT INTO t_acid VALUES (1, 'a'), (2, 'b')")
    run(conn, "UPDATE t_acid SET v = 'z' WHERE id = 1")
    run(conn, "CREATE TABLE t_ins (id INT) TBLPROPERTIES ('transactional' = 'true', 'transactional_properties' = 'insert_only')")
    run(conn, "INSERT INTO t_ins VALUES (1)")
    assert describe_formatted(conn, "t_acid")["Location:"].endswith(f"/custom/{sdb}/managed/t_acid")   # MANAGEDLOCATION 아래
    assert run(conn, "SELECT * FROM t_acid ORDER BY id") == [(1, "z"), (2, "b")]
    assert sql(spark, "SELECT * FROM t_acid") == []                                           # 네이티브 ORC 리더는 delta_* 하위 디렉터리를 안 보고 조용히 0행
    spark.conf.set("spark.sql.hive.convertMetastoreOrc", "false")
    try:
        with pytest.raises(Exception, match="ORC split generation failed"):
            sql(spark, "SELECT * FROM t_acid")                                                # Hive SerDe 경로는 bucket_00000_0 이름을 못 읽고 실패
    finally:
        spark.conf.set("spark.sql.hive.convertMetastoreOrc", "true")
    with pytest.raises(Exception, match="is a directory, which is not supported"):
        sql(spark, "SELECT * FROM t_ins")                                                     # insert_only 텍스트 테이블도 delta 디렉터리 때문에 실패


def test_stats_written_by_each_engine(spark, conn, sdb):
    run(conn, "CREATE TABLE st (id INT) STORED AS ORC")
    run(conn, "INSERT INTO st VALUES (1), (2), (3)")
    p = describe_formatted(conn, "st")["params"]
    assert p["numRows"] == "3" and "spark.sql.statistics.numRows" not in p
    spark.sql("INSERT INTO st VALUES (4)")
    p = describe_formatted(conn, "st")["params"]
    assert p["numRows"] == "3" and p["numFiles"] == "2" and "COLUMN_STATS_ACCURATE" not in p   # Spark 가 쓰면 Hive 행 수는 낡은 채 "부정확" 표시, 파일 수만 갱신
    assert run(conn, "SELECT count(*) FROM st") == [(4,)]
    spark.sql("ANALYZE TABLE st COMPUTE STATISTICS")
    p = describe_formatted(conn, "st")["params"]
    assert p["spark.sql.statistics.numRows"] == "4" and p["numRows"] == "3"                  # Spark ANALYZE 는 자기 키만 쓴다; Hive 는 그걸 안 본다
    run(conn, "ANALYZE TABLE st COMPUTE STATISTICS")
    assert describe_formatted(conn, "st")["params"]["numRows"] == "4"                         # 엔진마다 따로 ANALYZE
