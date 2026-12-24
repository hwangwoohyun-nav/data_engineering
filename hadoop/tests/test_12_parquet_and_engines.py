"""notes/12-parquet-and-engines.md 의 증거: pyarrow(WebHDFS) 로 Parquet, row group, CSV 대비 크기, pyspark 가 RPC 로 HDFS 읽기, 클라이언트 설정, 열 프루닝."""
import os
import random

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest
import requests

from conftest import DATANODES, hdfs_dfs, unique

pyspark = pytest.importorskip("pyspark", reason="uv sync --group spark 가 필요")

NN_RPC = "hdfs://127.0.0.1:18020"
N = 200_000


def dn_bytes_read():
    """세 데이터노드의 DataNodeActivity.BytesRead 합 (실제로 디스크에서 읽어 보낸 바이트). JMX 는 metrics 캐시(10 초) 라 11 초 뒤에 읽는다."""
    import time
    time.sleep(11)
    total = 0
    for ip in DATANODES.values():
        beans = requests.get(f"http://{ip}:9864/jmx", params={"qry": "Hadoop:service=DataNode,name=DataNodeActivity*"}, timeout=10).json()["beans"]
        total += sum(b["BytesRead"] for b in beans)
    return total


@pytest.fixture(scope="module")
def table():
    random.seed(12)
    return pa.table({
        "id": pa.array(range(N), pa.int64()),
        "category": pa.array([random.choice(["ad", "search", "video", "mail", "map"]) for _ in range(N)]),
        "value": pa.array([random.random() for _ in range(N)], pa.float64()),
        "note": pa.array(["x" * 20] * N),
    })


@pytest.fixture(scope="module")
def pafs_webhdfs(fs):
    return pafs.PyFileSystem(pafs.FSSpecHandler(fs))


@pytest.fixture(scope="module")
def spark():
    if not os.environ.get("JAVA_HOME") and not any(os.path.exists(p) for p in ("/usr/bin/java", "/usr/local/bin/java")):
        pytest.skip("Java 가 없다")
    os.environ["HADOOP_USER_NAME"] = "hadoop"            # simple 인증: OS 유저(cauly) 대신 이 이름으로 NameNode 에 간다
    from pyspark.sql import SparkSession
    local = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".spark")
    s = (SparkSession.builder.master("local[2]").appName("learn-hadoop-12")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.local.dir", os.path.join(local, "tmp"))
         .config("spark.sql.warehouse.dir", os.path.join(local, "warehouse"))
         .config("spark.hadoop.dfs.replication", "1")      # spark.hadoop.* → Hadoop Configuration. 복제 수는 클라이언트가 정한다
         .getOrCreate())
    yield s
    s.stop()


def test_pyarrow_writes_parquet_over_webhdfs_with_row_groups(fs, pafs_webhdfs, table, workdir):
    path = f"{workdir}/arrow.parquet"
    pq.write_table(table, path, filesystem=pafs_webhdfs, row_group_size=50_000)
    md = pq.read_metadata(path, filesystem=pafs_webhdfs)
    assert (md.num_rows, md.num_row_groups, md.num_columns) == (N, 4, 4)
    assert md.row_group(0).num_rows == 50_000
    assert pq.read_table(path, filesystem=pafs_webhdfs).equals(table)
    # row group 안의 열 청크는 각각 오프셋/크기를 갖는다 → 열 하나만 읽을 수 있다
    cc = md.row_group(0).column(1)
    assert cc.path_in_schema == "category" and cc.dictionary_page_offset > 0 and cc.data_page_offset > cc.dictionary_page_offset
    assert "RLE_DICTIONARY" in cc.encodings and cc.compression == "SNAPPY"       # 사전 인코딩 + snappy 가 기본
    assert cc.total_compressed_size <= cc.total_uncompressed_size
    only = pq.read_table(path, filesystem=pafs_webhdfs, columns=["category"])
    assert only.column_names == ["category"] and only.num_rows == N
    # HDFS 입장에선 그냥 파일: 블록 128MB 하나, 복제 2 (클러스터 기본값; WebHDFS 는 서버 쪽 기본을 쓴다)
    info = fs.info(path)
    assert info["blockSize"] == 128 * 1024 * 1024 and info["replication"] == 2
    assert fs.head(path, 4) == b"PAR1" and fs.tail(path, 4) == b"PAR1"       # 매직 (푸터 끝에도)


def test_parquet_is_much_smaller_than_csv_for_repetitive_columns(fs, pafs_webhdfs, table, workdir):
    import pyarrow.csv as pcsv
    with fs.open(f"{workdir}/t.csv", "wb") as f:
        pcsv.write_csv(table, f)
    csv_size, pq_size = fs.size(f"{workdir}/t.csv"), fs.size(f"{workdir}/arrow.parquet")
    # 오해 → 실제: 10 배가 아니라 3.4 배. 난수 double(value) 열은 압축이 안 돼 8B × 행수 그대로다
    assert 3 * pq_size < csv_size < 4 * pq_size
    rg = pq.read_metadata(f"{workdir}/arrow.parquet", filesystem=pafs_webhdfs).row_group(0)
    size = {rg.column(i).path_in_schema: rg.column(i).total_compressed_size for i in range(rg.num_columns)}
    assert size["note"] < 1000                                # "x"*20 × 50,000 행 → 사전 1 개 + RLE
    assert size["category"] < 25_000                          # 값 5 개 → 행당 3 비트쯤
    # 오해 → 실제: 난수 double 은 8B × 행수 "그대로" 가 아니라 그보다 25% 크다. 사전 인코딩을 시도하다(사전 페이지 기록) 한도를 넘어 PLAIN 으로 떨어지므로
    assert 8 * 50_000 < size["value"] < 8 * 50_000 * 1.3
    enc = rg.column([rg.column(i).path_in_schema for i in range(rg.num_columns)].index("value")).encodings
    assert "RLE_DICTIONARY" in enc and "PLAIN" in enc
    assert size["id"] < 8 * 50_000                            # 연속 정수는 사전/비트 패킹으로 조금 준다


def test_pyspark_reads_hdfs_over_rpc_without_a_hadoop_install(spark, workdir, fs):
    """pyspark 에 hadoop-client jar 가 들어 있어 NameNode RPC(18020) 와 DataNode(10.77.0.x:9866) 에 직접 붙는다."""
    sc = spark.sparkContext
    assert sc._jvm.org.apache.hadoop.util.VersionInfo.getVersion() == "3.5.0"
    assert sc._jsc.hadoopConfiguration().get("fs.defaultFS") == "file:///"        # Hadoop 설정 파일이 없으니 기본은 로컬
    df = spark.read.parquet(f"{NN_RPC}{workdir}/arrow.parquet")                   # pyarrow 가 쓴 파일을 그대로
    assert df.count() == N and df.columns == ["id", "category", "value", "note"]
    assert df.groupBy("category").count().count() == 5
    # 쓰기: 소유자는 HADOOP_USER_NAME, 복제는 spark.hadoop.dfs.replication=1 (클라이언트 설정이 이긴다)
    out = f"{workdir}/spark-out"
    df.repartition(2).write.parquet(f"{NN_RPC}{out}")
    files = fs.ls(out, detail=True)
    names = sorted(f["name"].rsplit("/", 1)[-1] for f in files)
    assert names[0] == "_SUCCESS" and len(names) == 3 and all(n.endswith(".snappy.parquet") for n in names[1:])
    part = next(f for f in files if f["name"].endswith(".parquet"))
    assert part["owner"] == "hadoop" and part["replication"] == 1
    # pyarrow 가 Spark 출력을 그대로 읽는다 (_SUCCESS 는 무시)
    t = pq.read_table(out, filesystem=pafs.PyFileSystem(pafs.FSSpecHandler(fs)), ignore_prefixes=["_", "."])
    assert t.num_rows == N


def test_os_user_is_sent_as_is_under_simple_auth(workdir):
    """HADOOP_USER_NAME 없이 Spark/Hadoop 클라이언트를 돌리면 OS 유저 이름으로 NameNode 에 가서 권한이 막힌다. (새 JVM 이 필요해 subprocess)"""
    import subprocess, sys, getpass
    code = f"""
from pyspark.sql import SparkSession
s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
try:
    s.range(1).write.parquet("{NN_RPC}{workdir}/as-os-user")
except Exception as e:
    print("ERR", [l for l in str(e).splitlines() if "Permission denied" in l][:1])
s.stop()
"""
    env = {k: v for k, v in os.environ.items() if k != "HADOOP_USER_NAME"}
    p = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env, timeout=600)
    assert f"AccessControlException: Permission denied: user={getpass.getuser()}, access=WRITE" in p.stdout, p.stdout + p.stderr[-2000:]


def test_column_pruning_reads_fewer_bytes_from_datanodes(spark, workdir):
    wide = spark.range(0, 300_000).selectExpr("id", *[f"cast(rand(1) * 1000000 as long) as c{i}" for i in range(20)])
    out = f"{NN_RPC}{workdir}/wide"
    wide.coalesce(1).write.parquet(out)
    before = dn_bytes_read()
    assert spark.read.parquet(out).selectExpr("sum(c0)").collect()[0][0] > 0
    one = dn_bytes_read() - before
    before = dn_bytes_read()
    assert spark.read.parquet(out).selectExpr("sum(c0 + c1 + c2 + c3 + c4 + c5 + c6 + c7 + c8 + c9 + c10 + c11 + c12 + c13 + c14 + c15 + c16 + c17 + c18 + c19 + id)").collect()[0][0] > 0
    all_cols = dn_bytes_read() - before
    assert 0 < one < all_cols / 5                            # 열 1 개는 21 개를 다 읽는 것의 1/5 미만
    # 실행 계획에도 읽는 열이 보인다
    plan = spark.read.parquet(out).selectExpr("sum(c0)")._jdf.queryExecution().executedPlan().toString()
    assert "ReadSchema: struct<c0:bigint>" in plan
