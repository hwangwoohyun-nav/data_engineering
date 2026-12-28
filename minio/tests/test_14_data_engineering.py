"""notes/14-data-engineering.md 의 증거: pyarrow S3FileSystem(endpoint_override) 로 Parquet/hive 파티션 데이터셋 쓰기·읽기와 range 읽기 패턴,
DuckDB httpfs(CREATE SECRET, path style, glob/hive), Polars storage_options(aws_allow_http), pyiceberg SqlCatalog + S3 warehouse."""
import subprocess
import tempfile
import time

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest

from conftest import CONTAINER, PORT, ROOT_PASSWORD, ROOT_USER, endpoint, json_stream

TABLE = pa.table({"id": list(range(10)), "cat": ["a", "b"] * 5, "v": [float(i) for i in range(10)]})


@pytest.fixture(scope="module")
def bucket(make_bucket):
    return make_bucket("de")


@pytest.fixture(scope="module")
def fs(server):
    # 엔드포인트/경로 스타일/리전만 맞추면 AWS 와 같은 클라이언트가 그대로 붙는다
    return pafs.S3FileSystem(access_key=ROOT_USER, secret_key=ROOT_PASSWORD, endpoint_override=endpoint(), scheme="http", region="us-east-1")


def test_pyarrow_parquet_and_hive_dataset(fs, b3, bucket):
    pq.write_table(TABLE, f"{bucket}/single.parquet", filesystem=fs)
    ds.write_dataset(TABLE, f"{bucket}/part", format="parquet", filesystem=fs,
                     partitioning=ds.partitioning(pa.schema([("cat", pa.string())]), flavor="hive"), existing_data_behavior="overwrite_or_ignore")
    # write_dataset 은 디렉터리 마커 객체(`part/`, `part/cat=a/`) 도 만든다
    assert [o["Key"] for o in b3.list_objects_v2(Bucket=bucket)["Contents"]] == ["part/", "part/cat=a/", "part/cat=a/part-0.parquet", "part/cat=b/", "part/cat=b/part-0.parquet", "single.parquet"]
    assert pq.read_table(f"{bucket}/single.parquet", filesystem=fs).equals(TABLE)
    assert ds.dataset(f"{bucket}/part", filesystem=fs, partitioning="hive").to_table().num_rows == 10
    assert fs.get_file_info(f"{bucket}/single.parquet").size == b3.head_object(Bucket=bucket, Key="single.parquet")["ContentLength"]


def test_parquet_read_is_head_plus_range_gets(fs, bucket):
    """Parquet 읽기는 푸터(끝 부분) 와 필요한 컬럼 청크만 Range GET(206) 으로 가져온다 — 객체 저장소에서 열 지향 포맷이 유리한 이유."""
    proc = subprocess.Popen(["docker", "exec", CONTAINER, "mc", "--json", "admin", "trace", "local", "--call", "s3"],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    try:
        time.sleep(2)
        pq.read_table(f"{bucket}/single.parquet", filesystem=fs, columns=["id"])
        time.sleep(2)
    finally:
        proc.terminate()
        out, _ = proc.communicate(timeout=10)
    calls = [(e["api"], e["statusCode"]) for e in json_stream(out) if e.get("path") == f"/{bucket}/single.parquet"]
    assert calls and set(calls) <= {("s3.HeadObject", 200), ("s3.GetObject", 206)} and ("s3.GetObject", 206) in calls
    assert ("s3.GetObject", 200) not in calls                                                      # 전체 다운로드는 없다


def test_duckdb_httpfs_secret(b3, bucket):
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"CREATE SECRET minio (TYPE s3, KEY_ID '{ROOT_USER}', SECRET '{ROOT_PASSWORD}', ENDPOINT '127.0.0.1:{PORT}', "
                f"URL_STYLE 'path', USE_SSL false, REGION 'us-east-1');")
    assert con.execute(f"SELECT count(*), sum(v) FROM read_parquet('s3://{bucket}/single.parquet')").fetchall() == [(10, 45.0)]
    assert con.execute(f"SELECT cat, count(*) FROM read_parquet('s3://{bucket}/part/**/*.parquet', hive_partitioning=true) GROUP BY cat ORDER BY cat").fetchall() == [("a", 5), ("b", 5)]
    con.execute(f"COPY (SELECT * FROM range(100) t(i)) TO 's3://{bucket}/from_duck.parquet' (FORMAT parquet)")      # 쓰기는 multipart 로
    assert b3.head_object(Bucket=bucket, Key="from_duck.parquet")["ContentLength"] > 0
    assert [r[0] for r in con.execute(f"SELECT file FROM glob('s3://{bucket}/**/*.parquet') ORDER BY file").fetchall()][0] == f"s3://{bucket}/from_duck.parquet"


def test_polars_storage_options(b3, bucket):
    so = {"aws_access_key_id": ROOT_USER, "aws_secret_access_key": ROOT_PASSWORD, "aws_endpoint_url": endpoint(), "aws_region": "us-east-1",
          "aws_allow_http": "true"}                                                                # http 엔드포인트는 명시적으로 허용해야 한다
    assert pl.scan_parquet(f"s3://{bucket}/single.parquet", storage_options=so).filter(pl.col("v") > 5).collect().shape == (4, 3)
    hive = pl.scan_parquet(f"s3://{bucket}/part/**/*.parquet", storage_options=so, hive_partitioning=True).group_by("cat").len().sort("cat").collect()
    assert hive.to_dicts() == [{"cat": "a", "len": 5}, {"cat": "b", "len": 5}]
    pl.DataFrame({"x": [1, 2, 3]}).write_parquet(f"s3://{bucket}/from_polars.parquet", storage_options=so)
    assert pl.read_parquet(f"s3://{bucket}/from_polars.parquet", storage_options=so)["x"].to_list() == [1, 2, 3]


def test_pyiceberg_table_on_minio_warehouse(b3, bucket):
    from pyiceberg.catalog.sql import SqlCatalog
    tmp = tempfile.mkdtemp()
    catalog = SqlCatalog("learn", uri=f"sqlite:///{tmp}/catalog.db", warehouse=f"s3://{bucket}/warehouse",
                         **{"s3.endpoint": endpoint(), "s3.access-key-id": ROOT_USER, "s3.secret-access-key": ROOT_PASSWORD,
                            "s3.region": "us-east-1", "s3.path-style-access": "true"})
    catalog.create_namespace("db")
    tbl = catalog.create_table("db.events", schema=TABLE.schema)
    tbl.append(TABLE)
    assert tbl.scan().to_arrow().num_rows == 10
    keys = [o["Key"] for o in b3.list_objects_v2(Bucket=bucket, Prefix="warehouse/db/events/")["Contents"]]
    # 데이터 파일 + 메타데이터(JSON 2개: 생성/append, manifest list(snap-*.avro), manifest(*-m0.avro)) 가 전부 객체로 놓인다
    assert len([k for k in keys if "/data/" in k and k.endswith(".parquet")]) == 1
    assert len([k for k in keys if k.endswith(".metadata.json")]) == 2 and any("/snap-" in k for k in keys) and any(k.endswith("-m0.avro") for k in keys)
    assert tbl.metadata_location.startswith(f"s3://{bucket}/warehouse/db/events/metadata/00001-")
