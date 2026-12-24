"""notes/04-files-s3.md 의 증거. RustFS(S3 호환) 에 둔 parquet/csv 를 FILES() 로 바로 읽고, 테이블로 적재하고, 다시 파일로 내린다."""
import io
import uuid

import pyarrow as pa
import pyarrow.parquet as pq
import pymysql
import pytest

from conftest import S3_ENDPOINT_INTERNAL, props_sql, rows, s3_client, s3_props, scalar, sql, wait_for

BUCKET = "learn-sr"


@pytest.fixture(scope="module")
def s3():
    c = s3_client()
    if BUCKET not in [b["Name"] for b in c.list_buckets()["Buckets"]]:
        c.create_bucket(Bucket=BUCKET)
    return c


@pytest.fixture(scope="module")
def prefix(s3):
    """이 모듈만 쓰는 S3 prefix. 끝나면 지운다."""
    p = f"t04-{uuid.uuid4().hex[:6]}"
    yield p
    objs = s3.list_objects_v2(Bucket=BUCKET, Prefix=p).get("Contents", [])
    if objs:
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": [{"Key": o["Key"]} for o in objs]})


def put_parquet(s3, key, table: pa.Table):
    buf = io.BytesIO()
    pq.write_table(table, buf)
    s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue())


def files(path, fmt="parquet", **extra):
    return f'FILES("path" = "s3://{BUCKET}/{path}", "format" = "{fmt}", {props_sql({**s3_props(), **extra})})'


def test_select_from_parquet_without_a_table(conn, s3, prefix):
    t = pa.table({"id": pa.array([1, 2, 3], pa.int64()), "name": ["a", "b", "c"], "score": pa.array([1.5, 2.5, 3.5], pa.float64())})
    put_parquet(s3, f"{prefix}/p/part-0.parquet", t)
    put_parquet(s3, f"{prefix}/p/part-1.parquet", pa.table({"id": pa.array([4], pa.int64()), "name": ["d"], "score": pa.array([4.5], pa.float64())}))
    got = rows(conn, f"SELECT * FROM {files(prefix + '/p/*.parquet')} ORDER BY id")
    assert got == [{"id": 1, "name": "a", "score": 1.5}, {"id": 2, "name": "b", "score": 2.5}, {"id": 3, "name": "c", "score": 3.5}, {"id": 4, "name": "d", "score": 4.5}]
    desc = rows(conn, f"DESC {files(prefix + '/p/*.parquet')}")
    assert [(d["Field"], d["Type"]) for d in desc] == [("id", "bigint"), ("name", "varchar(1048576)"), ("score", "double")]   # parquet 스키마에서 추론


def test_list_files_only(conn, s3, prefix):
    got = rows(conn, f"SELECT PATH, SIZE FROM FILES(\"path\" = \"s3://{BUCKET}/{prefix}/p/*.parquet\", \"list_files_only\" = \"true\", {props_sql(s3_props())}) ORDER BY PATH")
    assert [g["PATH"] for g in got] == [f"s3://{BUCKET}/{prefix}/p/part-0.parquet", f"s3://{BUCKET}/{prefix}/p/part-1.parquet"]
    assert all(g["SIZE"] > 0 for g in got)


def test_csv_columns_are_positional_unless_header_is_used(conn, s3, prefix):
    s3.put_object(Bucket=BUCKET, Key=f"{prefix}/c/a.csv", Body=b"id,name,score\n10,x,0.5\n11,y,1.5\n")
    got = rows(conn, f"SELECT * FROM {files(prefix + '/c/a.csv', 'csv', **{'csv.column_separator': ',', 'csv.skip_header': '1'})} ORDER BY 1")
    assert got == [{"$1": 10, "$2": "x", "$3": 0.5}, {"$1": 11, "$2": "y", "$3": 1.5}]           # 열 이름은 $1.. , 타입은 샘플로 추측
    desc = rows(conn, f"DESC {files(prefix + '/c/a.csv', 'csv', **{'csv.column_separator': ',', 'csv.skip_header': '1'})}")
    assert [(d["Field"], d["Type"]) for d in desc] == [("$1", "bigint"), ("$2", "varchar(1048576)"), ("$3", "double")]
    nodetect = rows(conn, f"DESC {files(prefix + '/c/a.csv', 'csv', **{'csv.column_separator': ',', 'csv.skip_header': '1', 'auto_detect_types': 'false'})}")
    assert {d["Type"] for d in nodetect} == {"varchar(1048576)"}


def test_columns_from_path(conn, s3, prefix):
    put_parquet(s3, f"{prefix}/h/dt=2026-01-01/x.parquet", pa.table({"id": pa.array([1], pa.int64())}))
    put_parquet(s3, f"{prefix}/h/dt=2026-01-02/x.parquet", pa.table({"id": pa.array([2], pa.int64())}))
    got = rows(conn, f"SELECT id, dt FROM {files(prefix + '/h/*/*.parquet', columns_from_path='dt')} ORDER BY id")
    assert got == [{"id": 1, "dt": "2026-01-01"}, {"id": 2, "dt": "2026-01-02"}]                   # Hive 식 경로에서 열을 뽑는다 (문자열)


def test_insert_from_files_and_ctas(conn, db, s3, prefix):
    sql(conn, "CREATE TABLE loaded (id BIGINT NOT NULL, name VARCHAR(10), score DOUBLE) PRIMARY KEY(id) DISTRIBUTED BY HASH(id)")
    sql(conn, f"INSERT INTO loaded SELECT * FROM {files(prefix + '/p/*.parquet')}")
    assert scalar(conn, "SELECT count(*) FROM loaded") == 4
    sql(conn, f"CREATE TABLE ctas AS SELECT * FROM {files(prefix + '/p/*.parquet')}")
    ddl = sql(conn, "SHOW CREATE TABLE ctas")[0][1]
    assert "`id` bigint(20) NULL" in ddl and "`name` varchar(1048576) NULL" in ddl
    assert "`score` decimal(38, 9) NULL" in ddl                          # CTAS 는 FLOAT/DOUBLE 을 DECIMAL(38,9) 로 바꾼다
    assert "DUPLICATE KEY(`id`, `name`)" in ddl and "DISTRIBUTED BY RANDOM" in ddl   # 키 기본 규칙(00장) 그대로
    # CTAS 는 열 이름/키/분산만 정할 수 있고 열 타입은 못 준다. 타입을 지키려면 CREATE TABLE + INSERT SELECT (위의 loaded)
    sql(conn, f"CREATE TABLE ctas2 PRIMARY KEY(id) DISTRIBUTED BY HASH(id) AS SELECT id, name, score FROM {files(prefix + '/p/*.parquet')}")
    ddl2 = sql(conn, "SHOW CREATE TABLE ctas2")[0][1]
    assert "PRIMARY KEY(`id`)" in ddl2 and "`id` bigint(20) NOT NULL" in ddl2 and "`score` decimal(38, 9) NULL" in ddl2
    assert scalar(conn, "SELECT count(*) FROM ctas") == 4
    ins = rows(conn, "SELECT TYPE, STATE FROM information_schema.loads WHERE DB_NAME = %s AND TABLE_NAME = 'loaded'", (db,))
    assert ins == [{"TYPE": "INSERT", "STATE": "FINISHED"}]


def test_unload_with_insert_into_files(conn, db, s3, prefix):
    sql(conn, f"INSERT INTO FILES(\"path\" = \"s3://{BUCKET}/{prefix}/out/\", \"format\" = \"parquet\", \"compression\" = \"zstd\", \"single\" = \"true\", {props_sql(s3_props())}) SELECT * FROM loaded ORDER BY id")
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix=f"{prefix}/out/")["Contents"]]
    assert len(keys) == 1 and keys[0].endswith(".parquet")
    body = s3.get_object(Bucket=BUCKET, Key=keys[0])["Body"].read()
    t = pq.read_table(io.BytesIO(body))
    assert t.schema.field("id").type == pa.int64() and t.num_rows == 4
    assert t.column("name").to_pylist() == ["a", "b", "c", "d"]
    assert pq.ParquetFile(io.BytesIO(body)).metadata.row_group(0).column(0).compression == "ZSTD"
    # 왕복: 내린 파일을 다시 FILES() 로 읽으면 같다
    assert scalar(conn, f"SELECT count(*) FROM {files(prefix + '/out/*.parquet')}") == 4


def test_broker_load_is_async(conn, db, s3, prefix):
    label = f"bl_{uuid.uuid4().hex[:6]}"
    sql(conn, f"""LOAD LABEL {db}.{label}
                  (DATA INFILE("s3://{BUCKET}/{prefix}/p/*.parquet") INTO TABLE loaded FORMAT AS "parquet")
                  WITH BROKER ({props_sql(s3_props())})""")
    job = wait_for(lambda: next((r for r in rows(conn, f"SHOW LOAD FROM {db} WHERE LABEL = '{label}'") if r["State"] in ("FINISHED", "CANCELLED")), None),
                   timeout=120, what="broker load 완료")
    assert job["State"] == "FINISHED" and job["Type"] == "BROKER", job["ErrorMsg"]
    assert scalar(conn, "SELECT count(*) FROM loaded") == 4                   # PK 테이블이라 같은 id 는 덮어써 4행 그대로


def test_wrong_credentials_fail(conn, prefix):
    props = {**s3_props(), "aws.s3.secret_key": "wrong-secret"}
    with pytest.raises(pymysql.err.ProgrammingError):
        sql(conn, f'SELECT * FROM FILES("path" = "s3://{BUCKET}/{prefix}/p/*.parquet", "format" = "parquet", {props_sql(props)})')
