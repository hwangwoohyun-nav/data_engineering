"""notes/14-s3-iceberg.md 의 증거. s3() 테이블 함수(스키마 추론, glob, 가상 열, Parquet 푸시다운, 쓰기 규칙), S3 엔진, file()/url(), pyiceberg 가 쓴 Iceberg 테이블을 iceberg()/REST 카탈로그 DB 로 읽고 쓰기. RustFS/Iceberg REST 가 없으면 skip."""
import io
import time
import uuid

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import S3_ACCESS_KEY, S3_ENDPOINT, S3_ENDPOINT_INTERNAL, S3_SECRET_KEY, cmd, docker_exec, q, q1, run

S = {"async_insert": 0}
CRED = f"'{S3_ACCESS_KEY}', '{S3_SECRET_KEY}'"
REST_URL = "http://127.0.0.1:18184"


def err_code(fn):
    with pytest.raises(DatabaseError) as err:
        fn()
    return int(str(err.value).split("Code: ")[1].split(".")[0])


@pytest.fixture(scope="module")
def s3():
    boto3 = pytest.importorskip("boto3")
    client = boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id=S3_ACCESS_KEY, aws_secret_access_key=S3_SECRET_KEY, region_name="us-east-1")
    try:
        names = [b["Name"] for b in client.list_buckets()["Buckets"]]
    except Exception as e:                                   # noqa: BLE001
        pytest.skip(f"RustFS 없음: {e}")
    for b in ["learn", "warehouse"]:
        if b not in names:
            client.create_bucket(Bucket=b)
    return client


@pytest.fixture(scope="module")
def prefix(s3):
    """이 모듈 전용 S3 접두사. 끝나면 지운다."""
    p = f"learn-14-{uuid.uuid4().hex[:8]}"
    yield p
    objs = s3.list_objects_v2(Bucket="learn", Prefix=p + "/").get("Contents", [])
    if objs:
        s3.delete_objects(Bucket="learn", Delete={"Objects": [{"Key": o["Key"]} for o in objs]})


@pytest.fixture(scope="module")
def url(prefix):
    return f"{S3_ENDPOINT_INTERNAL}/learn/{prefix}"


@pytest.fixture(scope="module")
def files(s3, prefix):
    s3.put_object(Bucket="learn", Key=f"{prefix}/csv/a.csv", Body=b"id,name,amount\n1,aa,10\n2,bb,20\n")
    s3.put_object(Bucket="learn", Key=f"{prefix}/csv/b.csv", Body=b"id,name,amount\n3,cc,30\n")
    tbl = pa.table({"id": pa.array(range(100000), pa.int64()), "grp": pa.array([i % 10 for i in range(100000)], pa.int32()), "v": pa.array([i * 0.5 for i in range(100000)])})
    buf = io.BytesIO()
    pq.write_table(tbl, buf, row_group_size=10000)                                                      # 10개 row group
    s3.put_object(Bucket="learn", Key=f"{prefix}/pq/data.parquet", Body=buf.getvalue())


def test_s3_function_infers_schema_and_exposes_virtual_columns(ch, url, files):
    assert [(r[0], r[1]) for r in q(ch, f"DESCRIBE s3('{url}/csv/*.csv', {CRED})")] == [("id", "Nullable(Int64)"), ("name", "Nullable(String)"), ("amount", "Nullable(Int64)")]   # 확장자로 포맷, 헤더와 값으로 타입
    assert q(ch, f"SELECT id, name, _file, _size FROM s3('{url}/csv/*.csv', {CRED}) ORDER BY id") == [(1, "aa", "a.csv", 31), (2, "bb", "a.csv", 31), (3, "cc", "b.csv", 23)]
    assert q(ch, f"SELECT * FROM s3('{url}/csv/a.csv', {CRED}, 'CSVWithNames', 'id UInt32, name String, amount UInt16') ORDER BY id") == [(1, "aa", 10), (2, "bb", 20)]   # 포맷/구조 명시
    assert q(ch, f"SELECT _file, count() FROM s3('{url}/csv/{{a,b}}.csv', {CRED}) GROUP BY _file ORDER BY _file") == [("a.csv", 2), ("b.csv", 1)]
    assert q1(ch, f"SELECT count() FROM s3('{url}/**/*.parquet', {CRED})") == 100000
    assert q(ch, "SELECT format, number_of_rows FROM system.schema_inference_cache WHERE source LIKE {p:String} ORDER BY format", {"p": f"%{url.split('//')[1]}/csv/a.csv%"}) == [("CSV", 2), ("CSVWithNames", 2)]   # 파일별 추론 결과(스키마/행 수) 캐시


def test_parquet_filter_pushdown_skips_row_groups(ch, url, files):
    sql = f"SELECT count() FROM s3('{url}/pq/data.parquet', {CRED}) WHERE id BETWEEN 5000 AND 5100"
    pushed = run(ch, sql).summary
    full = run(ch, sql, input_format_parquet_filter_push_down=0).summary
    assert int(pushed["read_rows"]) == 10000 and int(full["read_rows"]) == 100000                      # row group(1만 행) 의 min/max 로 1/10 만 읽는다
    assert int(pushed["read_bytes"]) * 5 < int(full["read_bytes"])
    assert int(run(ch, f"SELECT count() FROM s3('{url}/pq/data.parquet', {CRED})").summary["read_bytes"]) < 1000   # count 는 메타데이터로
    assert q1(ch, "SELECT value FROM system.settings WHERE name = 'input_format_parquet_use_native_reader_v3'") == "1"


def test_insert_into_s3_function_refuses_overwrite_by_default(ch, s3, prefix, url):
    cmd(ch, f"INSERT INTO FUNCTION s3('{url}/out/ev.parquet', {CRED}, 'Parquet') SELECT number AS id, number % 7 AS grp FROM numbers(1000)", **S)
    assert q(ch, f"SELECT count(), sum(grp) FROM s3('{url}/out/ev.parquet', {CRED})") == [(1000, 2997)]
    assert err_code(lambda: cmd(ch, f"INSERT INTO FUNCTION s3('{url}/out/ev.parquet', {CRED}, 'Parquet') SELECT 1 AS id, 1 AS grp", **S)) == 36   # 이미 있으면 거부
    cmd(ch, f"INSERT INTO FUNCTION s3('{url}/out/ev.parquet', {CRED}, 'Parquet') SELECT 1 AS id, 1 AS grp", s3_truncate_on_insert=1, **S)
    assert q1(ch, f"SELECT count() FROM s3('{url}/out/ev.parquet', {CRED})") == 1
    cmd(ch, f"INSERT INTO FUNCTION s3('{url}/part/{{_partition_id}}/data.parquet', {CRED}, 'Parquet') PARTITION BY grp SELECT number AS id, number % 3 AS grp FROM numbers(30)", **S)
    assert sorted(o["Key"] for o in s3.list_objects_v2(Bucket="learn", Prefix=f"{prefix}/part/")["Contents"]) == [f"{prefix}/part/{i}/data.parquet" for i in range(3)]   # PARTITION BY 로 파일 나누기


def test_s3_engine_table_is_append_only_files(ch, s3, prefix, url):
    cmd(ch, f"CREATE TABLE s3glob (id UInt64, grp UInt8) ENGINE = S3('{url}/eng/*.parquet', {CRED}, 'Parquet')")
    assert q1(ch, "SELECT count() FROM s3glob") == 0
    assert err_code(lambda: cmd(ch, "INSERT INTO s3glob SELECT number, number % 2 FROM numbers(10)", **S)) == 291      # glob 경로 테이블은 읽기 전용
    cmd(ch, f"CREATE TABLE s3one (id UInt64, grp UInt8) ENGINE = S3('{url}/eng/data.parquet', {CRED}, 'Parquet')")
    cmd(ch, "INSERT INTO s3one SELECT number, number % 2 FROM numbers(10)", **S)
    assert err_code(lambda: cmd(ch, "INSERT INTO s3one SELECT number, number % 2 FROM numbers(10)", **S)) == 36
    cmd(ch, "INSERT INTO s3one SELECT number, number % 2 FROM numbers(10)", s3_create_new_file_on_insert=1, **S)
    assert sorted(o["Key"].rsplit("/", 1)[1] for o in s3.list_objects_v2(Bucket="learn", Prefix=f"{prefix}/eng/")["Contents"]) == ["data.1.parquet", "data.parquet"]   # 새 파일에 번호
    assert q1(ch, "SELECT count() FROM s3one") == 20 and q1(ch, "SELECT count() FROM s3glob") == 20          # glob 테이블은 새 파일도 바로 본다
    assert err_code(lambda: cmd(ch, "ALTER TABLE s3one DELETE WHERE id = 1")) == 48                            # mutation 불가


def test_file_and_url_functions(ch, url):
    assert q1(ch, "SELECT value FROM system.server_settings WHERE name = 'user_files_path'") == "/learn-data/"
    docker_exec("sh", "-c", "printf 'x,y\\n1,2\\n' > /learn-data/learn14.csv")
    assert q(ch, "SELECT * FROM file('learn14.csv')") == [(1, 2)]
    assert err_code(lambda: q(ch, "SELECT * FROM file('../etc/passwd', 'LineAsString') LIMIT 1")) == 291       # user_files_path 밖은 금지
    assert q1(ch, f"SELECT JSONHas(line, 'endpoints') FROM url('http://iceberg-rest:8181/v1/config', 'LineAsString') AS t(line)") in (0, 1)   # 임의 HTTP 도 테이블처럼
    assert err_code(lambda: q(ch, f"SELECT count() FROM url('{url}/csv/a.csv', 'CSVWithNames')")) == 86          # url() 은 S3 서명을 모른다 → 403


@pytest.fixture(scope="module")
def iceberg(s3):
    """pyiceberg 가 REST 카탈로그에 만든 테이블. 끝나면 테이블과 네임스페이스를 지운다."""
    try:
        requests.get(f"{REST_URL}/v1/config", timeout=3).raise_for_status()
    except Exception as e:                                   # noqa: BLE001
        pytest.skip(f"Iceberg REST 없음: {e}")
    from pyiceberg.catalog.rest import RestCatalog
    cat = RestCatalog("learn", uri=REST_URL, **{"s3.endpoint": S3_ENDPOINT, "s3.access-key-id": S3_ACCESS_KEY, "s3.secret-access-key": S3_SECRET_KEY, "s3.region": "us-east-1", "s3.path-style-access": "true"})
    ns = f"learn14_{uuid.uuid4().hex[:8]}"
    cat.create_namespace(ns)
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("grp", pa.string()), pa.field("v", pa.float64())])
    tbl = cat.create_table(f"{ns}.events", schema=schema)
    tbl.append(pa.table({"id": pa.array([1, 2, 3], pa.int64()), "grp": ["a", "b", "a"], "v": [1.0, 2.0, 3.0]}, schema=schema))
    first_snapshot = tbl.current_snapshot().snapshot_id
    tbl.append(pa.table({"id": pa.array([4, 5], pa.int64()), "grp": ["b", "c"], "v": [4.0, 5.0]}, schema=schema))
    yield {"catalog": cat, "ns": ns, "table": tbl, "first_snapshot": first_snapshot, "location": tbl.location().replace("s3://", f"{S3_ENDPOINT_INTERNAL}/")}
    for ident in cat.list_tables(ns):
        cat.drop_table(ident)
    cat.drop_namespace(ns)


def test_iceberg_function_reads_snapshot_and_time_travels(ch, iceberg):
    loc = iceberg["location"]
    assert q(ch, f"SELECT * FROM iceberg('{loc}', {CRED}) ORDER BY id") == [(1, "a", 1.0), (2, "b", 2.0), (3, "a", 3.0), (4, "b", 4.0), (5, "c", 5.0)]
    assert [(r[0], r[1]) for r in q(ch, f"DESCRIBE iceberg('{loc}', {CRED})")] == [("id", "Int64"), ("grp", "Nullable(String)"), ("v", "Nullable(Float64)")]   # required → non-Nullable
    assert q1(ch, f"SELECT count() FROM iceberg('{loc}', {CRED})", iceberg_snapshot_id=iceberg["first_snapshot"]) == 3                       # 스냅샷 시간 여행
    assert q1(ch, f"SELECT count() FROM iceberg('{loc}', {CRED})", iceberg_timestamp_ms=int(time.time() * 1000)) == 5
    assert q1(ch, f"SELECT _file FROM iceberg('{loc}', {CRED}) LIMIT 1").endswith(".parquet")


def test_iceberg_schema_evolution_and_deletes_are_visible(ch, iceberg):
    from pyiceberg.types import StringType
    loc, tbl = iceberg["location"], iceberg["table"]
    with tbl.update_schema() as u:
        u.add_column("note", StringType())
    tbl = iceberg["catalog"].load_table(f"{iceberg['ns']}.events")
    tbl.append(pa.table({"id": pa.array([6], pa.int64()), "grp": ["c"], "v": [6.0], "note": ["new"]}, schema=tbl.schema().as_arrow()))
    assert q(ch, f"SELECT id, note FROM iceberg('{loc}', {CRED}) WHERE id >= 5 ORDER BY id") == [(5, None), (6, "new")]   # 옛 파일엔 없는 열 → NULL
    tbl.delete("id = 2")
    assert [r[0] for r in q(ch, f"SELECT id FROM iceberg('{loc}', {CRED}) ORDER BY id")] == [1, 3, 4, 5, 6]
    assert [s.summary.operation.value for s in tbl.snapshots()][-2:] == ["append", "overwrite"]


def test_rest_catalog_database_lists_reads_and_writes(ch, iceberg):
    ns = iceberg["ns"]
    cmd(ch, f"CREATE DATABASE ice_{ns} ENGINE = DataLakeCatalog('http://iceberg-rest:8181') SETTINGS catalog_type = 'rest', warehouse = 'warehouse', storage_endpoint = '{S3_ENDPOINT_INTERNAL}/warehouse', aws_access_key_id = '{S3_ACCESS_KEY}', aws_secret_access_key = '{S3_SECRET_KEY}'")
    try:
        assert q(ch, f"SHOW TABLES FROM ice_{ns}") == [(f"{ns}.events",)]                                   # 네임스페이스.테이블 이 한 이름
        assert "ENGINE = Iceberg('http://rustfs:9000/warehouse/" in q1(ch, f"SHOW CREATE TABLE ice_{ns}.`{ns}.events`")
        assert q1(ch, f"SELECT count() FROM ice_{ns}.`{ns}.events`") == 5
        assert [r[0] for r in q(ch, f"SELECT operation FROM system.iceberg_history WHERE database = 'ice_{ns}' ORDER BY made_current_at")] == ["APPEND", "APPEND", "APPEND", "OVERWRITE"]
        assert err_code(lambda: cmd(ch, f"INSERT INTO ice_{ns}.`{ns}.events` (id, grp, v, note) VALUES (7, 'd', 7.0, 'ch')", **S)) == 344   # 쓰기는 beta 플래그
        cmd(ch, f"INSERT INTO ice_{ns}.`{ns}.events` (id, grp, v, note) VALUES (7, 'd', 7.0, 'ch')", allow_insert_into_iceberg=1, **S)
        tbl = iceberg["catalog"].load_table(f"{ns}.events")
        assert tbl.scan().to_arrow().num_rows == 6 and tbl.current_snapshot().summary.operation.value == "append"   # pyiceberg 가 ClickHouse 의 커밋을 본다
        cmd(ch, f"CREATE TABLE ice_{ns}.`{ns}.from_ch` (id Int64, s String) ENGINE = IcebergS3")
        cmd(ch, f"INSERT INTO ice_{ns}.`{ns}.from_ch` VALUES (1, 'x')", allow_insert_into_iceberg=1, **S)
        assert iceberg["catalog"].load_table(f"{ns}.from_ch").scan().to_arrow().to_pylist() == [{"id": 1, "s": "x"}]   # ClickHouse 가 만든 테이블도 카탈로그에
        cmd(ch, f"DROP TABLE ice_{ns}.`{ns}.from_ch`")
        assert iceberg["catalog"].list_tables(ns) == [(ns, "events")]
    finally:
        cmd(ch, f"DROP DATABASE ice_{ns}")
