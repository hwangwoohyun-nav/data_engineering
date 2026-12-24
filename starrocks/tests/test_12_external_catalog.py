"""notes/12-external-catalog.md 의 증거. Iceberg REST 카탈로그 + RustFS 를 외부 카탈로그로 붙여 읽고 쓰기, 메타데이터 캐시의 staleness, 메타데이터 테이블, 시간 여행, DML."""
import time
import uuid

import pytest

from conftest import S3_ENDPOINT, env_file, rows, s3_client, scalar, sql, wait_for

REST_HOST = "http://127.0.0.1:18182"        # 호스트에서 (pyiceberg)
REST_IN_DOCKER = "http://iceberg-rest:8181"  # StarRocks 컨테이너에서
S3_IN_DOCKER = "http://rustfs:9000"


@pytest.fixture(scope="module")
def pyiceberg_catalog():
    pytest.importorskip("pyiceberg")
    import requests
    from pyiceberg.catalog import load_catalog
    env = env_file()
    s3 = s3_client()                                                     # .env/RustFS 없으면 skip
    try:
        requests.get(f"{REST_HOST}/v1/config", timeout=3).raise_for_status()
    except Exception as e:
        pytest.skip(f"Iceberg REST 카탈로그 없음 ({REST_HOST}): {e}")
    if "warehouse" not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket="warehouse")                             # REST 서버의 CATALOG_WAREHOUSE=s3://warehouse/
    return load_catalog("rest", **{"uri": REST_HOST, "s3.endpoint": S3_ENDPOINT, "s3.access-key-id": env["LEARN_S3_ACCESS_KEY"],
                                   "s3.secret-access-key": env["LEARN_S3_SECRET_KEY"], "s3.region": "us-east-1"})


@pytest.fixture(scope="module")
def ice(conn, pyiceberg_catalog):
    """StarRocks 외부 카탈로그 이름. 모듈이 끝나면 지운다."""
    env = env_file()
    name = f"ice_{uuid.uuid4().hex[:6]}"
    sql(conn, f"""CREATE EXTERNAL CATALOG {name} PROPERTIES (
        "type" = "iceberg", "iceberg.catalog.type" = "rest", "iceberg.catalog.uri" = "{REST_IN_DOCKER}", "iceberg.catalog.warehouse" = "s3://warehouse/",
        "aws.s3.endpoint" = "{S3_IN_DOCKER}", "aws.s3.access_key" = "{env['LEARN_S3_ACCESS_KEY']}", "aws.s3.secret_key" = "{env['LEARN_S3_SECRET_KEY']}",
        "aws.s3.region" = "us-east-1", "aws.s3.enable_path_style_access" = "true")""")
    yield name
    sql(conn, f"DROP CATALOG {name}")


@pytest.fixture(scope="module")
def ns(pyiceberg_catalog):
    name = f"learn_{uuid.uuid4().hex[:6]}"
    pyiceberg_catalog.create_namespace(name)
    yield name
    for t in pyiceberg_catalog.list_tables(name):
        pyiceberg_catalog.drop_table(t)
    pyiceberg_catalog.drop_namespace(name)


@pytest.fixture(scope="module")
def users(pyiceberg_catalog, ns):
    """pyiceberg 가 만든 테이블. (schema, table) 을 돌려준다."""
    import pyarrow as pa
    schema = pa.schema([pa.field("id", pa.int32(), nullable=False), pa.field("name", pa.string()), pa.field("score", pa.float64())])
    t = pyiceberg_catalog.create_table(f"{ns}.users", schema=schema)
    t.append(pa.table({"id": pa.array([1, 2], pa.int32()), "name": ["ann", "bob"], "score": [1.5, 2.5]}, schema=schema))
    return schema, t


def append(users, *recs):
    import pyarrow as pa
    schema, t = users
    t.append(pa.table({"id": pa.array([r[0] for r in recs], pa.int32()), "name": [r[1] for r in recs], "score": [r[2] for r in recs]}, schema=schema))


def test_external_catalog_exposes_pyiceberg_tables_without_copying(conn, ice, ns, users, pyiceberg_catalog):
    cats = {r["Catalog"]: r["Type"] for r in rows(conn, "SHOW CATALOGS")}
    assert cats["default_catalog"] == "Internal" and cats[ice] == "Iceberg"
    assert ns in [r["Database"] for r in rows(conn, f"SHOW DATABASES FROM {ice}")]                 # Iceberg namespace = StarRocks database
    assert rows(conn, f"SELECT * FROM {ice}.{ns}.users ORDER BY id") == [{"id": 1, "name": "ann", "score": 1.5}, {"id": 2, "name": "bob", "score": 2.5}]
    ddl = sql(conn, f"SHOW CREATE TABLE {ice}.{ns}.users")[0][1]
    assert "`id` int(11) NOT NULL" in ddl and "`name` varchar(1073741824)" in ddl                 # Iceberg string → 최대 길이 VARCHAR
    assert f'"location" = "s3://warehouse/{ns}/users"' in ddl and "DISTRIBUTED BY" not in ddl      # 데이터는 S3 그대로, 버킷/복제본 없음
    assert "`format-version` = `2`".replace("`", '"') in ddl


def test_pyiceberg_commits_are_stale_until_refresh(conn, ice, ns, users):
    assert scalar(conn, f"SELECT count(*) FROM {ice}.{ns}.users") == 2                              # 이 조회로 FE 가 테이블 메타데이터를 캐시한다
    append(users, (3, "cat", 3.5))
    assert scalar(conn, f"SELECT count(*) FROM {ice}.{ns}.users") == 2                              # 직후엔 캐시된 스냅샷을 읽는다 (stale)
    sql(conn, f"REFRESH EXTERNAL TABLE {ice}.{ns}.users")
    assert scalar(conn, f"SELECT count(*) FROM {ice}.{ns}.users") == 3
    append(users, (4, "dan", 4.5))
    t0 = time.monotonic()
    wait_for(lambda: scalar(conn, f"SELECT count(*) FROM {ice}.{ns}.users") == 4 or None, timeout=180, interval=2, what="백그라운드 메타데이터 갱신")
    assert time.monotonic() - t0 < 120                                                              # 최근 접근한 테이블은 FE 가 주기적으로 알아서 갱신 (수십 초)
    cfg = {r["Key"]: r["Value"] for r in rows(conn, "ADMIN SHOW FRONTEND CONFIG LIKE 'enable_background_refresh_connector_metadata'")}
    assert cfg == {"enable_background_refresh_connector_metadata": "true"}


def test_starrocks_writes_are_iceberg_snapshots(conn, ice, ns, users, pyiceberg_catalog):
    sql(conn, f"INSERT INTO {ice}.{ns}.users VALUES (5, 'eve', 5.5)")
    t = pyiceberg_catalog.load_table(f"{ns}.users")
    assert t.scan().to_arrow().num_rows == 5                                                        # pyiceberg 쪽에서 바로 보인다 (카탈로그가 진실)
    snaps = rows(conn, f"SELECT operation, summary FROM {ice}.{ns}.users$snapshots")
    assert [s["operation"] for s in snaps] == ["append"] * 4
    assert '"engine-name":"StarRocks"' in snaps[-1]["summary"] and "engine-name" not in snaps[0]["summary"]
    first = rows(conn, f"SELECT snapshot_id FROM {ice}.{ns}.users$history ORDER BY made_current_at LIMIT 1")[0]["snapshot_id"]
    assert scalar(conn, f"SELECT count(*) FROM {ice}.{ns}.users FOR VERSION AS OF {first}") == 2     # 시간 여행
    files = rows(conn, f"SELECT file_format, record_count FROM {ice}.{ns}.users$files")
    assert len(files) == 4 and {f["file_format"] for f in files} == {"PARQUET"}                      # append 마다 파일 하나


def test_join_with_internal_table_and_set_catalog(conn, db, ice, ns, users):
    sql(conn, "CREATE TABLE grp (id INT, grp VARCHAR(5)) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id)")
    sql(conn, "INSERT INTO grp VALUES (1, 'a'), (2, 'b')")
    assert rows(conn, f"SELECT u.name, g.grp FROM {ice}.{ns}.users u JOIN default_catalog.{db}.grp g ON u.id = g.id ORDER BY 1") == [
        {"name": "ann", "grp": "a"}, {"name": "bob", "grp": "b"}]
    assert scalar(conn, "SELECT catalog()") == "default_catalog"
    sql(conn, f"SET CATALOG {ice}")
    sql(conn, f"USE {ns}")
    try:
        assert scalar(conn, "SELECT catalog()") == ice and scalar(conn, "SELECT count(*) FROM users") == 5
    finally:
        sql(conn, "SET CATALOG default_catalog")
        sql(conn, f"USE {db}")


def test_ddl_and_dml_from_starrocks(conn, ice, ns, pyiceberg_catalog):
    sql(conn, f"CREATE TABLE {ice}.{ns}.events (id INT, v DOUBLE, dt DATE) PARTITION BY (dt)")       # 파티션 열은 맨 뒤에
    sql(conn, f"INSERT INTO {ice}.{ns}.events VALUES (1, 1.0, '2026-01-01'), (2, 2.0, '2026-01-02')")
    assert "PARTITION BY `dt`" in sql(conn, f"SHOW CREATE TABLE {ice}.{ns}.events")[0][1]
    parts = rows(conn, f"SELECT partition_value, record_count FROM {ice}.{ns}.events$partitions ORDER BY partition_value")
    assert parts == [{"partition_value": '{"dt":"2026-01-01"}', "record_count": 1}, {"partition_value": '{"dt":"2026-01-02"}', "record_count": 1}]
    t = pyiceberg_catalog.load_table(f"{ns}.events")
    assert str(t.spec()).strip().splitlines()[1].strip() == "1000: dt: identity(3)" and t.scan().to_arrow().num_rows == 2
    keys = [o["Key"] for o in s3_client().list_objects_v2(Bucket="warehouse", Prefix=f"{ns}/events/data/")["Contents"]]
    assert any(k.startswith(f"{ns}/events/data/dt=2026-01-01/") and k.endswith(".parquet") for k in keys)   # Hive 식 파티션 경로
    sql(conn, f"DELETE FROM {ice}.{ns}.events WHERE id = 1")
    with pytest.raises(Exception, match="does not support update"):
        sql(conn, f"UPDATE {ice}.{ns}.events SET v = 9 WHERE id = 2")
    sql(conn, f"INSERT OVERWRITE {ice}.{ns}.events VALUES (3, 3.0, '2026-01-02')")                   # 해당 파티션만 교체
    assert rows(conn, f"SELECT id FROM {ice}.{ns}.events ORDER BY id") == [{"id": 3}]
    t = pyiceberg_catalog.load_table(f"{ns}.events")
    assert [s.summary.operation.value for s in t.metadata.snapshots] == ["append", "delete", "overwrite"]
    sql(conn, f"TRUNCATE TABLE {ice}.{ns}.events")
    assert scalar(conn, f"SELECT count(*) FROM {ice}.{ns}.events") == 0
    sql(conn, f"DROP TABLE {ice}.{ns}.events")
    assert pyiceberg_catalog.list_tables(ns) == [(ns, "users")]                                     # DROP 도 카탈로그에 반영
