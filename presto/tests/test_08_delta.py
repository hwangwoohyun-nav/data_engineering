"""08. Delta Lake 커넥터 — 읽기 전용.

delta-rs 가 S3 에 쓴 테이블을 Presto 가 경로("$path$") 로 바로 읽거나 HMS 에 등록해 읽고,
"@vN"/"@t..." 로 버전을 고르며, 쓰기는 전부 NOT_SUPPORTED 임을 확인한다.
"""

import time

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake
from pyarrow import fs

from conftest import S3_ENDPOINT, run, unique

pytestmark = pytest.mark.usefixtures("presto_conn")


@pytest.fixture(scope="module")
def storage_options(env):
    return {
        "AWS_ENDPOINT_URL": S3_ENDPOINT,
        "AWS_ACCESS_KEY_ID": env["LEARN_S3_ACCESS_KEY"],
        "AWS_SECRET_ACCESS_KEY": env["LEARN_S3_SECRET_KEY"],
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }


def rows(ids, countries, amounts):
    return pa.table({"id": pa.array(ids, pa.int64()), "country": countries, "amount": pa.array(amounts, pa.float64())})


@pytest.fixture(scope="module")
def delta_table(env, storage_options, presto_conn):
    """delta-rs 로 v0(3행, country 파티션) → v1(append 1행) → v2(delete id=2) 를 만든다."""
    name = unique("delta")
    loc = f"s3://learn-lake/{name}/sales"
    write_deltalake(loc, rows([1, 2, 3], ["KR", "US", "KR"], [10.5, 20.0, 30.25]), partition_by=["country"], storage_options=storage_options)
    write_deltalake(loc, rows([4], ["JP"], [5.0]), mode="append", storage_options=storage_options)
    time.sleep(2)  # "@t" 는 초 단위라 v2 를 다른 초에 커밋한다
    DeltaTable(loc, storage_options=storage_options).delete("id = 2")
    run(presto_conn, f"CREATE SCHEMA hive.{name} WITH (location = 's3://learn-lake/{name}')")
    yield name, loc
    for (t,) in run(presto_conn, f"SHOW TABLES FROM hive.{name}"):
        run(presto_conn, f"DROP TABLE delta.{name}.{t}")
    run(presto_conn, f"DROP SCHEMA hive.{name}")
    s3 = fs.S3FileSystem(access_key=env["LEARN_S3_ACCESS_KEY"], secret_key=env["LEARN_S3_SECRET_KEY"], endpoint_override=S3_ENDPOINT, scheme="http", region="us-east-1")
    for info in s3.get_file_info(fs.FileSelector(f"learn-lake/{name}", recursive=True)):
        if info.type == fs.FileType.File:
            s3.delete_file(info.path)


def test_read_by_path_without_registering(presto_conn, delta_table, storage_options):
    _, loc = delta_table
    assert DeltaTable(loc, storage_options=storage_options).version() == 2
    assert run(presto_conn, f'SELECT * FROM delta."$path$"."{loc}" ORDER BY id') == [[1, "KR", 10.5], [3, "KR", 30.25], [4, "JP", 5.0]]
    assert run(presto_conn, f'SELECT * FROM delta."$path$"."{loc}@v0" ORDER BY id') == [[1, "KR", 10.5], [2, "US", 20.0], [3, "KR", 30.25]]
    assert run(presto_conn, f'SELECT count(*) FROM delta."$path$"."{loc}@v1"') == [[4]]


def test_register_in_metastore_takes_schema_from_delta_log(presto_conn, delta_table, storage_options):
    schema, loc = delta_table
    with pytest.raises(Exception, match="does not support creating schemas"):
        run(presto_conn, f"CREATE SCHEMA delta.{schema}_x")

    run(presto_conn, f"CREATE TABLE delta.{schema}.sales (dummy bigint) WITH (external_location = '{loc}')")
    assert [[c, t] for c, t, *_ in run(presto_conn, f"DESCRIBE delta.{schema}.sales")] == [["id", "bigint"], ["country", "varchar"], ["amount", "double"]]
    (ddl,) = run(presto_conn, f"SHOW CREATE TABLE delta.{schema}.sales")[0]
    assert f"external_location = '{loc}'" in ddl and "dummy" not in ddl
    assert run(presto_conn, f"SELECT * FROM delta.{schema}.sales ORDER BY id") == [[1, "KR", 10.5], [3, "KR", 30.25], [4, "JP", 5.0]]

    assert run(presto_conn, f'SELECT * FROM delta.{schema}."sales@v0" ORDER BY id') == [[1, "KR", 10.5], [2, "US", 20.0], [3, "KR", 30.25]]
    history = {h["version"]: h["timestamp"] for h in DeltaTable(loc, storage_options=storage_options).history()}
    assert history[1] < history[2] and history[2] // 1000 > history[1] // 1000
    at_v2_second = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(history[2] // 1000))
    assert run(presto_conn, f'SELECT count(*) FROM delta.{schema}."sales@t{at_v2_second}"') == [[4]]
    with pytest.raises(Exception, match="is after the latest available version 2"):
        run(presto_conn, f'SELECT count(*) FROM delta.{schema}."sales@t2030-01-01 00:00"')
    with pytest.raises(Exception, match="is before the earliest available version"):
        run(presto_conn, f'SELECT count(*) FROM delta.{schema}."sales@t2020-01-01 00:00"')
    with pytest.raises(Exception, match="Invalid Delta table name"):
        run(presto_conn, f'SELECT count(*) FROM delta.{schema}."sales@t{at_v2_second}.000"')

    (io_plan,) = run(presto_conn, f"EXPLAIN (TYPE IO, FORMAT JSON) SELECT id FROM delta.{schema}.sales WHERE country = 'KR'")[0]
    assert '"columnName" : "country"' in io_plan and '"value" : "KR"' in io_plan
    with pytest.raises(Exception, match=r"Column '\$path' cannot be resolved"):
        run(presto_conn, f'SELECT "$path" FROM delta.{schema}.sales')


def test_delta_connector_is_read_only(presto_conn, delta_table):
    schema, _ = delta_table
    for sql, msg in [
        (f"INSERT INTO delta.{schema}.sales VALUES (9, 'KR', 1.0)", "does not support inserts"),
        (f"DELETE FROM delta.{schema}.sales WHERE id = 1", "does not support deletes"),
        (f"CREATE TABLE delta.{schema}.t2 (a bigint)", "Cannot create managed Delta table"),
        (f"CREATE TABLE delta.{schema}.t3 AS SELECT 1 AS a", "does not support creating tables with data"),
    ]:
        with pytest.raises(Exception, match=msg):
            run(presto_conn, sql)


def test_new_delta_commits_are_visible_and_drop_keeps_files(presto_conn, delta_table, storage_options):
    schema, loc = delta_table
    write_deltalake(loc, rows([5], ["KR"], [1.0]), mode="append", storage_options=storage_options)
    assert run(presto_conn, f"SELECT count(*) FROM delta.{schema}.sales") == [[4]]

    assert run(presto_conn, f"SHOW TABLES FROM hive.{schema}") == [["sales"]]
    with pytest.raises(Exception, match="relation that has no columns"):
        run(presto_conn, f"SELECT * FROM hive.{schema}.sales")

    run(presto_conn, f"DROP TABLE delta.{schema}.sales")
    assert DeltaTable(loc, storage_options=storage_options).version() == 3
    assert run(presto_conn, f'SELECT count(*) FROM delta."$path$"."{loc}"') == [[4]]
