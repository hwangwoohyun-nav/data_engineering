"""06. Hive 커넥터와 S3 — 메타스토어가 정의를, S3 가 파일을 갖는다.

CREATE SCHEMA/CTAS 가 S3 에 어떤 파일을 남기는지, 파티션이 디렉터리와 어떻게 대응하는지,
외부 테이블/파티션 등록, DELETE 의 한계, DROP 이 데이터를 지우는지를 S3 파일 목록으로 확인한다.
"""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow import fs

from conftest import S3_ENDPOINT, run, unique

pytestmark = pytest.mark.usefixtures("presto_conn")


@pytest.fixture(scope="module")
def s3(env):
    client = fs.S3FileSystem(
        access_key=env["LEARN_S3_ACCESS_KEY"],
        secret_key=env["LEARN_S3_SECRET_KEY"],
        endpoint_override=S3_ENDPOINT,
        scheme="http",
        region="us-east-1",
        allow_bucket_creation=True,
    )
    if client.get_file_info("learn-lake").type == fs.FileType.NotFound:
        client.create_dir("learn-lake")
    return client


def files_under(s3, prefix):
    """prefix 아래 파일(디렉터리 제외) 경로를 prefix 기준 상대 경로로 돌려준다. 없으면 []."""
    try:
        infos = s3.get_file_info(fs.FileSelector(prefix, recursive=True))
    except FileNotFoundError:
        return []
    return sorted(i.path[len(prefix) + 1 :] for i in infos if i.type == fs.FileType.File)


@pytest.fixture(scope="module")
def schema(presto_conn, s3):
    name = unique("hive")
    run(presto_conn, f"CREATE SCHEMA hive.{name} WITH (location = 's3://learn-lake/{name}')")
    yield name
    for (t,) in run(presto_conn, f"SHOW TABLES FROM hive.{name}"):
        run(presto_conn, f"DROP TABLE hive.{name}.{t}")
    run(presto_conn, f"DROP SCHEMA hive.{name}")
    for f in files_under(s3, f"learn-lake/{name}"):
        s3.delete_file(f"learn-lake/{name}/{f}")


def test_ctas_writes_orc_files_under_schema_location(presto_conn, s3, schema):
    assert run(presto_conn, f"CREATE TABLE hive.{schema}.n AS SELECT * FROM tpch.tiny.nation") == [[25]]

    files = files_under(s3, f"learn-lake/{schema}/n")
    assert len(files) == 1
    with s3.open_input_stream(f"learn-lake/{schema}/n/{files[0]}") as f:
        assert f.read(3) == b"ORC"

    paths = {p for (p,) in run(presto_conn, f'SELECT "$path" FROM hive.{schema}.n')}
    assert paths == {f"s3://learn-lake/{schema}/n/{files[0]}"}
    (ddl,) = run(presto_conn, f"SHOW CREATE TABLE hive.{schema}.n")[0]
    assert "format = 'ORC'" in ddl
    assert f"external_location = 's3://learn-lake/{schema}/n'" in ddl

    cur = presto_conn.cursor()
    cur.execute(f'SELECT * FROM hive.{schema}."n$properties"')
    props = dict(zip([d[0] for d in cur.description], cur.fetchall()[0]))
    assert props["external"] == "TRUE" and props["external.table.purge"] == "TRUE"
    assert props["numrows"] == "25" and props["presto_version"].startswith("0.300")

    (file_size,) = run(presto_conn, f'SELECT DISTINCT "$file_size" FROM hive.{schema}.n')[0]
    assert file_size == s3.get_file_info(f"learn-lake/{schema}/n/{files[0]}").size


def test_partitions_are_directories_and_pruned(presto_conn, s3, schema):
    run(
        presto_conn,
        f"CREATE TABLE hive.{schema}.p (name varchar, regionkey bigint) "
        "WITH (format = 'PARQUET', partitioned_by = ARRAY['regionkey'])",
    )
    run(presto_conn, f"INSERT INTO hive.{schema}.p SELECT name, regionkey FROM tpch.tiny.nation")

    files = files_under(s3, f"learn-lake/{schema}/p")
    assert sorted({f.split("/")[0] for f in files}) == [f"regionkey={i}" for i in range(5)]
    assert all(len(f.split("/")) == 2 for f in files)
    assert sorted(run(presto_conn, f'SELECT * FROM hive.{schema}."p$partitions"')) == [[i] for i in range(5)]

    (io_plan,) = run(presto_conn, f"EXPLAIN (TYPE IO, FORMAT JSON) SELECT name FROM hive.{schema}.p WHERE regionkey = 1")[0]
    assert '"columnName" : "regionkey"' in io_plan and '"value" : "1"' in io_plan
    paths = {p for (p,) in run(presto_conn, f'SELECT "$path" FROM hive.{schema}.p WHERE regionkey = 1')}
    assert len(paths) == 1 and f"/p/regionkey=1/" in next(iter(paths))

    assert run(presto_conn, f"DELETE FROM hive.{schema}.p WHERE regionkey = 4") == [[None]]
    assert run(presto_conn, f"SELECT count(*) FROM hive.{schema}.p") == [[20]]
    assert not [f for f in files_under(s3, f"learn-lake/{schema}/p") if f.startswith("regionkey=4/")]

    with pytest.raises(Exception, match="only supports delete where one or more partitions are deleted entirely"):
        run(presto_conn, f"DELETE FROM hive.{schema}.p WHERE name = 'JAPAN'")
    with pytest.raises(Exception, match="does not support update"):
        run(presto_conn, f"UPDATE hive.{schema}.p SET name = 'x' WHERE regionkey = 1")


def test_external_table_over_parquet_written_by_pyarrow(presto_conn, s3, schema):
    loc = f"learn-lake/{schema}/ext"
    with pytest.raises(Exception, match="External location is not a valid file system URI"):
        run(presto_conn, f"CREATE TABLE hive.{schema}.ext (id bigint, v varchar) WITH (format = 'PARQUET', external_location = 's3://{loc}')")

    pq.write_table(pa.table({"id": pa.array([1, 2, 3], pa.int64()), "v": ["a", "b", "c"]}), f"{loc}/part-0.parquet", filesystem=s3)
    run(presto_conn, f"CREATE TABLE hive.{schema}.ext (id bigint, v varchar) WITH (format = 'PARQUET', external_location = 's3://{loc}')")
    assert run(presto_conn, f"SELECT * FROM hive.{schema}.ext ORDER BY id") == [[1, "a"], [2, "b"], [3, "c"]]

    pq.write_table(pa.table({"id": pa.array([4], pa.int64()), "v": ["d"]}), f"{loc}/part-1.parquet", filesystem=s3)
    assert run(presto_conn, f"SELECT count(*) FROM hive.{schema}.ext") == [[4]]

    assert run(presto_conn, f"INSERT INTO hive.{schema}.ext VALUES (5, 'e')") == [[1]]
    assert len(files_under(s3, loc)) == 3

    run(presto_conn, f"DROP TABLE hive.{schema}.ext")
    assert len(files_under(s3, loc)) == 3


def test_external_partitions_need_sync(presto_conn, s3, schema):
    loc = f"learn-lake/{schema}/extp"
    for k in ("KR", "US"):
        pq.write_table(pa.table({"id": pa.array([1], pa.int64())}), f"{loc}/country={k}/f.parquet", filesystem=s3)
    run(
        presto_conn,
        f"CREATE TABLE hive.{schema}.extp (id bigint, country varchar) "
        f"WITH (format = 'PARQUET', partitioned_by = ARRAY['country'], external_location = 's3://{loc}')",
    )
    assert run(presto_conn, f"SELECT count(*) FROM hive.{schema}.extp") == [[0]]

    run(presto_conn, f"CALL hive.system.sync_partition_metadata('{schema}', 'extp', 'ADD')")
    assert run(presto_conn, f"SELECT country, id FROM hive.{schema}.extp ORDER BY 1") == [["KR", 1], ["US", 1]]

    pq.write_table(pa.table({"id": pa.array([2], pa.int64())}), f"{loc}/country=JP/f.parquet", filesystem=s3)
    assert run(presto_conn, f"SELECT count(*) FROM hive.{schema}.extp") == [[2]]
    run(presto_conn, f"CALL hive.system.sync_partition_metadata('{schema}', 'extp', 'ADD')")
    assert run(presto_conn, f"SELECT count(*) FROM hive.{schema}.extp") == [[3]]


def test_drop_deletes_data_only_for_tables_presto_created(presto_conn, s3, schema):
    run(presto_conn, f"CREATE TABLE hive.{schema}.m AS SELECT 1 AS x")
    assert len(files_under(s3, f"learn-lake/{schema}/m")) == 1
    run(presto_conn, f"DROP TABLE hive.{schema}.m")
    assert files_under(s3, f"learn-lake/{schema}/m") == []

    with pytest.raises(Exception, match="Schema not empty"):
        run(presto_conn, f"DROP SCHEMA hive.{schema}")
