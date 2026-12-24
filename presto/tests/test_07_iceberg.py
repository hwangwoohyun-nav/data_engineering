"""07. Iceberg 커넥터 — 스냅샷이 테이블이다.

CTAS 가 data/metadata 를 어떻게 남기는지, DELETE/UPDATE 가 merge-on-read 로 delete 파일을 쓰는지,
시간 여행/롤백/만료, 스키마 진화, 숨은 파티셔닝, 그리고 pyiceberg 가 같은 메타데이터를 읽는지 확인한다.
"""

import pytest
import requests
from pyarrow import fs
from pyiceberg.table import StaticTable

from conftest import HOST, PORT, S3_ENDPOINT, run, unique

pytestmark = pytest.mark.usefixtures("presto_conn")


@pytest.fixture(scope="module")
def s3(env):
    return fs.S3FileSystem(
        access_key=env["LEARN_S3_ACCESS_KEY"],
        secret_key=env["LEARN_S3_SECRET_KEY"],
        endpoint_override=S3_ENDPOINT,
        scheme="http",
        region="us-east-1",
    )


def files_under(s3, prefix):
    try:
        infos = s3.get_file_info(fs.FileSelector(prefix, recursive=True))
    except FileNotFoundError:
        return []
    return sorted(i.path[len(prefix) + 1 :] for i in infos if i.type == fs.FileType.File)


@pytest.fixture(scope="module")
def schema(presto_conn, s3):
    name = unique("ice")
    run(presto_conn, f"CREATE SCHEMA iceberg.{name} WITH (location = 's3://learn-lake/{name}')")
    yield name
    for (t,) in run(presto_conn, f"SHOW TABLES FROM iceberg.{name}"):
        run(presto_conn, f"DROP TABLE iceberg.{name}.{t}")
    run(presto_conn, f"DROP SCHEMA iceberg.{name}")
    for f in files_under(s3, f"learn-lake/{name}"):
        s3.delete_file(f"learn-lake/{name}/{f}")


def snapshots(conn, schema, table):
    return run(conn, f'SELECT snapshot_id, operation FROM iceberg.{schema}."{table}$snapshots" ORDER BY committed_at')


def test_ctas_writes_data_and_metadata_and_one_snapshot(presto_conn, s3, schema):
    assert run(presto_conn, f"CREATE TABLE iceberg.{schema}.n AS SELECT * FROM tpch.tiny.nation") == [[25]]

    files = files_under(s3, f"learn-lake/{schema}/n")
    assert [f for f in files if f.startswith("data/")] == [f for f in files if f.endswith(".parquet")]
    assert len([f for f in files if f.endswith(".metadata.json")]) == 1
    assert any(f.startswith("metadata/snap-") for f in files)
    assert any(f.endswith("-m0.avro") for f in files)

    (ddl,) = run(presto_conn, f"SHOW CREATE TABLE iceberg.{schema}.n")[0]
    assert "\"format-version\" = '2'" in ddl and "\"write.delete.mode\" = 'merge-on-read'" in ddl
    assert "\"write.format.default\" = 'PARQUET'" in ddl

    snaps = snapshots(presto_conn, schema, "n")
    assert [op for _, op in snaps] == ["append"]
    (summary,) = run(presto_conn, f'SELECT summary FROM iceberg.{schema}."n$snapshots"')[0]
    assert '"added-records" : "25"' in summary and '"presto_query_id"' in summary
    assert run(presto_conn, f'SELECT content, record_count FROM iceberg.{schema}."n$files"') == [[0, 25]]


def test_delete_and_update_are_merge_on_read(presto_conn, s3, schema):
    assert run(presto_conn, f"DELETE FROM iceberg.{schema}.n WHERE regionkey = 1") == [[5]]
    assert run(presto_conn, f"SELECT count(*) FROM iceberg.{schema}.n") == [[20]]

    data_files = [f for f in files_under(s3, f"learn-lake/{schema}/n") if f.startswith("data/")]
    assert len(data_files) == 2 and any("delete_file_" in f for f in data_files)
    assert run(presto_conn, f'SELECT content, record_count FROM iceberg.{schema}."n$files"') == [[0, 25]]
    (summary,) = run(presto_conn, f'SELECT summary FROM iceberg.{schema}."n$snapshots" ORDER BY committed_at DESC LIMIT 1')[0]
    assert '"added-position-deletes" : "5"' in summary and '"total-data-files" : "1"' in summary

    assert run(presto_conn, f"UPDATE iceberg.{schema}.n SET name = 'KOREA' WHERE nationkey = 8") == [[1]]
    assert run(presto_conn, f"SELECT name FROM iceberg.{schema}.n WHERE nationkey = 8") == [["KOREA"]]
    data_files = [f for f in files_under(s3, f"learn-lake/{schema}/n") if f.startswith("data/")]
    assert len(data_files) == 4 and len([f for f in data_files if "delete_file_" in f]) == 2
    assert run(presto_conn, f'SELECT content, record_count FROM iceberg.{schema}."n$files" ORDER BY 2') == [[0, 1], [0, 25]]
    assert [op for _, op in snapshots(presto_conn, schema, "n")] == ["append", "delete", "overwrite"]

    (row_count, file_count) = run(presto_conn, f'SELECT row_count, file_count FROM iceberg.{schema}."n$partitions"')[0]
    assert (row_count, file_count) == (26, 2)


def test_pyiceberg_reads_the_same_table(env, s3, schema):
    metas = sorted(f for f in files_under(s3, f"learn-lake/{schema}/n") if f.endswith(".metadata.json"))
    assert len(metas) == 3
    table = StaticTable.from_metadata(
        f"s3://learn-lake/{schema}/n/{metas[-1]}",
        properties={
            "s3.endpoint": S3_ENDPOINT,
            "s3.access-key-id": env["LEARN_S3_ACCESS_KEY"],
            "s3.secret-access-key": env["LEARN_S3_SECRET_KEY"],
            "s3.region": "us-east-1",
        },
    )
    assert [s.summary.operation.value for s in table.snapshots()] == ["append", "delete", "overwrite"]
    rows = table.scan().to_arrow().to_pylist()
    assert len(rows) == 20
    assert [r["name"] for r in rows if r["nationkey"] == 8] == ["KOREA"]


def test_time_travel_rollback_and_expire(presto_conn, schema):
    snaps = snapshots(presto_conn, schema, "n")
    first, second, third = (s for s, _ in snaps)
    assert run(presto_conn, f"SELECT count(*) FROM iceberg.{schema}.n FOR VERSION AS OF {first}") == [[25]]
    assert run(presto_conn, f"SELECT count(*) FROM iceberg.{schema}.n FOR SYSTEM_VERSION BEFORE {second}") == [[25]]
    assert run(presto_conn, f"SELECT name FROM iceberg.{schema}.n FOR VERSION AS OF {second} WHERE nationkey = 8") == [["INDIA"]]
    assert run(presto_conn, f"SELECT count(*) FROM iceberg.{schema}.n FOR TIMESTAMP AS OF CURRENT_TIMESTAMP") == [[20]]

    history = run(presto_conn, f'SELECT snapshot_id, parent_id, is_current_ancestor FROM iceberg.{schema}."n$history" ORDER BY made_current_at')
    assert history == [[first, None, True], [second, first, True], [third, second, True]]

    run(presto_conn, f"ALTER TABLE iceberg.{schema}.n ADD COLUMN iso varchar")
    run(presto_conn, f"ALTER TABLE iceberg.{schema}.n RENAME COLUMN comment TO note")
    assert run(presto_conn, f"INSERT INTO iceberg.{schema}.n VALUES (99, 'X', 0, 'c', 'XX')") == [[1]]
    assert run(presto_conn, f"SELECT nationkey, iso FROM iceberg.{schema}.n WHERE nationkey IN (0, 99) ORDER BY 1") == [[0, None], [99, "XX"]]

    run(presto_conn, f"CALL iceberg.system.rollback_to_snapshot('{schema}', 'n', {first})")
    assert run(presto_conn, f"SELECT count(*) FROM iceberg.{schema}.n") == [[25]]
    assert run(presto_conn, f"SELECT name FROM iceberg.{schema}.n WHERE nationkey = 8") == [["INDIA"]]
    assert [c for c, *_ in run(presto_conn, f"DESCRIBE iceberg.{schema}.n")] == ["nationkey", "name", "regionkey", "note", "iso"]
    assert len(snapshots(presto_conn, schema, "n")) == 4

    run(presto_conn, f"CALL iceberg.system.expire_snapshots('{schema}', 'n', TIMESTAMP '2030-01-01 00:00:00.000', 1)")
    assert snapshots(presto_conn, schema, "n") == [[first, "append"]]
    with pytest.raises(Exception):
        run(presto_conn, f"SELECT count(*) FROM iceberg.{schema}.n FOR VERSION AS OF {third}")


def query_stats(query_id):
    return requests.get(f"http://{HOST}:{PORT}/v1/query/{query_id}", headers={"X-Presto-User": "learn"}, timeout=10).json()["queryStats"]


def test_hidden_partitioning_prunes_files(presto_conn, schema):
    run(presto_conn, f"CREATE TABLE iceberg.{schema}.ev (id bigint, ts timestamp, cat varchar) WITH (partitioning = ARRAY['day(ts)'])")
    run(
        presto_conn,
        f"INSERT INTO iceberg.{schema}.ev VALUES (1, TIMESTAMP '2024-01-01 10:00:00', 'a'), "
        "(2, TIMESTAMP '2024-01-02 10:00:00', 'b'), (3, TIMESTAMP '2024-01-01 11:00:00', 'c')",
    )
    assert [c for c, *_ in run(presto_conn, f"DESCRIBE iceberg.{schema}.ev")] == ["id", "ts", "cat"]
    parts = run(presto_conn, f'SELECT ts_day, row_count, file_count FROM iceberg.{schema}."ev$partitions" ORDER BY 1')
    assert [[str(d), r, f] for d, r, f in parts] == [["2024-01-01", 2, 1], ["2024-01-02", 1, 1]]
    assert all("/data/ts_day=2024-01-0" in p for (p,) in run(presto_conn, f'SELECT "$path" FROM iceberg.{schema}.ev'))

    cur = presto_conn.cursor()
    cur.execute(f"SELECT id FROM iceberg.{schema}.ev WHERE ts >= TIMESTAMP '2024-01-02 00:00:00'")
    assert cur.fetchall() == [[2]]
    stats = query_stats(cur.stats["queryId"])
    assert stats["rawInputPositions"] == 1
    cur.execute(f"SELECT id FROM iceberg.{schema}.ev WHERE cat = 'b'")
    assert cur.fetchall() == [[2]]
    assert query_stats(cur.stats["queryId"])["rawInputPositions"] == 3


def test_changelog_lists_changes_after_the_first_snapshot(presto_conn, schema):
    run(presto_conn, f"INSERT INTO iceberg.{schema}.ev VALUES (4, TIMESTAMP '2024-01-03 10:00:00', 'd')")
    log = run(presto_conn, f'SELECT operation, ordinal, rowdata FROM iceberg.{schema}."ev$changelog" ORDER BY ordinal')
    assert log == [["INSERT", 0, '[ 4, "2024-01-03 10:00:00.000", "d" ]']]

    run(presto_conn, f"DELETE FROM iceberg.{schema}.ev WHERE id = 1")
    with pytest.raises(Exception, match="Delete files are currently not supported in changelog scans"):
        run(presto_conn, f'SELECT operation FROM iceberg.{schema}."ev$changelog"')


def test_format_v1_and_hive_catalog_limits(presto_conn, schema):
    run(presto_conn, f"CREATE TABLE iceberg.{schema}.v1 (id bigint) WITH (\"format-version\" = '1')")
    run(presto_conn, f"INSERT INTO iceberg.{schema}.v1 VALUES (1), (2)")
    with pytest.raises(Exception, match="only supports delete where one or more partitions are deleted entirely for table versions older than 2"):
        run(presto_conn, f"DELETE FROM iceberg.{schema}.v1 WHERE id = 1")
    with pytest.raises(Exception, match="require at least format version 2"):
        run(presto_conn, f"UPDATE iceberg.{schema}.v1 SET id = 3 WHERE id = 2")

    assert ["v1"] in run(presto_conn, f"SHOW TABLES FROM hive.{schema}")
    with pytest.raises(Exception, match="Not a Hive table"):
        run(presto_conn, f"SELECT * FROM hive.{schema}.v1")
