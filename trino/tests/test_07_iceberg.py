"""notes/07-iceberg.md 의 증거. Iceberg 커넥터: 스냅샷/매니페스트 메타데이터, merge-on-read DML, 타임 트래블, 스키마 진화, 숨은 파티션,
그리고 JDBC 카탈로그를 pyiceberg 와 공유하기."""
import pyarrow as pa
import pytest
import trino.exceptions
from pyiceberg.catalog.sql import SqlCatalog

from conftest import S3_ENDPOINT, connect, run, s3_files, unique

LAKE = "learn-lake"


@pytest.fixture(scope="module")
def schema(trino_conn, s3):
    name = unique("ice")
    run(trino_conn, f"CREATE SCHEMA iceberg.{name} WITH (location = 's3://{LAKE}/{name}/')")
    yield name
    for t in run(trino_conn, f"SHOW TABLES FROM iceberg.{name}"):
        run(trino_conn, f"DROP TABLE iceberg.{name}.{t[0]}")
    run(trino_conn, f"DROP SCHEMA iceberg.{name}")
    for f in s3_files(s3, f"{LAKE}/{name}"):
        s3.delete_file(f)


def snapshots(conn, schema, table):
    return run(conn, f'SELECT snapshot_id, operation, summary FROM iceberg.{schema}."{table}$snapshots" ORDER BY committed_at')


def files(conn, schema, table):
    return run(conn, f'SELECT content, record_count, file_path FROM iceberg.{schema}."{table}$files" ORDER BY content, file_path')


def test_table_is_metadata_json_plus_manifests_plus_parquet(schema, conn, s3):
    run(conn, f"CREATE TABLE iceberg.{schema}.nation AS SELECT * FROM tpch.tiny.nation")
    ddl = run(conn, f"SHOW CREATE TABLE iceberg.{schema}.nation")[0][0]
    assert "format_version = 2" in ddl and f"location = 's3://{LAKE}/{schema}/nation-" in ddl   # 위치에 uuid 가 붙는다 (같은 이름 재생성 대비)
    loc = ddl.split("location = 's3://")[1].split("'")[0]
    paths = s3_files(s3, loc)
    kinds = {p.split("/")[-2] + "/" + p.split(".")[-1] for p in paths}
    assert kinds == {"metadata/json", "metadata/avro", "metadata/stats", "data/parquet"}          # 메타데이터 JSON, 매니페스트(avro), 통계(puffin), 데이터
    assert len([p for p in paths if p.endswith(".metadata.json")]) == 1 and len([p for p in paths if "/snap-" in p]) == 1
    snaps = snapshots(conn, schema, "nation")
    assert len(snaps) == 1 and snaps[0][1] == "append" and snaps[0][2]["total-records"] == "25" and snaps[0][2]["engine-name"] == "trino"
    props = dict(run(conn, f'SELECT * FROM iceberg.{schema}."nation$properties"'))
    assert props["current-snapshot-id"] == str(snaps[0][0]) and props["format-version"] == "2"
    assert run(conn, f'SELECT count(*) FROM iceberg.{schema}."nation$manifests"')[0][0] == 1
    assert run(conn, f'SELECT snapshot_id, is_current_ancestor FROM iceberg.{schema}."nation$history"')[0] == [snaps[0][0], True]
    assert run(conn, f'SELECT name, type FROM iceberg.{schema}."nation$refs"')[0] == ["main", "BRANCH"]


def test_delete_and_update_are_merge_on_read_then_optimize(schema, conn):
    run(conn, f"CREATE TABLE iceberg.{schema}.mor AS SELECT * FROM tpch.tiny.nation")
    before = files(conn, schema, "mor")
    run(conn, f"DELETE FROM iceberg.{schema}.mor WHERE nationkey = 1")
    after = files(conn, schema, "mor")
    assert [f for f in after if f[0] == 0] == before                                               # 데이터 파일은 그대로
    assert [f[1] for f in after if f[0] == 1] == [1]                                               # positional delete 파일 1개(1행)
    assert run(conn, f"SELECT count(*) FROM iceberg.{schema}.mor")[0][0] == 24
    run(conn, f"UPDATE iceberg.{schema}.mor SET name = 'KOREA' WHERE nationkey = 2")
    after2 = files(conn, schema, "mor")
    assert len([f for f in after2 if f[0] == 0]) == 2 and len([f for f in after2 if f[0] == 1]) == 2   # UPDATE = delete + 새 데이터 파일
    assert run(conn, f"SELECT name FROM iceberg.{schema}.mor WHERE nationkey = 2")[0][0] == "KOREA"
    assert [s[1] for s in snapshots(conn, schema, "mor")] == ["append", "delete", "overwrite"]
    run(conn, f"ALTER TABLE iceberg.{schema}.mor EXECUTE optimize")                                # compaction: delete 를 적용해 새로 쓴다
    after3 = files(conn, schema, "mor")
    assert [f[:2] for f in after3] == [[0, 24]]                                                    # 데이터 파일 1개, delete 파일 0개
    # 스냅샷 정리는 기본 최소 보존 7일에 막힌다
    with pytest.raises(trino.exceptions.TrinoUserError) as e:
        run(conn, f"ALTER TABLE iceberg.{schema}.mor EXECUTE expire_snapshots(retention_threshold => '0s')")
    assert e.value.error_name == "INVALID_PROCEDURE_ARGUMENT" and "minimum retention" in e.value.message
    c = connect(session_properties={"iceberg.expire_snapshots_min_retention": "0s", "iceberg.remove_orphan_files_min_retention": "0s"})
    run(c, f"ALTER TABLE iceberg.{schema}.mor EXECUTE expire_snapshots(retention_threshold => '0s')")
    assert len(snapshots(conn, schema, "mor")) == 1


def test_time_travel_and_rollback(schema, conn):
    run(conn, f"CREATE TABLE iceberg.{schema}.tt AS SELECT * FROM tpch.tiny.region")
    run(conn, f"INSERT INTO iceberg.{schema}.tt VALUES (5, 'ANTARCTICA', 'cold')")
    s1, s2 = [s[0] for s in snapshots(conn, schema, "tt")]
    assert run(conn, f"SELECT count(*) FROM iceberg.{schema}.tt FOR VERSION AS OF {s1}")[0][0] == 5
    assert run(conn, f"SELECT count(*) FROM iceberg.{schema}.tt")[0][0] == 6
    t1 = run(conn, f'SELECT committed_at FROM iceberg.{schema}."tt$snapshots" WHERE snapshot_id = {s1}')[0][0]
    assert run(conn, f"SELECT count(*) FROM iceberg.{schema}.tt FOR TIMESTAMP AS OF TIMESTAMP '{t1.isoformat(sep=' ')}'")[0][0] == 5
    run(conn, f"ALTER TABLE iceberg.{schema}.tt EXECUTE rollback_to_snapshot({s1})")
    assert run(conn, f"SELECT count(*) FROM iceberg.{schema}.tt")[0][0] == 5
    assert len(snapshots(conn, schema, "tt")) == 2                                                 # 롤백은 포인터 이동: 스냅샷은 남는다
    assert run(conn, f'SELECT snapshot_id FROM iceberg.{schema}."tt$history" ORDER BY made_current_at')[-1][0] == s1


def test_schema_evolution_does_not_rewrite_files(schema, conn):
    run(conn, f"CREATE TABLE iceberg.{schema}.ev AS SELECT regionkey, name FROM tpch.tiny.region")
    before = files(conn, schema, "ev")
    run(conn, f"ALTER TABLE iceberg.{schema}.ev ADD COLUMN population bigint")
    run(conn, f"ALTER TABLE iceberg.{schema}.ev RENAME COLUMN name TO region_name")
    run(conn, f"ALTER TABLE iceberg.{schema}.ev DROP COLUMN regionkey")
    assert files(conn, schema, "ev") == before                                                     # 파일은 하나도 안 바뀌었다
    assert run(conn, f"SELECT region_name, population FROM iceberg.{schema}.ev ORDER BY region_name")[0] == ["AFRICA", None]   # id 로 매핑
    run(conn, f"INSERT INTO iceberg.{schema}.ev VALUES ('ATLANTIS', 7)")
    assert run(conn, f"SELECT count(*) FROM iceberg.{schema}.ev WHERE population IS NULL")[0][0] == 5
    assert [r[0] for r in run(conn, f"SHOW COLUMNS FROM iceberg.{schema}.ev")] == ["region_name", "population"]


def test_hidden_partitioning_with_transforms(schema, conn, s3):
    run(conn, f"CREATE TABLE iceberg.{schema}.ev2 (id bigint, ts timestamp(6), v varchar) WITH (partitioning = ARRAY['month(ts)', 'bucket(id, 2)'])")
    run(conn, f"INSERT INTO iceberg.{schema}.ev2 VALUES (1, TIMESTAMP '2024-01-05 00:00:00', 'a'), (2, TIMESTAMP '2024-01-20 00:00:00', 'b'), "
              f"(3, TIMESTAMP '2024-02-01 00:00:00', 'c')")
    parts = run(conn, f'SELECT partition.ts_month, partition.id_bucket, record_count FROM iceberg.{schema}."ev2$partitions" ORDER BY 1, 2')
    assert {p[0] for p in parts} == {648, 649} and sum(p[2] for p in parts) == 3                   # month = 1970-01 부터 센 달 수
    assert parts == [[648, 0, 2], [649, 1, 1]]                                                      # id 1,2 는 같은 bucket, 3 은 다른 bucket
    loc = run(conn, f"SHOW CREATE TABLE iceberg.{schema}.ev2")[0][0].split("location = 's3://")[1].split("'")[0]
    dirs = {"/".join(p.split("/")[-3:-1]) for p in s3_files(s3, loc + "/data")}
    assert all(d.startswith("ts_month=2024-0") and "/id_bucket=" in d for d in dirs)              # 디렉터리 이름은 변환된 값
    cur = conn.cursor()
    cur.execute(f"SELECT count(*) FROM iceberg.{schema}.ev2 WHERE ts >= TIMESTAMP '2024-02-01 00:00:00'")   # 파티션 열을 몰라도 pruning
    assert cur.fetchall() == [[1]] and cur.stats["processedRows"] == 1
    cur.execute(f"SELECT v FROM iceberg.{schema}.ev2 WHERE id = 3")                                 # bucket 도 pruning
    assert cur.fetchall() == [["c"]] and cur.stats["processedRows"] <= 2


def test_merge_upsert(schema, conn):
    run(conn, f"CREATE TABLE iceberg.{schema}.target AS SELECT regionkey AS k, name AS v FROM tpch.tiny.region")
    run(conn, f"MERGE INTO iceberg.{schema}.target t USING (VALUES (0, 'africa'), (9, 'new')) AS s(k, v) ON t.k = s.k "
              f"WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)")
    rows = dict(run(conn, f"SELECT k, v FROM iceberg.{schema}.target"))
    assert rows[0] == "africa" and rows[9] == "new" and len(rows) == 6


def test_hive_connector_refuses_iceberg_table_in_same_metastore(schema, conn):
    run(conn, f"CREATE TABLE iceberg.{schema}.shared AS SELECT 1 AS x")
    assert "shared" in {r[0] for r in run(conn, f"SHOW TABLES FROM hive.{schema}")}                # 같은 HMS 라 목록엔 보인다
    with pytest.raises(trino.exceptions.TrinoExternalError) as e:
        run(conn, f"SELECT * FROM hive.{schema}.shared")
    assert e.value.error_name == "UNSUPPORTED_TABLE_TYPE" and "Cannot query Iceberg table" in e.value.message   # Hive 커넥터로는 못 읽는다


def test_pyiceberg_shares_the_jdbc_catalog(env, conn, s3):
    """Trino 의 iceberg_jdbc 카탈로그와 pyiceberg SqlCatalog 가 PostgreSQL 의 iceberg_tables 를 공유한다 (양방향)."""
    cat = SqlCatalog("learn", uri=f"postgresql+psycopg://learn:{env['LEARN_PG_PASSWORD']}@127.0.0.1:15432/learn",
                     warehouse=f"s3://{LAKE}/jdbc-warehouse",
                     **{"s3.endpoint": S3_ENDPOINT, "s3.access-key-id": env["LEARN_S3_ACCESS_KEY"],
                        "s3.secret-access-key": env["LEARN_S3_SECRET_KEY"], "s3.region": "us-east-1"})
    cat.create_tables()                                                                             # iceberg_tables 등 (Trino 는 만들지 않는다)
    schema = unique("ij")
    run(conn, f"CREATE SCHEMA iceberg_jdbc.{schema}")
    try:
        run(conn, f"CREATE TABLE iceberg_jdbc.{schema}.t AS SELECT * FROM tpch.tiny.region")
        t = cat.load_table(f"{schema}.t")                                                           # pyiceberg 가 Trino 테이블을 읽는다
        assert t.scan().to_arrow().num_rows == 5 and t.metadata.format_version == 2
        t.append(pa.table({"regionkey": pa.array([9], pa.int64()), "name": ["NEW"], "comment": ["from pyiceberg"]}))
        assert run(conn, f"SELECT count(*) FROM iceberg_jdbc.{schema}.t")[0][0] == 6              # Trino 가 pyiceberg 의 커밋을 본다
        ops = run(conn, f"SELECT operation, element_at(summary, 'engine-name') FROM iceberg_jdbc.{schema}.\"t$snapshots\" ORDER BY committed_at")
        assert ops == [["append", "trino"], ["append", None]]                                        # pyiceberg 는 engine-name 을 안 남긴다
        cat.create_table(f"{schema}.py", schema=pa.schema([("id", pa.int64()), ("v", pa.string())]))
        cat.load_table(f"{schema}.py").append(pa.table({"id": pa.array([1, 2], pa.int64()), "v": ["a", "b"]}))
        assert run(conn, f"SELECT * FROM iceberg_jdbc.{schema}.py ORDER BY id") == [[1, "a"], [2, "b"]]   # 반대 방향
    finally:
        for tb in run(conn, f"SHOW TABLES FROM iceberg_jdbc.{schema}"):
            run(conn, f"DROP TABLE iceberg_jdbc.{schema}.{tb[0]}")
        run(conn, f"DROP SCHEMA iceberg_jdbc.{schema}")
        for f in s3_files(s3, f"{LAKE}/jdbc-warehouse/{schema}"):
            s3.delete_file(f)
