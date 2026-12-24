"""notes/08-delta.md 의 증거. Delta Lake 커넥터: deltalake 주제(delta-rs)가 쓴 테이블을 Trino 가 읽고 고치고, 그 결과를 다시 delta-rs 가 읽는다."""
import pyarrow as pa
import pytest
import trino.exceptions
from deltalake import DeltaTable, write_deltalake

from conftest import S3_ENDPOINT, connect, run, s3_files, unique

LAKE = "learn-lake"


@pytest.fixture(scope="module")
def opts(env):
    return {"AWS_ENDPOINT_URL": S3_ENDPOINT, "AWS_ACCESS_KEY_ID": env["LEARN_S3_ACCESS_KEY"],
            "AWS_SECRET_ACCESS_KEY": env["LEARN_S3_SECRET_KEY"], "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true"}


@pytest.fixture(scope="module")
def schema(trino_conn, s3):
    name = unique("delta")
    run(trino_conn, f"CREATE SCHEMA delta.{name} WITH (location = 's3://{LAKE}/{name}/')")
    yield name
    for t in run(trino_conn, f"SHOW TABLES FROM delta.{name}"):
        run(trino_conn, f"DROP TABLE delta.{name}.{t[0]}")
    run(trino_conn, f"DROP SCHEMA delta.{name}")
    for f in s3_files(s3, f"{LAKE}/{name}"):
        s3.delete_file(f)


def history(conn, schema, table):
    return run(conn, f'SELECT version, operation, operation_parameters FROM delta.{schema}."{table}$history" ORDER BY version')


def test_register_table_written_by_delta_rs(schema, conn, opts):
    uri = f"s3://{LAKE}/{schema}/by_rs"
    write_deltalake(uri, pa.table({"id": pa.array([1, 2, 3], pa.int64()), "v": ["a", "b", "c"]}), storage_options=opts)
    assert "by_rs" not in {r[0] for r in run(conn, f"SHOW TABLES FROM delta.{schema}")}             # _delta_log 가 있어도 메타스토어는 모른다
    run(conn, f"CALL delta.system.register_table(schema_name => '{schema}', table_name => 'by_rs', table_location => '{uri}')")
    assert run(conn, f"SELECT * FROM delta.{schema}.by_rs ORDER BY id") == [[1, "a"], [2, "b"], [3, "c"]]
    assert run(conn, f"SHOW CREATE TABLE delta.{schema}.by_rs")[0][0].count("location = ") == 1
    write_deltalake(uri, pa.table({"id": pa.array([4], pa.int64()), "v": ["d"]}), mode="append", storage_options=opts)
    assert run(conn, f"SELECT count(*) FROM delta.{schema}.by_rs")[0][0] == 4                     # 새 커밋은 로그를 다시 읽어 바로 보인다
    assert [h[1] for h in history(conn, schema, "by_rs")] == ["WRITE", "WRITE"]                       # delta-rs 가 남긴 commitInfo
    run(conn, f"CALL delta.system.unregister_table(schema_name => '{schema}', table_name => 'by_rs')")
    assert DeltaTable(uri, storage_options=opts).version() == 1                                      # 등록 해제는 데이터를 건드리지 않는다


def test_trino_dml_is_visible_to_delta_rs(schema, conn, opts, s3):
    run(conn, f"CREATE TABLE delta.{schema}.t AS SELECT * FROM tpch.tiny.region")
    uri = run(conn, f"SHOW CREATE TABLE delta.{schema}.t")[0][0].split("location = '")[1].split("'")[0]
    dt = DeltaTable(uri, storage_options=opts)
    assert dt.version() == 0 and dt.to_pyarrow_table(engine="datafusion").num_rows == 5
    run(conn, f"INSERT INTO delta.{schema}.t VALUES (5, 'ANTARCTICA', 'cold')")
    run(conn, f"UPDATE delta.{schema}.t SET comment = 'hot' WHERE regionkey = 0")
    run(conn, f"DELETE FROM delta.{schema}.t WHERE regionkey = 1")
    dt = DeltaTable(uri, storage_options=opts)
    assert dt.version() == 3
    rows = dt.to_pyarrow_table(engine="datafusion").to_pylist()
    assert len(rows) == 5 and {r["regionkey"] for r in rows} == {0, 2, 3, 4, 5}
    assert next(r["comment"] for r in rows if r["regionkey"] == 0) == "hot"
    hist = dt.history()
    # Trino 는 UPDATE/DELETE 를 내부적으로 MERGE 로 실행해 commitInfo.operation 도 MERGE 로 남긴다
    assert [h["operation"] for h in sorted(hist, key=lambda h: h["version"])] == ["CREATE TABLE AS SELECT", "WRITE", "MERGE", "MERGE"]
    assert [h[1] for h in history(conn, schema, "t")] == ["CREATE TABLE AS SELECT", "WRITE", "MERGE", "MERGE"]
    assert all(h["engineInfo"] == "trino-version/484" for h in hist)                                # Trino 가 남긴 commitInfo
    assert run(conn, f"SELECT count(*) FROM delta.{schema}.t FOR VERSION AS OF 0")[0][0] == 5         # 타임 트래블
    # copy-on-write: UPDATE/DELETE 는 건드린 파일을 통째로 다시 쓴다 (DV 없음). 버전 0 의 파일은 현재 버전에 없다
    v0 = set(DeltaTable(uri, storage_options=opts, version=0).file_uris())
    assert v0 and not (v0 & set(dt.file_uris()))
    props = dict(run(conn, f'SELECT * FROM delta.{schema}."t$properties"'))
    assert props["delta.enableDeletionVectors"] == "false" and props["delta.minReaderVersion"] == "1"   # DV 없는 테이블은 reader v1


def test_deletion_vectors_are_read_by_both(schema, conn, opts):
    run(conn, f"CREATE TABLE delta.{schema}.dv WITH (deletion_vectors_enabled = true) AS SELECT * FROM tpch.tiny.nation")
    uri = run(conn, f"SHOW CREATE TABLE delta.{schema}.dv")[0][0].split("location = '")[1].split("'")[0]
    files_before = set(DeltaTable(uri, storage_options=opts).file_uris())
    run(conn, f"DELETE FROM delta.{schema}.dv WHERE nationkey < 5")
    dt = DeltaTable(uri, storage_options=opts)
    assert set(dt.file_uris()) == files_before                                                      # 파일을 다시 쓰지 않았다: DV 만 추가
    assert dt.protocol().min_reader_version == 3 and "deletionVectors" in dt.protocol().reader_features
    with pytest.raises(Exception, match="deletionVectors"):
        dt.to_pyarrow_table()                                                                       # delta-rs 의 pyarrow 엔진은 DV 를 못 읽고
    assert dt.to_pyarrow_table(engine="datafusion").num_rows == 20                                 # datafusion 엔진은 읽는다
    assert run(conn, f"SELECT count(*) FROM delta.{schema}.dv")[0][0] == 20
    assert dict(run(conn, f'SELECT * FROM delta.{schema}."dv$properties"'))["delta.enableDeletionVectors"] == "true"


def test_change_data_feed(schema, conn, opts):
    run(conn, f"CREATE TABLE delta.{schema}.cdf (id integer, v varchar) WITH (change_data_feed_enabled = true)")
    run(conn, f"INSERT INTO delta.{schema}.cdf VALUES (1, 'a'), (2, 'b')")
    run(conn, f"UPDATE delta.{schema}.cdf SET v = 'B' WHERE id = 2")
    run(conn, f"DELETE FROM delta.{schema}.cdf WHERE id = 1")
    changes = run(conn, f"SELECT id, v, _change_type, _commit_version FROM TABLE(delta.system.table_changes(schema_name => '{schema}', table_name => 'cdf', since_version => 0)) ORDER BY _commit_version, _change_type, id")
    assert changes == [[1, "a", "insert", 1], [2, "b", "insert", 1], [2, "B", "update_postimage", 2], [2, "b", "update_preimage", 2], [1, "a", "delete", 3]]
    uri = run(conn, f"SHOW CREATE TABLE delta.{schema}.cdf")[0][0].split("location = '")[1].split("'")[0]
    cdf = pa.table(DeltaTable(uri, storage_options=opts).load_cdf(starting_version=1)).to_pylist()   # delta-rs 도 같은 CDF 를 읽는다 (arro3 → pyarrow)
    assert sorted((c["id"], c["_change_type"], c["_commit_version"]) for c in cdf) == sorted((c[0], c[2], c[3]) for c in changes)


def test_vacuum_and_min_retention(schema, conn, opts):
    run(conn, f"CREATE TABLE delta.{schema}.vac AS SELECT * FROM tpch.tiny.region")
    run(conn, f"DELETE FROM delta.{schema}.vac WHERE regionkey = 0")                                  # 옛 파일이 하나 남는다
    uri = run(conn, f"SHOW CREATE TABLE delta.{schema}.vac")[0][0].split("location = '")[1].split("'")[0]
    with pytest.raises(trino.exceptions.TrinoUserError) as e:
        run(conn, f"CALL delta.system.vacuum(schema_name => '{schema}', table_name => 'vac', retention => '0s')")
    assert e.value.error_name == "INVALID_PROCEDURE_ARGUMENT" and "minimum retention" in e.value.message
    c = connect(session_properties={"delta.vacuum_min_retention": "0s"})
    run(c, f"CALL delta.system.vacuum(schema_name => '{schema}', table_name => 'vac', retention => '0s')")
    dt = DeltaTable(uri, storage_options=opts)
    assert dt.version() == 1 and dt.to_pyarrow_table(engine="datafusion").num_rows == 4                                # vacuum 은 커밋(버전)을 남기지 않는다
    with pytest.raises(Exception):
        DeltaTable(uri, storage_options=opts, version=0).to_pyarrow_table(engine="datafusion")      # 버전 0 의 파일은 지워졌다
