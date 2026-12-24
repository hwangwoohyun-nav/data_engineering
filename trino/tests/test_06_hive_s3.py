"""notes/06-hive-s3.md 의 증거. Hive 커넥터: 테이블 정의는 Hive Metastore 에, 데이터는 S3 의 파일에. 둘의 관계를 본다."""
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import trino.exceptions

from conftest import connect, run, s3_files, unique

LAKE = "learn-lake"


@pytest.fixture(scope="module")
def schema(trino_conn, s3):
    name = unique("hive")
    run(trino_conn, f"CREATE SCHEMA hive.{name} WITH (location = 's3://{LAKE}/{name}/')")
    yield name
    for t in run(trino_conn, f"SHOW TABLES FROM hive.{name}"):
        run(trino_conn, f"DROP TABLE hive.{name}.{t[0]}")
    run(trino_conn, f"DROP SCHEMA hive.{name}")
    for f in s3_files(s3, f"{LAKE}/{name}"):
        s3.delete_file(f)


def test_ctas_writes_parquet_under_schema_location(schema, conn, s3):
    cur = conn.cursor()
    cur.execute(f"CREATE TABLE hive.{schema}.nation AS SELECT * FROM tpch.tiny.nation")
    cur.fetchall()
    files = s3_files(s3, f"{LAKE}/{schema}/nation")
    assert len(files) == 1 and files[0].startswith(f"{LAKE}/{schema}/nation/{cur.stats['queryId']}_")   # 파일 이름에 query id
    meta = pq.read_metadata(files[0], filesystem=s3)
    assert meta.num_rows == 25 and "trino" in meta.created_by                                          # 진짜 parquet 이다
    ddl = run(conn, f"SHOW CREATE TABLE hive.{schema}.nation")[0][0]
    assert f"external_location = 's3://{LAKE}/{schema}/nation'" in ddl and "format = 'PARQUET'" in ddl   # 484 기본 포맷 PARQUET
    path, size = run(conn, f'SELECT "$path", "$file_size" FROM hive.{schema}.nation LIMIT 1')[0]
    assert path == "s3://" + files[0] and size == s3.get_file_info(files[0]).size                    # 숨은 열로 파일을 추적
    run(conn, f"DROP TABLE hive.{schema}.nation")
    assert s3_files(s3, f"{LAKE}/{schema}/nation") == []                                              # 관리 테이블: DROP 이 데이터도 지운다


def test_partitioned_table_is_directories(schema, conn, s3):
    run(conn, f"CREATE TABLE hive.{schema}.nation_p WITH (partitioned_by = ARRAY['regionkey']) AS SELECT name, nationkey, regionkey FROM tpch.tiny.nation")
    files = s3_files(s3, f"{LAKE}/{schema}/nation_p")
    assert len(files) == 5 and {f.split("/")[3] for f in files} == {f"regionkey={i}" for i in range(5)}   # Hive 스타일 디렉터리
    assert sorted(r[0] for r in run(conn, f'SELECT regionkey FROM hive.{schema}."nation_p$partitions"')) == [0, 1, 2, 3, 4]
    cur = conn.cursor()
    cur.execute(f"SELECT count(*) FROM hive.{schema}.nation_p WHERE regionkey = 1")
    assert cur.fetchall() == [[5]] and cur.stats["processedRows"] == 5                                 # 파티션 하나만 읽었다 (pruning)
    assert "regionkey=1" in run(conn, f'SELECT DISTINCT "$path" FROM hive.{schema}.nation_p WHERE regionkey = 1')[0][0]
    # 파티션 열은 파일 안에 없다: parquet 스키마엔 name, nationkey 뿐
    assert pq.read_schema(files[0], filesystem=s3).names == ["name", "nationkey"]
    # 같은 파티션에 INSERT: 기본은 APPEND(파일 추가), 세션 속성으로 OVERWRITE
    run(conn, f"INSERT INTO hive.{schema}.nation_p VALUES ('X', 100, 1)")
    assert run(conn, f"SELECT count(*) FROM hive.{schema}.nation_p WHERE regionkey = 1")[0][0] == 6
    ow = connect(session_properties={"hive.insert_existing_partitions_behavior": "OVERWRITE"})
    run(ow, f"INSERT INTO hive.{schema}.nation_p VALUES ('Y', 101, 1)")
    assert run(conn, f"SELECT count(*) FROM hive.{schema}.nation_p WHERE regionkey = 1")[0][0] == 1   # 파티션 1 이 통째로 바뀜
    assert run(conn, f"SELECT count(*) FROM hive.{schema}.nation_p")[0][0] == 21                      # 다른 파티션은 그대로


def test_external_table_over_files_written_by_pyarrow(schema, conn, s3):
    loc = f"{LAKE}/{schema}/ext"
    pq.write_table(pa.table({"id": pa.array([1, 2], pa.int64()), "v": ["a", "b"]}), f"{loc}/part-0.parquet", filesystem=s3)
    run(conn, f"CREATE TABLE hive.{schema}.ext (id bigint, v varchar) WITH (external_location = 's3://{loc}', format = 'PARQUET')")
    assert run(conn, f"SELECT * FROM hive.{schema}.ext ORDER BY id") == [[1, "a"], [2, "b"]]
    pq.write_table(pa.table({"id": pa.array([3], pa.int64()), "v": ["c"]}), f"{loc}/part-1.parquet", filesystem=s3)
    assert run(conn, f"SELECT count(*) FROM hive.{schema}.ext")[0][0] == 3                             # 파일 목록은 쿼리 때마다 S3 에서
    # 열 이름으로 맞춘다 (parquet 열 순서가 달라도 되고, 테이블에만 있는 열은 NULL)
    run(conn, f"ALTER TABLE hive.{schema}.ext ADD COLUMN extra integer")
    assert run(conn, f"SELECT extra FROM hive.{schema}.ext WHERE id = 1")[0][0] is None
    run(conn, f"DROP TABLE hive.{schema}.ext")
    assert len(s3_files(s3, loc)) == 2                                                                 # 외부 테이블: 정의만 지우고 파일은 남는다
    for f in s3_files(s3, loc):
        s3.delete_file(f)


def test_partitions_of_external_table_need_sync(schema, conn, s3):
    loc = f"{LAKE}/{schema}/extp"
    for k in (1, 2):
        pq.write_table(pa.table({"id": pa.array([k * 10], pa.int64())}), f"{loc}/k={k}/part-0.parquet", filesystem=s3)
    run(conn, f"CREATE TABLE hive.{schema}.extp (id bigint, k integer) WITH (external_location = 's3://{loc}', format = 'PARQUET', partitioned_by = ARRAY['k'])")
    assert run(conn, f"SELECT count(*) FROM hive.{schema}.extp")[0][0] == 0                            # 디렉터리가 있어도 메타스토어는 모른다
    run(conn, f"CALL hive.system.sync_partition_metadata(schema_name => '{schema}', table_name => 'extp', mode => 'ADD')")
    assert run(conn, f"SELECT k, id FROM hive.{schema}.extp ORDER BY k") == [[1, 10], [2, 20]]
    pq.write_table(pa.table({"id": pa.array([30], pa.int64())}), f"{loc}/k=3/part-0.parquet", filesystem=s3)
    assert run(conn, f"SELECT count(*) FROM hive.{schema}.extp")[0][0] == 2                            # 새 디렉터리도 다시 sync 전엔 안 보인다
    with pytest.raises(trino.exceptions.TrinoUserError) as e:                                         # 파티션 하나만 등록하는 절차는 기본 꺼짐
        run(conn, f"CALL hive.system.register_partition(schema_name => '{schema}', table_name => 'extp', partition_columns => ARRAY['k'], partition_values => ARRAY['3'])")
    assert e.value.error_name == "PERMISSION_DENIED" and "register_partition procedure is disabled" in e.value.message
    run(conn, f"CALL hive.system.sync_partition_metadata(schema_name => '{schema}', table_name => 'extp', mode => 'ADD')")
    assert run(conn, f"SELECT count(*) FROM hive.{schema}.extp")[0][0] == 3
    run(conn, f"DROP TABLE hive.{schema}.extp")
    for f in s3_files(s3, loc):
        s3.delete_file(f)


def test_metastore_knows_definition_not_files(schema, conn, s3):
    """메타스토어에 있는 것: 열, 포맷, 위치, 파티션 목록. 없는 것: 파일 목록/행 수 (ANALYZE 전까지)."""
    run(conn, f"CREATE TABLE hive.{schema}.m AS SELECT * FROM tpch.tiny.region")
    cur = conn.cursor()
    cur.execute(f'SELECT * FROM hive.{schema}."m$properties"')
    row = cur.fetchall()[0]
    props = {d[0]: v for d, v in zip(cur.description, row)}
    # Hive 4 메타스토어에선 "관리 테이블 = ACID" 라 Trino 는 EXTERNAL + external.table.purge=TRUE 로 만든다: 그래서 DROP 이 데이터도 지운다
    assert props["external"] == "TRUE" and props["external.table.purge"] == "TRUE"
    assert props["trino_query_id"].startswith("2026") and props["trino_version"] == "484"                 # Trino 가 남긴 표식
    stats = {r[0]: r for r in run(conn, f"SHOW STATS FOR hive.{schema}.m")}
    assert stats[None][4] == 5.0                                                                        # CTAS 는 행 수 통계를 바로 쓴다
    for f in s3_files(s3, f"{LAKE}/{schema}/m"):
        s3.delete_file(f)                                                                               # 파일을 지워도
    assert run(conn, f"SELECT count(*) FROM hive.{schema}.m")[0][0] == 0                                # 테이블은 남고 비어 보인다
    assert {r[0] for r in run(conn, f"SHOW TABLES FROM hive.{schema}")} >= {"m"}
