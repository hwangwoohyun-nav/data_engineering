"""notes/07-spark-sql.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import time
from pathlib import Path

import pytest

from tests.conftest import SCRATCH
from tests.test_01_table_and_timeline import props, timeline, write
from tests.test_06_partition_keygen import dirs

WAREHOUSE = SCRATCH / "warehouse"


@pytest.fixture
def table(spark):
    """테스트마다 고유 이름의 테이블을 만들고 끝나면 DROP 한다."""
    made = []

    def _create(name, ddl_tail, cols="id int, name string, ts long, part string"):
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql(f"CREATE TABLE {name} ({cols}) USING hudi {ddl_tail}")
        made.append(name)
        return name

    yield _create
    for name in made:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def rows(spark, name, cols="id, name, ts"):
    return sorted(tuple(r) for r in spark.sql(f"SELECT {cols} FROM {name}").collect())


def test_create_table_makes_hoodie_dir_without_commit(spark, table):
    t = table("t07_create", "TBLPROPERTIES (primaryKey = 'id', preCombineField = 'ts', type = 'cow') PARTITIONED BY (part)")
    path = WAREHOUSE / t
    p = props(path)
    assert p["hoodie.table.recordkey.fields"] == "id" and p["hoodie.table.ordering.fields"] == "ts"
    assert p["hoodie.table.type"] == "COPY_ON_WRITE" and p["hoodie.table.partition.fields"] == "part"
    assert timeline(path) == []                                          # 커밋은 아직 없다
    assert p["hoodie.datasource.write.hive_style_partitioning"] == "true"   # SQL 테이블은 hive style 이 기본
    assert "hoodie.table.create.schema" in p                             # 스키마를 테이블 속성에 저장
    desc = {r.col_name: r.data_type for r in spark.sql(f"DESCRIBE EXTENDED {t}").collect()}
    assert desc["Type"] == "MANAGED" and desc["Provider"] == "hudi"

    spark.sql(f"INSERT INTO {t} VALUES (1, 'a', 100, 'p1')")
    assert dirs(path) == ["part=p1"]
    assert len([x for x in timeline(path) if x.endswith(".commit")]) == 1


def test_insert_into_default_operation(spark, table):
    t = table("t07_insert", "TBLPROPERTIES (primaryKey = 'id', preCombineField = 'ts') PARTITIONED BY (part)")
    spark.sql(f"INSERT INTO {t} VALUES (1, 'a', 100, 'p1')")
    spark.sql(f"INSERT INTO {t} VALUES (1, 'b', 200, 'p1')")
    assert rows(spark, t) == [(1, "a", 100), (1, "b", 200)]              # insert: 같은 키가 2행
    spark.sql(f"INSERT INTO {t} VALUES (1, 'c', 50, 'p1')")
    assert len(rows(spark, t)) == 3

    # 세션 설정으로 upsert 로 바꿀 수 있다
    spark.conf.set("hoodie.spark.sql.insert.into.operation", "upsert")
    try:
        u = table("t07_upsert", "TBLPROPERTIES (primaryKey = 'id', preCombineField = 'ts') PARTITIONED BY (part)")
        spark.sql(f"INSERT INTO {u} VALUES (1, 'a', 100, 'p1')")
        spark.sql(f"INSERT INTO {u} VALUES (1, 'b', 200, 'p1')")
        spark.sql(f"INSERT INTO {u} VALUES (1, 'c', 50, 'p1')")           # 옛 ts → 무시 (EVENT_TIME_ORDERING)
        assert rows(spark, u) == [(1, "b", 200)]
    finally:
        spark.conf.unset("hoodie.spark.sql.insert.into.operation")


def test_update_delete_merge(spark, table):
    t = table("t07_dml", "TBLPROPERTIES (primaryKey = 'id', preCombineField = 'ts') PARTITIONED BY (part)")
    spark.sql(f"INSERT INTO {t} VALUES (1, 'a', 100, 'p1'), (2, 'b', 100, 'p1'), (3, 'c', 100, 'p2')")
    spark.sql(f"UPDATE {t} SET name = 'a2', ts = 200 WHERE id = 1")
    spark.sql(f"DELETE FROM {t} WHERE id = 2")
    assert rows(spark, t) == [(1, "a2", 200), (3, "c", 100)]

    # VALUES 의 300 은 int 라 타입이 다르다. Hudi 는 ordering 필드 타입 불일치를 거부한다
    spark.sql(f"CREATE OR REPLACE TEMP VIEW src_int AS SELECT * FROM VALUES (1, 'merged', 300, 'p1') AS v(id, name, ts, part)")
    with pytest.raises(Exception, match="Ordering field data type mismatch"):
        spark.sql(f"MERGE INTO {t} AS tgt USING src_int ON tgt.id = src_int.id WHEN MATCHED THEN UPDATE SET *")

    spark.sql(f"CREATE OR REPLACE TEMP VIEW src AS SELECT id, name, CAST(ts AS BIGINT) AS ts, part FROM VALUES (1, 'merged', 300, 'p1'), (3, 'x', 0, 'p2'), (4, 'd', 100, 'p2') AS v(id, name, ts, part)")
    spark.sql(f"""
        MERGE INTO {t} AS tgt USING src ON tgt.id = src.id
        WHEN MATCHED AND src.ts = 0 THEN DELETE
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    # 예측: 3 은 DELETE 절로 지워진다. 실제: 소스 ts=0 이 기존 ts=100 보다 작아 EVENT_TIME_ORDERING 이 삭제도 무시한다
    assert rows(spark, t) == [(1, "merged", 300), (3, "c", 100), (4, "d", 100)]
    spark.sql(f"CREATE OR REPLACE TEMP VIEW src_del AS SELECT 3 AS id, 'x' AS name, CAST(999 AS BIGINT) AS ts, 'p2' AS part")
    spark.sql(f"MERGE INTO {t} AS tgt USING src_del ON tgt.id = src_del.id WHEN MATCHED THEN DELETE")
    assert rows(spark, t) == [(1, "merged", 300), (4, "d", 100)]       # ordering 값이 크면 지워진다
    acts = [x.split(".")[-1] for x in timeline(WAREHOUSE / t) if not x.endswith((".requested", ".inflight"))]
    assert acts == ["commit"] * 5                                        # insert, update, delete, merge, merge 각각 한 커밋

    # 예측: ON 조건에 primaryKey 가 없으면 거부. 실제: ON 은 검사하지 않고 "소스에 primaryKey 컬럼이 있는지" 만 본다
    spark.sql(f"MERGE INTO {t} AS tgt USING src ON tgt.name = src.name WHEN MATCHED THEN UPDATE SET ts = src.ts")   # src 에 id 가 있어 통과
    spark.sql("CREATE OR REPLACE TEMP VIEW src_noid AS SELECT 'd' AS name, CAST(900 AS BIGINT) AS ts")
    with pytest.raises(Exception, match="Failed to resolve primary key `id` w/in the source-table output"):
        spark.sql(f"MERGE INTO {t} AS tgt USING src_noid ON tgt.name = src_noid.name WHEN MATCHED THEN UPDATE SET ts = src_noid.ts")


def test_ctas_uses_bulk_insert(spark, table):
    spark.sql("CREATE OR REPLACE TEMP VIEW src07 AS SELECT * FROM VALUES (1, 'a', 100, 'p1'), (1, 'dup', 200, 'p1') AS v(id, name, ts, part)")
    spark.sql("DROP TABLE IF EXISTS t07_ctas")
    spark.sql("CREATE TABLE t07_ctas USING hudi TBLPROPERTIES (primaryKey = 'id', preCombineField = 'ts') PARTITIONED BY (part) AS SELECT * FROM src07")
    try:
        assert rows(spark, "t07_ctas") == [(1, "a", 100), (1, "dup", 200)]   # bulk_insert: 중복 키 그대로
        rec = spark.sql("CALL show_commits(table => 't07_ctas')").collect()[0].asDict()
        assert rec["action"] == "commit" and rec["total_records_written"] == 2
        assert props(WAREHOUSE / "t07_ctas")["hoodie.table.recordkey.fields"] == "id"
    finally:
        spark.sql("DROP TABLE t07_ctas")


def test_external_table_from_dataframe_path(spark, tmp_dir):
    path = tmp_dir / "df_table"
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite")          # DataFrame API 로 만든 테이블 (hive style 아님)
    spark.sql(f"CREATE TABLE t07_ext USING hudi LOCATION '{path}'")
    try:
        desc = {r.col_name: r.data_type for r in spark.sql("DESCRIBE EXTENDED t07_ext").collect()}
        assert desc["Type"] == "EXTERNAL"
        assert "primaryKey=id" in desc["Table Properties"] and "orderingFields=ts" in desc["Table Properties"]   # hoodie.properties 에서 유추
        spark.sql("INSERT INTO t07_ext VALUES (2, 'b', 200, 'p2')")
        assert dirs(path) == ["p1", "p2"]                                 # 기존 테이블 설정(hive style 아님)을 따른다
        spark.sql("UPDATE t07_ext SET name = 'a2' WHERE id = 1")
        assert rows(spark, "t07_ext") == [(1, "a2", 100), (2, "b", 200)]
        cols = spark.sql("SELECT * FROM t07_ext").columns
        assert cols[:5] == ["_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name"]
    finally:
        spark.sql("DROP TABLE t07_ext")
    assert (path / ".hoodie").exists()                                    # external: 파일은 남는다


def test_drop_managed_table_deletes_files(spark):
    spark.sql("DROP TABLE IF EXISTS t07_managed")
    spark.sql("CREATE TABLE t07_managed (id int, name string, ts long) USING hudi TBLPROPERTIES (primaryKey = 'id', preCombineField = 'ts')")
    spark.sql("INSERT INTO t07_managed VALUES (1, 'a', 100)")
    path = WAREHOUSE / "t07_managed"
    assert path.exists()
    spark.sql("DROP TABLE t07_managed")
    assert not path.exists()


def test_time_travel_sql(spark, table):
    t = table("t07_tt", "TBLPROPERTIES (primaryKey = 'id', preCombineField = 'ts')", cols="id int, name string, ts long")
    spark.sql(f"INSERT INTO {t} VALUES (1, 'v1', 100)")
    first = [x for x in timeline(WAREHOUSE / t) if x.endswith(".commit")][0].split("_")[0]
    time.sleep(1.1)                                                       # 두 커밋이 같은 초에 들어가지 않게
    spark.sql(f"UPDATE {t} SET name = 'v2' WHERE id = 1")
    assert rows(spark, t) == [(1, "v2", 100)]
    assert sorted(tuple(r) for r in spark.sql(f"SELECT id, name, ts FROM {t} TIMESTAMP AS OF '{first}'").collect()) == [(1, "v1", 100)]
    # yyyy-MM-dd HH:mm:ss 형식은 그 초의 끝으로 해석된다 (instant 는 로컬 시간대)
    pretty = f"{first[:4]}-{first[4:6]}-{first[6:8]} {first[8:10]}:{first[10:12]}:{first[12:14]}"
    assert spark.sql(f"SELECT name FROM {t} TIMESTAMP AS OF '{pretty}'").collect()[0][0] == "v1"
    # 밀리초를 뺀 14자리 instant 는 그 초의 시작(…000) 이라 첫 커밋보다 앞 → 예외가 아니라 빈 결과
    assert spark.sql(f"SELECT name FROM {t} TIMESTAMP AS OF '{first[:14]}'").collect() == []
    assert spark.sql(f"SELECT name FROM {t} TIMESTAMP AS OF '{int(first) - 1}'").collect() == []
