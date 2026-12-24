"""notes/08-schema-evolution.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import pyarrow.parquet as pq
import pytest

from tests.conftest import SCRATCH
from tests.test_01_table_and_timeline import props, timeline

WAREHOUSE = SCRATCH / "warehouse"


def save(spark, path, rows, schema, mode="append", **opts):
    w = (spark.createDataFrame(rows, schema).write.format("hudi")
         .option("hoodie.table.name", "t")
         .option("hoodie.datasource.write.recordkey.field", "id")
         .option("hoodie.datasource.write.precombine.field", "ts")
         .option("hoodie.datasource.write.partitionpath.field", "part"))
    for k, v in opts.items():
        w = w.option(k, v)
    w.mode(mode).save(str(path))


def load(spark, path):
    return spark.read.format("hudi").load(str(path))


def data_cols(df):
    return [(n, t) for n, t in df.dtypes if not n.startswith("_hoodie")]


def parquet_files(path):
    """instant(파일명 끝) 순. 이름 전체로 정렬하면 write token(stage id) 때문에 시간 순이 아니다."""
    return sorted((p for p in path.rglob("*.parquet") if ".hoodie" not in p.parts), key=lambda p: p.name.split("_")[-1])


def test_add_column_widens_schema_and_old_rows_read_null(spark, tmp_dir):
    path = tmp_dir / "t"
    save(spark, path, [(1, "a", 100, "p1")], "id int, name string, ts long, part string", mode="overwrite")
    save(spark, path, [(2, "b", 200, "p1", "x@y")], "id int, name string, ts long, part string, email string")
    df = load(spark, path)
    assert data_cols(df) == [("id", "int"), ("name", "string"), ("ts", "bigint"), ("part", "string"), ("email", "string")]
    assert sorted((r.id, r.email) for r in df.collect()) == [(1, None), (2, "x@y")]
    # 옛 행은 같은 파일 그룹으로 다시 쓰였으니(COW) parquet 에도 email 컬럼이 생겼다
    newest = parquet_files(path)[-1]
    assert "email" in pq.read_schema(newest).names
    # 테이블의 최신 스키마는 마지막 커밋 메타데이터에 있다 (.hoodie/.schema 가 아니라)
    assert "email" in load(spark, path).schema.simpleString()


def test_type_promotion_int_to_long_ok_narrowing_rejected(spark, tmp_dir):
    path = tmp_dir / "t"
    save(spark, path, [(1, "a", 100, "p1", 5)], "id int, name string, ts long, part string, qty int", mode="overwrite")
    save(spark, path, [(2, "b", 200, "p1", 5_000_000_000)], "id int, name string, ts long, part string, qty long")
    df = load(spark, path)
    assert dict(data_cols(df))["qty"] == "bigint"
    assert sorted((r.id, r.qty) for r in df.collect()) == [(1, 5), (2, 5_000_000_000)]

    # 예측: long → int 배치는 거부. 실제: 배치 쪽이 테이블 타입(long) 으로 승격되어 그냥 써진다
    save(spark, path, [(3, "c", 300, "p1", 7)], "id int, name string, ts long, part string, qty int")
    assert str(pq.read_schema(parquet_files(path)[-1]).field("qty").type) == "int64"
    # long → string 도 "승격" 으로 허용된다 (옛 값은 문자열로 읽힌다)
    save(spark, path, [(4, "d", 400, "p1", "str")], "id int, name string, ts long, part string, qty string")
    df = load(spark, path)
    assert dict(data_cols(df))["qty"] == "string"
    assert sorted((r.id, r.qty) for r in df.collect()) == [(1, "5"), (2, "5000000000"), (3, "7"), (4, "str")]


def test_missing_column_in_batch(spark, tmp_dir):
    path = tmp_dir / "t"
    save(spark, path, [(1, "a", 100, "p1", "x@y")], "id int, name string, ts long, part string, email string", mode="overwrite")
    # 예측: 컬럼이 빠진 배치는 기본 거부
    with pytest.raises(Exception, match="(?i)schema|column|incompatible"):
        save(spark, path, [(2, "b", 200, "p1")], "id int, name string, ts long, part string")
    # reconcile 을 켜면 빠진 컬럼을 null 로 채워 쓴다
    save(spark, path, [(2, "b", 200, "p1")], "id int, name string, ts long, part string",
         **{"hoodie.datasource.write.reconcile.schema": "true"})
    df = load(spark, path)
    assert sorted((r.id, r.email) for r in df.collect()) == [(1, "x@y"), (2, None)]
    assert "email" in dict(data_cols(df))


def test_column_order_is_matched_by_name(spark, tmp_dir):
    path = tmp_dir / "t"
    save(spark, path, [(1, "a", 100, "p1")], "id int, name string, ts long, part string", mode="overwrite")
    save(spark, path, [("p1", 200, "b", 2)], "part string, ts long, name string, id int")
    df = load(spark, path)
    assert [n for n, _ in data_cols(df)] == ["id", "name", "ts", "part"]            # 테이블 순서 유지
    assert sorted((r.id, r.name, r.ts) for r in df.collect()) == [(1, "a", 100), (2, "b", 200)]


def test_sql_alter_add_column_and_change_type(spark):
    spark.sql("DROP TABLE IF EXISTS t08_alter")
    spark.sql("CREATE TABLE t08_alter (id int, name string, ts long, qty int) USING hudi TBLPROPERTIES (primaryKey='id', preCombineField='ts')")
    try:
        spark.sql("INSERT INTO t08_alter VALUES (1, 'a', 100, 5)")
        spark.sql("ALTER TABLE t08_alter ADD COLUMNS (email string)")                # 추가는 설정 없이 된다
        with pytest.raises(Exception, match="ALTER TABLE CHANGE COLUMN is not supported"):   # 타입 변경은 schema on read 필요
            spark.sql("ALTER TABLE t08_alter ALTER COLUMN qty TYPE bigint")
        spark.conf.set("hoodie.schema.on.read.enable", "true")
        try:
            spark.sql("ALTER TABLE t08_alter ALTER COLUMN qty TYPE bigint")
            with pytest.raises(Exception, match="Cannot update column 'qty' from type 'long' to incompatible type 'int'"):
                spark.sql("ALTER TABLE t08_alter ALTER COLUMN qty TYPE int")
        finally:
            spark.conf.unset("hoodie.schema.on.read.enable")
        cols = {n: t for n, t in spark.table("t08_alter").dtypes}
        assert cols["email"] == "string" and cols["qty"] == "bigint"
        assert spark.sql("SELECT email, qty FROM t08_alter").collect()[0].asDict() == {"email": None, "qty": 5}
        spark.sql("INSERT INTO t08_alter VALUES (2, 'b', 200, 5000000000, 'b@x')")
        assert sorted(tuple(r) for r in spark.sql("SELECT id, qty, email FROM t08_alter").collect()) == [(1, 5, None), (2, 5_000_000_000, "b@x")]
    finally:
        spark.sql("DROP TABLE t08_alter")


def test_rename_and_drop_column_need_schema_on_read(spark):
    spark.sql("DROP TABLE IF EXISTS t08_sor")
    spark.sql("CREATE TABLE t08_sor (id int, name string, ts long, extra string) USING hudi TBLPROPERTIES (primaryKey='id', preCombineField='ts')")
    try:
        spark.sql("INSERT INTO t08_sor VALUES (1, 'a', 100, 'e')")
        with pytest.raises(Exception, match="does not support RENAME COLUMN"):      # Spark 가 거부
            spark.sql("ALTER TABLE t08_sor RENAME COLUMN name TO full_name")
        spark.conf.set("hoodie.schema.on.read.enable", "true")
        spark.conf.set("hoodie.datasource.write.schema.allow.auto.evolution.column.drop", "true")
        try:
            spark.sql("ALTER TABLE t08_sor RENAME COLUMN name TO full_name")
            spark.sql("ALTER TABLE t08_sor DROP COLUMN extra")
            path = WAREHOUSE / "t08_sor"
            assert len([f for f in (path / ".hoodie" / ".schema").iterdir() if f.name.endswith(".schemacommit")]) == 2   # 스키마 이력
            cols = [n for n, _ in spark.table("t08_sor").dtypes if not n.startswith("_hoodie")]
            assert cols == ["id", "full_name", "ts"]
            assert spark.sql("SELECT full_name FROM t08_sor").collect()[0][0] == "a"    # 옛 parquet 의 name 이 full_name 으로 읽힌다
            assert {"name", "extra"} <= set(pq.read_schema(parquet_files(path)[0]).names)   # 파일은 그대로
            spark.sql("INSERT INTO t08_sor VALUES (2, 'b', 200)")
            assert sorted(tuple(r) for r in spark.sql("SELECT id, full_name FROM t08_sor").collect()) == [(1, "a"), (2, "b")]
            assert "full_name" in pq.read_schema(parquet_files(path)[-1]).names      # 새 파일은 새 이름으로 쓴다
        finally:
            spark.conf.unset("hoodie.schema.on.read.enable")
            spark.conf.unset("hoodie.datasource.write.schema.allow.auto.evolution.column.drop")
        # 설정을 끄고 읽어도 스키마 이력 덕에 같은 결과
        assert sorted(tuple(r) for r in spark.sql("SELECT id, full_name FROM t08_sor").collect()) == [(1, "a"), (2, "b")]
    finally:
        spark.sql("DROP TABLE t08_sor")


def test_failed_rename_leaves_requested_instant_that_breaks_next_write(spark):
    """예측: schema.on.read 만 켜면 RENAME 이 된다. 실제: column.drop 허용이 없어 실패하고, 실패가 requested instant 를 남겨 다음 쓰기를 깨뜨린다."""
    spark.sql("DROP TABLE IF EXISTS t08_bad")
    spark.sql("CREATE TABLE t08_bad (id int, name string, ts long) USING hudi TBLPROPERTIES (primaryKey='id', preCombineField='ts')")
    path = WAREHOUSE / "t08_bad"
    try:
        spark.sql("INSERT INTO t08_bad VALUES (1, 'a', 100)")
        spark.conf.set("hoodie.schema.on.read.enable", "true")
        try:
            with pytest.raises(Exception, match="Fields missing from incoming schema: \\{name\\}"):
                spark.sql("ALTER TABLE t08_bad RENAME COLUMN name TO full_name")
            dangling = [f for f in timeline(path) if f.endswith(".commit.requested")]
            assert len(dangling) == 2                                                  # INSERT 것 + 실패한 RENAME 것
            # 뒤이어 성공한 ALTER 가 있으면 다음 INSERT 가 "Found commits after time" 으로 롤백에 실패한다
            spark.conf.set("hoodie.datasource.write.schema.allow.auto.evolution.column.drop", "true")
            spark.sql("ALTER TABLE t08_bad RENAME COLUMN name TO full_name")
            with pytest.raises(Exception, match="Failed to rollback"):
                spark.sql("INSERT INTO t08_bad VALUES (2, 'b', 200)")
            # 실패한 INSERT 는 rollback 도 requested/inflight 로 남긴다
            leftovers = [f for f in timeline(path) if ".rollback." in f or f == dangling[1]]
            assert sorted(f.split(".", 1)[1] for f in leftovers) == ["commit.requested", "rollback.inflight", "rollback.requested"]
            # 복구: 남은 requested/rollback 파일을 지우면 된다 (12장에서 정식 rollback 을 본다)
            for f in leftovers:
                (path / ".hoodie" / "timeline" / f).unlink()
            spark.sql("INSERT INTO t08_bad VALUES (2, 'b', 200)")
            assert sorted(tuple(r) for r in spark.sql("SELECT id, full_name FROM t08_bad").collect()) == [(1, "a"), (2, "b")]
        finally:
            spark.conf.unset("hoodie.schema.on.read.enable")
            spark.conf.unset("hoodie.datasource.write.schema.allow.auto.evolution.column.drop")
    finally:
        spark.sql("DROP TABLE t08_bad")
