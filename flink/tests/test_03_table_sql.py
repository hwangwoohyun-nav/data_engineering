"""notes/03-table-sql.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import os

import pytest
from py4j.protocol import Py4JJavaError
from pyflink.common import Row, Types
from pyflink.datastream import RuntimeExecutionMode
from pyflink.table import StreamTableEnvironment
from pyflink.table.expressions import col
from pyflink.util.exceptions import TableException

from conftest import new_env

DATA = [(1, "a"), (2, "b"), (3, "a")]


def kinds(rows):
    return [(r.get_row_kind().name, tuple(r)) for r in rows]


def test_table_api_and_sql_give_the_same_answer(tenv_batch):
    t = tenv_batch.from_elements(DATA, ["id", "k"])
    assert t.get_schema().get_field_names() == ["id", "k"]
    api = t.group_by(col("k")).select(col("k"), col("id").sum.alias("s")).execute().collect()
    tenv_batch.create_temporary_view("t", t)
    sql = tenv_batch.sql_query("SELECT k, SUM(id) AS s FROM t GROUP BY k").execute().collect()
    assert sorted(tuple(r) for r in api) == sorted(tuple(r) for r in sql) == [("a", 4), ("b", 2)]
    assert tenv_batch.list_temporary_tables() == ["t"]
    assert (tenv_batch.get_current_catalog(), tenv_batch.get_current_database()) == ("default_catalog", "default_database")
    assert tenv_batch.sql_query("SELECT * FROM t ORDER BY id").to_pandas().to_dict("records") == [
        {"id": 1, "k": "a"}, {"id": 2, "k": "b"}, {"id": 3, "k": "a"}]


def test_streaming_aggregate_is_a_changelog_but_batch_is_final_only(tenv_stream, tenv_batch):
    for tenv in (tenv_stream, tenv_batch):
        tenv.create_temporary_view("t", tenv.from_elements(DATA, ["id", "k"]))
    q = "SELECT k, SUM(id) AS s FROM t GROUP BY k"
    assert kinds(tenv_stream.sql_query(q).execute().collect()) == [
        ("INSERT", ("a", 1)), ("INSERT", ("b", 2)), ("UPDATE_BEFORE", ("a", 1)), ("UPDATE_AFTER", ("a", 4))]
    assert sorted(kinds(tenv_batch.sql_query(q).execute().collect())) == [("INSERT", ("a", 4)), ("INSERT", ("b", 2))]
    append_only = tenv_stream.sql_query("SELECT k, id FROM t WHERE id > 1").execute().collect()
    assert kinds(append_only) == [("INSERT", ("b", 2)), ("INSERT", ("a", 3))]      # 필터/프로젝션은 INSERT 만


def test_python_int_becomes_bigint_and_sink_schema_must_match(tenv_batch, tmp_path):
    t = tenv_batch.from_elements(DATA, ["id", "k"])
    assert "id: BIGINT" in str(t.get_schema())
    tenv_batch.create_temporary_view("t", t)
    tenv_batch.execute_sql(f"CREATE TEMPORARY TABLE out_int (id INT, k STRING) WITH ('connector'='filesystem', 'path'='{tmp_path}/int', 'format'='csv')")
    with pytest.raises(Py4JJavaError, match="Column types of query result and sink .* do not match"):
        tenv_batch.execute_sql("INSERT INTO out_int SELECT * FROM t")


def test_insert_is_async_and_filesystem_roundtrip(tenv_batch, tmp_path):
    tenv_batch.create_temporary_view("t", tenv_batch.from_elements(DATA, ["id", "k"]))
    ddl = tenv_batch.execute_sql(f"CREATE TEMPORARY TABLE out_csv (id BIGINT, k STRING) WITH ('connector'='filesystem', 'path'='{tmp_path}/csv', 'format'='csv')")
    assert [tuple(r) for r in ddl.collect()] == [("OK",)]
    result = tenv_batch.execute_sql("INSERT INTO out_csv SELECT * FROM t")
    assert result.get_job_client() is not None             # INSERT 는 잡을 제출하고 바로 돌아온다
    result.wait()                                           # 끝날 때까지 기다려야 파일이 보장된다
    files = os.listdir(tmp_path / "csv")
    assert len(files) == 1 and files[0].startswith("part-")
    assert sorted(open(tmp_path / "csv" / files[0]).read().split()) == ["1,a", "2,b", "3,a"]
    assert sorted(tuple(r) for r in tenv_batch.sql_query("SELECT * FROM out_csv").execute().collect()) == DATA
    tenv_batch.from_path("t").execute_insert("out_csv").wait()   # Table API 버전
    assert len(os.listdir(tmp_path / "csv")) == 2


def test_datagen_bounded_source(tenv_stream):
    tenv_stream.execute_sql("""
        CREATE TEMPORARY TABLE gen (id BIGINT, name STRING, ts TIMESTAMP_LTZ(3)) WITH (
            'connector' = 'datagen', 'number-of-rows' = '5',
            'fields.id.kind' = 'sequence', 'fields.id.start' = '1', 'fields.id.end' = '5',
            'fields.name.length' = '3')""")
    rows = tenv_stream.sql_query("SELECT id, CHAR_LENGTH(name) FROM gen").execute().collect()
    assert sorted(tuple(r) for r in rows) == [(1, 3), (2, 3), (3, 3), (4, 3), (5, 3)]


def test_datastream_to_table_needs_type_info():
    env = new_env()
    st = StreamTableEnvironment.create(env)
    typed = env.from_collection(DATA, type_info=Types.TUPLE([Types.INT(), Types.STRING()]))
    assert st.from_data_stream(typed).get_schema().get_field_names() == ["f0", "f1"]
    renamed = st.from_data_stream(typed, col("f0").alias("id"), col("f1").alias("k"))
    assert renamed.get_schema().get_field_names() == ["id", "k"]
    named_rows = env.from_collection([Row(id=1, k="a")], type_info=Types.ROW_NAMED(["id", "k"], [Types.INT(), Types.STRING()]))
    assert st.from_data_stream(named_rows).get_schema().get_field_names() == ["id", "k"]

    pickled = st.from_data_stream(env.from_collection(DATA))      # 타입 없는 스트림
    assert pickled.get_schema().get_field_names() == ["f0"]
    assert "RAW" in str(pickled.get_schema().get_field_data_type("f0"))   # 컬럼 하나짜리 불투명 바이트
    assert [tuple(r) for r in pickled.execute().collect()] == [((1, "a"),), ((2, "b"),), ((3, "a"),)]


def test_table_to_datastream_append_only_vs_changelog():
    env = new_env()
    st = StreamTableEnvironment.create(env)
    t = st.from_data_stream(env.from_collection(DATA, type_info=Types.TUPLE([Types.INT(), Types.STRING()])),
                            col("f0").alias("id"), col("f1").alias("k"))
    back = st.to_data_stream(t.select(col("id") * 10, col("k")))
    assert "RowTypeInfo" in str(back.get_type())
    assert [tuple(r) for r in back.execute_and_collect()] == [(10, "a"), (20, "b"), (30, "a")]

    agg = t.group_by(col("k")).select(col("k"), col("id").sum.alias("s"))
    with pytest.raises(TableException, match="doesn't support consuming update changes"):
        st.to_data_stream(agg)
    assert kinds(st.to_changelog_stream(agg).execute_and_collect()) == [
        ("INSERT", ("a", 1)), ("INSERT", ("b", 2)), ("UPDATE_BEFORE", ("a", 1)), ("UPDATE_AFTER", ("a", 4))]

    batch_env = new_env(RuntimeExecutionMode.BATCH)
    stb = StreamTableEnvironment.create(batch_env)
    assert stb.get_config().get("execution.runtime-mode", None) == "BATCH"   # env 의 실행 모드를 따라간다
    tb = stb.from_data_stream(batch_env.from_collection(DATA, type_info=Types.TUPLE([Types.INT(), Types.STRING()])),
                              col("f0").alias("id"), col("f1").alias("k"))
    rows = tb.group_by(col("k")).select(col("k"), col("id").sum.alias("s")).execute().collect()
    assert sorted(kinds(rows)) == [("INSERT", ("a", 4)), ("INSERT", ("b", 2))]
