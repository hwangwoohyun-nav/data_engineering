"""notes/09-snowpark.md 의 증거. Snowpark 는 진짜 커넥터 위에서 돌므로 fakesnow 서버에 붙는다 (patch 모드는 안 된다, 00장)."""
from decimal import Decimal

import pytest
from snowflake.snowpark import Row, Session
from snowflake.snowpark.exceptions import SnowparkSQLException
from snowflake.snowpark.functions import col, count, sum as sum_, when
from snowflake.snowpark.types import DecimalType, LongType, StringType


@pytest.fixture(scope="module")
def session(fakesnow_server, server_cur):
    server_cur.execute("create table o (id int, cust varchar, amt number(10,2))")
    server_cur.execute("insert into o values (1, 'ann', 10), (2, 'bob', 20), (3, 'ann', 30)")
    server_cur.execute("create table c (cust varchar, city varchar)")
    server_cur.execute("insert into c values ('ann', 'seoul'), ('bob', 'busan')")
    s = Session.builder.configs({**fakesnow_server, "database": "LEARN_09", "schema": "PUBLIC"}).create()
    yield s
    s.connection.close()      # s.close() 는 SYSTEM$CANCEL_ALL_QUERIES 를 부르는데 fakesnow 에 없다


def test_session_wraps_a_connector_connection(session):
    assert (session.get_current_database(), session.get_current_schema()) == ('"LEARN_09"', '"PUBLIC"')   # 따옴표 친 식별자로 돌려준다
    assert session.sql("select 1 as x").collect() == [Row(X=1)]           # session.sql 도 DataFrame (lazy)
    assert type(session.connection).__name__ == "SnowflakeConnection"      # 02장의 그 커넥션


def test_dataframe_is_lazy_sql(session):
    df = session.table("o").filter(col("amt") > 15).select("id", "cust")
    assert df.queries["queries"] == ['SELECT "ID", "CUST" FROM o WHERE ("AMT" > 15 :: INT)']   # 아직 아무것도 안 보냈다
    with session.query_history() as history:
        df2 = df.sort("id")                                                 # 변환은 쿼리를 만들지 않는다
        assert history.queries == []
        rows = df2.collect()                                                # 액션이 한 번 보낸다
    assert rows == [Row(ID=2, CUST="bob"), Row(ID=3, CUST="ann")]
    assert [q.sql_text for q in history.queries] == ['SELECT "ID", "CUST" FROM o WHERE ("AMT" > 15 :: INT) ORDER BY "ID" ASC NULLS FIRST']


def test_rows_columns_and_schema(session):
    df = session.table("o")
    assert df.columns == ["ID", "CUST", "AMT"]
    assert [(f.name, type(f.datatype)) for f in df.schema.fields] == [("ID", LongType), ("CUST", StringType), ("AMT", DecimalType)]
    assert df.schema["AMT"].datatype == DecimalType(10, 2)
    first = df.sort("id").first()
    assert first == Row(ID=1, CUST="ann", AMT=Decimal("10.00")) and first["CUST"] == "ann" and first.as_dict()["ID"] == 1
    assert df.select(col("cust"), col("CUST")).columns == ["CUST", "CUST"]   # 식별자 규칙 그대로: 따옴표 없는 이름은 대문자
    assert str(df.sort("id").to_pandas()["ID"].dtype) == "int64"


def test_transformations_compose(session):
    o = session.table("o")
    assert o.group_by("cust").agg(sum_("amt").alias("total"), count("*").alias("n")).sort("cust").collect() \
        == [Row(CUST="ann", TOTAL=Decimal("40.00"), N=2), Row(CUST="bob", TOTAL=Decimal("20.00"), N=1)]
    assert o.join(session.table("c"), "cust").select("id", "city").sort("id").collect() \
        == [Row(ID=1, CITY="seoul"), Row(ID=2, CITY="busan"), Row(ID=3, CITY="seoul")]
    assert o.with_column("size", when(col("amt") > 15, "big").otherwise("small")).select("id", "size").sort("id").collect() \
        == [Row(ID=1, SIZE="small"), Row(ID=2, SIZE="big"), Row(ID=3, SIZE="big")]
    assert o.select("id").union(o.select("id")).count() == 3 and o.select("id").union_all(o.select("id")).count() == 6   # UNION 은 DISTINCT
    assert o.select("cust").distinct().count() == 2 and o.drop("amt").rename("cust", "customer").columns == ["ID", "CUSTOMER"]
    assert "GROUP BY" in o.group_by("cust").agg(sum_("amt")).queries["queries"][0]


def test_write_save_as_table(session, server_cur):
    session.table("o").filter(col("amt") > 15).write.save_as_table("big", mode="overwrite")
    assert server_cur.execute("select id from big order by id").fetchall() == [(2,), (3,)]     # 커넥터로도 보인다
    session.table("o").filter(col("amt") <= 15).write.mode("append").save_as_table("big")
    assert server_cur.execute("select count(*) from big").fetchone() == (3,)
    assert session.table("big").count() == 3


def test_create_dataframe_needs_server_side_binding(session):
    # fakesnow 기준: create_dataframe 은 VALUES (?, ?) + qmark 바인딩을 보내는데 fakesnow 가 못 받는다. 실 계정에서는 된다.
    with pytest.raises(SnowparkSQLException, match="Values were not provided"):
        session.create_dataframe([[1, "a"], [2, "b"]], schema=["id", "name"])
    # 우회: VALUES 를 SQL 로 직접
    assert session.sql("select * from values (1, 'a'), (2, 'b') as t(id, name)").collect() == [Row(ID=1, NAME="a"), Row(ID=2, NAME="b")]


def test_local_testing_mode_runs_without_any_server():
    local = Session.builder.config("local_testing", True).create()
    try:
        df = local.create_dataframe([[1, "a", 10], [2, "b", 20], [2, "c", 5]], schema=["id", "name", "amt"])
        assert df.filter(col("amt") > 5).group_by("id").agg(sum_("amt").alias("total")).sort("id").collect() \
            == [Row(ID=1, TOTAL=10), Row(ID=2, TOTAL=20)]
        assert df.queries["queries"] == ["SELECT MOCK_TEST_FAKE_QUERY()"]      # SQL 을 만들지 않는다
        with pytest.raises(NotImplementedError, match="Session.sql is not supported"):
            local.sql("select 1")
    finally:
        local.close()
