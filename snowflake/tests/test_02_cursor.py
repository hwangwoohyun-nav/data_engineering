"""notes/02-cursor.md 의 증거. 커서 동작은 진짜 커넥터 코드가 돌도록 fakesnow HTTP 서버(server_conn)에 붙는다."""
import datetime as dt
from decimal import Decimal

import pandas as pd
import pytest
import snowflake.connector
from snowflake.connector import DictCursor
from snowflake.connector.constants import FIELD_ID_TO_NAME
from snowflake.connector.errors import ProgrammingError



@pytest.fixture(scope="module", autouse=True)
def table(server_cur):
    server_cur.execute("create table t (id int, name varchar, amt number(10,2), ts timestamp_ntz)")
    server_cur.execute("insert into t values (1, 'a', 1.50, '2024-01-01 10:00:00'), (2, 'b', 2.25, '2024-01-02 10:00:00'), (3, 'c', null, null)")


def test_execute_returns_the_cursor_and_fetch_variants(server_cur):
    assert server_cur.execute("select id from t order by id") is server_cur   # 체이닝
    assert server_cur.fetchone() == (1,)
    assert server_cur.fetchmany(1) == [(2,)]
    assert server_cur.fetchall() == [(3,)]                                           # 남은 것만
    assert server_cur.fetchone() is None                                             # 다 읽으면 None
    server_cur.execute("select id from t order by id")
    assert [row[0] for row in server_cur] == [1, 2, 3]                               # 커서는 iterable


def test_description_carries_snowflake_type_metadata(server_cur):
    server_cur.execute("select id, name, amt, ts from t")
    meta = [(d.name, FIELD_ID_TO_NAME[d.type_code], d.precision, d.scale, d.is_nullable) for d in server_cur.description]
    assert meta == [("ID", "FIXED", 38, 0, True), ("NAME", "TEXT", None, None, True),
                    ("AMT", "FIXED", 10, 2, True), ("TS", "TIMESTAMP_NTZ", 0, 9, True)]
    assert FIELD_ID_TO_NAME[0] == "FIXED" and FIELD_ID_TO_NAME[2] == "TEXT"   # NUMBER 계열은 전부 FIXED


def test_rowcount_and_query_id(server_cur):
    server_cur.execute("insert into t values (4, 'd', 4.00, '2024-01-04 10:00:00')")
    assert server_cur.rowcount == 1
    first = server_cur.sfqid
    server_cur.execute("select * from t")
    assert server_cur.rowcount == 4 and server_cur.sfqid != first                           # 문장마다 새 query id
    server_cur.execute("delete from t where id = 4")
    assert server_cur.rowcount == 1


def test_default_paramstyle_is_pyformat(server_cur):
    assert snowflake.connector.paramstyle == "pyformat"
    assert server_cur.execute("select name from t where id = %s", (2,)).fetchone() == ("b",)
    assert server_cur.execute("select name from t where id = %(id)s", {"id": 2}).fetchone() == ("b",)
    with pytest.raises(TypeError, match="not all arguments converted"):
        server_cur.execute("select name from t where id = ?", (2,))   # pyformat 바인딩은 클라이언트의 % 포매팅이다: ? 는 자리가 아니므로 Python TypeError
    # 파라미터 없이 보내면 ? 가 그대로 서버로 가서 SQL 에러
    with pytest.raises(ProgrammingError):
        server_cur.execute("select name from t where id = ?")


def test_qmark_paramstyle_is_a_module_global_applied_at_connect(fakesnow_server):
    snowflake.connector.paramstyle = "qmark"
    try:
        c = snowflake.connector.connect(**fakesnow_server, database="LEARN_02", schema="PUBLIC")
        q = c.cursor()
        assert q.execute("select name from t where id = ?", (2,)).fetchone() == ("b",)
        with pytest.raises(ProgrammingError):
            q.execute("select name from t where id = %s", (2,))
        c.close()
    finally:
        snowflake.connector.paramstyle = "pyformat"


def test_bound_python_types_round_trip(server_cur):
    server_cur.execute("insert into t values (%s, %s, %s, %s)", (10, "ten", Decimal("10.10"), dt.datetime(2024, 1, 10, 10, 0)))
    row = server_cur.execute("select id, name, amt, ts from t where id = %s", (10,)).fetchone()
    assert row == (10, "ten", Decimal("10.10"), dt.datetime(2024, 1, 10, 10, 0))
    assert server_cur.execute("select count(*) from t where id in (%s, %s)", (1, 10)).fetchone() == (2,)
    server_cur.execute("delete from t where id = 10")


def test_executemany_sums_rowcount(server_cur):
    server_cur.executemany("insert into t (id, name) values (%s, %s)", [(20, "x"), (21, "y"), (22, "z")])
    assert server_cur.rowcount == 3
    assert server_cur.execute("select count(*) from t where id >= 20").fetchone() == (3,)
    server_cur.execute("delete from t where id >= 20")


def test_execute_string_runs_several_statements(server_conn):
    cursors = server_conn.execute_string("select 1 as a; select 2 as b;")
    assert [c.fetchall() for c in cursors] == [[(1,)], [(2,)]]
    assert [c.description[0].name for c in cursors] == ["A", "B"]


def test_dict_cursor_returns_dicts(server_conn):
    d = server_conn.cursor(DictCursor)
    assert d.execute("select id, name from t where id = 1").fetchone() == {"ID": 1, "NAME": "a"}


def test_fetch_pandas_and_result_batches(server_cur):
    df = server_cur.execute("select id, name, amt, ts from t order by id").fetch_pandas_all()
    assert list(df.columns) == ["ID", "NAME", "AMT", "TS"]
    assert str(df["ID"].dtype) == "int64" and str(df["TS"].dtype) == "datetime64[ns]"
    assert df["AMT"].iloc[0] == Decimal("1.50") and pd.isna(df["AMT"].iloc[2])
    server_cur.execute("select id from t order by id")
    batches = server_cur.get_result_batches()
    assert sum(b.rowcount for b in batches) == 3
    assert pd.concat(b.to_pandas() for b in batches)["ID"].tolist() == [1, 2, 3]


def test_closed_cursor_rejects_execute(server_conn):
    c = server_conn.cursor()
    c.close()
    with pytest.raises(Exception):
        c.execute("select 1")
