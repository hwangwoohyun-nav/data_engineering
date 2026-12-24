"""notes/03-types.md 의 증거. Python 타입 매핑은 진짜 커넥터가 하므로 fakesnow 서버(server_cur)에 붙는다."""
import datetime as dt
from decimal import Decimal

import pytest
from snowflake.connector.constants import FIELD_ID_TO_NAME
from snowflake.connector.errors import ProgrammingError


def describe(cur, table):
    return {name: typ for name, typ, *_ in cur.execute(f"describe table {table}").fetchall()}


def info_schema(cur, table):
    rows = cur.execute("select column_name, data_type, numeric_precision, numeric_scale, character_maximum_length "
                       "from information_schema.columns where table_schema = 'PUBLIC' and table_name = %s "
                       "order by ordinal_position", (table,)).fetchall()
    return {r[0]: r[1:] for r in rows}


def test_integer_and_float_aliases_collapse_to_number_and_float(server_cur):
    server_cur.execute("create table n (a int, b integer, c bigint, d smallint, e tinyint, f byteint, "
                       "g number, h decimal, i numeric, j number(10,2), k number(5), l float, m double, n real, o double precision)")
    d = describe(server_cur, "n")
    assert {d[c] for c in "ABCDEFGHI"} == {"NUMBER(38,0)"}          # 정수 별칭은 전부 NUMBER(38,0)
    assert d["J"] == "NUMBER(10,2)" and d["K"] == "NUMBER(5,0)"     # precision 만 주면 scale 0
    assert {d[c] for c in "LMNO"} == {"FLOAT"}                     # 실수 별칭은 전부 FLOAT (배정도)
    i = info_schema(server_cur, "N")
    assert i["A"] == ("NUMBER", 38, 0, None) and i["J"] == ("NUMBER", 10, 2, None) and i["L"][0] == "FLOAT"


def test_python_types_depend_on_scale(server_cur):
    server_cur.execute("insert into n (a, j, l) values (1, 1.5, 1.5)")
    a, j, l = server_cur.execute("select a, j, l from n").fetchone()
    assert (type(a), type(j), type(l)) == (int, Decimal, float)   # scale 0 → int, scale>0 → Decimal, FLOAT → float
    assert j == Decimal("1.50")                                    # 선언한 scale 만큼 자리가 붙는다
    meta = [(FIELD_ID_TO_NAME[d.type_code], d.precision, d.scale) for d in server_cur.description]
    assert meta == [("FIXED", 38, 0), ("FIXED", 10, 2), ("REAL", None, None)]


def test_number_scale_rounds_and_precision_overflow_fails(server_cur):
    server_cur.execute("insert into n (j) values (1.999)")
    assert server_cur.execute("select j from n where j > 1.9").fetchone() == (Decimal("2.00"),)   # 반올림, 잘림 아님
    with pytest.raises(ProgrammingError):
        server_cur.execute("insert into n (j) values (123456789.12)")          # NUMBER(10,2) 는 정수부 8자리까지
    with pytest.raises(ProgrammingError):
        server_cur.execute("insert into n (k) values (123456)")                # NUMBER(5,0)
    assert server_cur.execute("select round(2.5), round(-2.5), 2.5::int, 1.5::number(10,0)").fetchone() == (3, -3, 3, 2)  # half away from zero


def test_string_types_are_varchar_with_a_16mb_default(server_cur):
    server_cur.execute("create table s (a varchar, b varchar(5), c string, d text, e binary, f boolean)")
    d = describe(server_cur, "s")
    assert d["A"] == d["C"] == d["D"] == "VARCHAR(16777216)"      # STRING/TEXT 는 VARCHAR 별칭, 기본 길이 16MB
    assert d["B"] == "VARCHAR(5)" and d["E"] == "BINARY(8388608)" and d["F"] == "BOOLEAN"
    i = info_schema(server_cur, "S")
    assert i["A"] == ("TEXT", None, None, 16777216) and i["B"][3] == 5   # information_schema 는 TEXT 라고 부른다


def test_binary_and_boolean_round_trip(server_cur):
    server_cur.execute("insert into s (e, f) values (to_binary('6869', 'hex'), true)")
    e, f, hexed, decoded = server_cur.execute("select e, f, hex_encode(e), to_varchar(e, 'utf-8') from s where e is not null").fetchone()
    assert e == bytearray(b"hi") and isinstance(e, bytearray) and f is True
    assert (hexed, decoded) == ("6869", "hi")
    assert server_cur.execute("select 'true'::boolean, 'yes'::boolean, 1::boolean, 0::boolean").fetchone() == (True, True, True, False)


def test_timestamp_flavors(server_cur):
    server_cur.execute("create table t (a timestamp, b timestamp_ntz, c timestamp_tz, d datetime, e date, f time)")
    d = describe(server_cur, "t")
    assert d["A"] == d["B"] == d["D"] == "TIMESTAMP_NTZ(9)"       # TIMESTAMP/DATETIME 은 기본 매핑이 NTZ, 정밀도 9(ns)
    assert d["C"] == "TIMESTAMP_TZ(9)" and d["E"] == "DATE" and d["F"] == "TIME(9)"
    server_cur.execute("insert into t values ('2024-01-01 10:00:00', '2024-01-01 10:00:00', "
                       "to_timestamp_tz('2024-01-01 10:00:00 +09:00'), '2024-01-01 10:00:00', '2024-01-01', '10:00:00')")
    a, b, c, d_, e, f = server_cur.execute("select * from t").fetchone()
    assert a == b == d_ == dt.datetime(2024, 1, 1, 10, 0) and a.tzinfo is None          # NTZ → naive datetime
    assert c.tzinfo is not None and c.astimezone(dt.timezone.utc) == dt.datetime(2024, 1, 1, 1, 0, tzinfo=dt.timezone.utc)  # TZ → aware
    assert (e, f) == (dt.date(2024, 1, 1), dt.time(10, 0))
    assert [FIELD_ID_TO_NAME[x.type_code] for x in server_cur.description] == \
        ["TIMESTAMP_NTZ", "TIMESTAMP_NTZ", "TIMESTAMP_TZ", "TIMESTAMP_NTZ", "DATE", "TIME"]
    assert server_cur.execute("select to_timestamp_tz('2024-01-01 10:00:00 +09:00')::timestamp_ntz").fetchone() == (dt.datetime(2024, 1, 1, 1, 0),)  # TZ→NTZ 는 UTC 벽시계


def test_cast_fails_loudly_but_try_cast_returns_null(server_cur):
    with pytest.raises(ProgrammingError):
        server_cur.execute("select 'x'::int").fetchone()
    assert server_cur.execute("select try_cast('x' as int), try_to_number('x'), try_to_date('nope'), try_cast('12' as int)").fetchone() == (None, None, None, 12)
    assert server_cur.execute("select '12'::int, '1.5'::float, '2024-01-01'::date").fetchone() == (12, 1.5, dt.date(2024, 1, 1))
    server_cur.execute("insert into n (a) values ('12')")                     # 문자열 → 숫자 암묵 변환
    with pytest.raises(ProgrammingError):
        server_cur.execute("insert into n (a) values ('x')")


def test_null_semantics(server_cur):
    assert server_cur.execute("select 1 = null, null is null, 'a' || null, concat('a', null), nvl(null, 'x'), coalesce(null, null, 'y')").fetchone() \
        == (None, True, None, None, "x", "y")
