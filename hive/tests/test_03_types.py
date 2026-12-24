"""notes/03-types.md 의 증거. 원시 타입의 변환/절단, 복합 타입이 Python 에 어떻게 오는지, impyla 와 PyHive 의 차이."""
import datetime as dt
import json
from decimal import Decimal

import pytest
from impala import dbapi
from pyhive import hive

from conftest import HOST, PORT, run


def types_of(cur):
    return [d[1] for d in cur.description]


def test_char_pads_and_varchar_truncates_silently(conn, cur):
    run(conn, "CREATE TABLE t_str (c CHAR(5), v VARCHAR(3), s STRING)")
    run(conn, "INSERT INTO t_str VALUES ('ab', 'abcdef', 'abcdef')")
    cur.execute("SELECT c, length(c), v, length(v), s FROM t_str")
    assert cur.fetchall() == [("ab   ", 2, "abc", 3, "abcdef")]        # CHAR 는 패딩된 채 오지만 length 는 2
    assert types_of(cur) == ["CHAR", "INT", "VARCHAR", "INT", "STRING"]
    assert run(conn, "SELECT c = 'ab', c = 'ab   ' FROM t_str") == [(True, True)]   # CHAR 비교는 뒤 공백 무시


def test_decimal_rounds_on_insert_and_arrives_as_decimal(conn, cur):
    run(conn, "CREATE TABLE t_num (d DECIMAL(10,2), i INT, b BIGINT, f FLOAT, dbl DOUBLE)")
    run(conn, "INSERT INTO t_num VALUES (1.005, 2147483647, 9223372036854775807, 0.1, 0.1)")
    cur.execute("SELECT d, i, b, f, dbl FROM t_num")
    (d, i, b, f, dbl) = cur.fetchone()
    assert d == Decimal("1.01") and isinstance(d, Decimal)             # HALF_UP
    assert i == 2147483647 and b == 9223372036854775807
    assert f == 0.1 and dbl == 0.1                                        # FLOAT 도 0.1 로 온다 (서버가 float 의 십진 표기를 double 로 보낸다)
    assert types_of(cur) == ["DECIMAL", "INT", "BIGINT", "FLOAT", "DOUBLE"]
    assert run(conn, "SELECT CAST(f AS DOUBLE), f = CAST(0.1 AS DOUBLE), f = CAST(0.1 AS FLOAT) FROM t_num") == [(0.10000000149011612, False, True)]   # 저장은 32비트


def test_int_overflow_wraps_without_error(conn):
    assert run(conn, "SELECT i + 1 FROM t_num") == [(-2147483648,)]   # INT + INT 는 INT, 오버플로는 조용히 감긴다
    assert run(conn, "SELECT CAST(i AS BIGINT) + 1 FROM t_num") == [(2147483648,)]
    assert run(conn, "SELECT b + 1 FROM t_num") == [(-9223372036854775808,)]


def test_implicit_conversions_and_cast_failures_give_null(conn, cur):
    cur.execute("SELECT '1' + 1, CAST('abc' AS INT), CAST('12' AS INT), CAST(3.99 AS INT), 7 / 2, 7 DIV 2, 7 % 2")
    assert cur.fetchall() == [(2.0, None, 12, 3, 3.5, 3, 1)]
    assert types_of(cur) == ["DOUBLE", "INT", "INT", "INT", "DOUBLE", "BIGINT", "INT"]   # '1'+1 은 double, / 는 항상 double, DIV 는 bigint


def test_timestamp_and_date_arrive_as_python_objects(conn, cur):
    run(conn, "CREATE TABLE t_time (ts TIMESTAMP, d DATE)")
    run(conn, "INSERT INTO t_time VALUES ('2024-03-01 12:34:56.789', '2024-03-01')")
    cur.execute("SELECT ts, d, year(ts), date_add(d, 1), datediff('2024-03-10', d), unix_timestamp(ts) FROM t_time")
    row = cur.fetchone()
    assert row[0] == dt.datetime(2024, 3, 1, 12, 34, 56, 789000) and row[0].tzinfo is None   # TIMESTAMP 는 타임존 없음
    assert row[1] == dt.date(2024, 3, 1)
    assert row[2:5] == (2024, dt.date(2024, 3, 2), 9)
    assert row[5] == 1709296496                                          # 서버 세션 타임존 기준 (여기선 UTC)
    assert types_of(cur)[:2] == ["TIMESTAMP", "DATE"]


def test_boolean_and_binary(conn, cur):
    cur.execute("SELECT true AND NULL, true OR NULL, encode('hi', 'UTF-8'), decode(encode('hi', 'UTF-8'), 'UTF-8'), length(encode('hi', 'UTF-8'))")
    assert cur.fetchall() == [(None, True, b"hi", "hi", 2)]
    assert types_of(cur)[2] == "BINARY"


def test_complex_types_arrive_as_json_strings(conn, cur):
    run(conn, "CREATE TABLE t_complex (a ARRAY<INT>, m MAP<STRING, INT>, s STRUCT<x: INT, y: STRING>) STORED AS ORC")
    run(conn, "INSERT INTO t_complex SELECT array(1, 2), map('k', 1), named_struct('x', 1, 'y', 'v')")
    cur.execute("SELECT a, m, s FROM t_complex")
    a, m, s = cur.fetchone()
    assert (a, m, s) == (b"[1,2]", '{"k":1}', '{"x":1,"y":"v"}')         # Thrift 로는 JSON 문자열. impyla 는 ARRAY 만 bytes 로 준다 (MAP/STRUCT 는 str)
    assert json.loads(a) == [1, 2] and json.loads(s) == {"x": 1, "y": "v"}
    assert types_of(cur) == ["ARRAY", "MAP", "STRUCT"]


def test_complex_type_element_access_returns_scalars(conn, cur):
    cur.execute("SELECT a[0], a[5], m['k'], m['missing'], s.x, s.y, size(a), array_contains(a, 2), map_keys(m) FROM t_complex")
    assert cur.fetchall() == [(1, None, 1, None, 1, "v", 2, True, b'["k"]')]   # 범위 밖/없는 키는 NULL
    assert types_of(cur)[:3] == ["INT", "INT", "INT"]


def test_lateral_view_explode(conn):
    run(conn, "INSERT INTO t_complex SELECT array(10), map('a', 1, 'b', 2), named_struct('x', 2, 'y', 'w')")
    assert run(conn, "SELECT s.x, e FROM t_complex LATERAL VIEW explode(a) t AS e ORDER BY s.x, e") == [(1, 1), (1, 2), (2, 10)]
    assert run(conn, "SELECT s.x, p, e FROM t_complex LATERAL VIEW posexplode(a) t AS p, e ORDER BY s.x, p") == [(1, 0, 1), (1, 1, 2), (2, 0, 10)]
    assert run(conn, "SELECT k, v FROM t_complex LATERAL VIEW explode(m) t AS k, v ORDER BY k") == [("a", 1), ("b", 2), ("k", 1)]
    assert run(conn, "SELECT count(*) FROM t_complex LATERAL VIEW explode(array()) t AS e") == [(0,)]        # 빈 배열이면 행이 사라진다
    assert run(conn, "SELECT count(*) FROM t_complex LATERAL VIEW OUTER explode(array()) t AS e") == [(2,)]  # OUTER 면 NULL 로 남는다


def test_collect_list_and_set_build_complex_values(conn):
    run(conn, "CREATE TABLE t_kv (k STRING, v INT)")
    run(conn, "INSERT INTO t_kv VALUES ('a', 1), ('a', 1), ('a', 2), ('b', 3)")
    assert run(conn, "SELECT k, sort_array(collect_list(v)), sort_array(collect_set(v)) FROM t_kv GROUP BY k ORDER BY k") == \
        [("a", b"[1,1,2]", b"[1,2]"), ("b", b"[3]", b"[3]")]
    assert run(conn, "SELECT str_to_map('a=1,b=2', ',', '=')['b']") == [("2",)]       # 값은 string


def test_impyla_opens_a_session_per_cursor_pyhive_per_connection(db):
    """impyla: cursor() = 새 HS2 세션 → SET/USE 가 cursor 사이에 안 보인다. PyHive: connection = 세션."""
    c = dbapi.connect(host=HOST, port=PORT, auth_mechanism="PLAIN", user="learn", password="any")
    c1, c2 = c.cursor(), c.cursor()
    c1.execute("SET hive.exec.reducers.max=7")
    c1.execute("SET hive.exec.reducers.max")
    c2.execute("SET hive.exec.reducers.max")
    assert c1.fetchall() == [("hive.exec.reducers.max=7",)] and c2.fetchall() == [("hive.exec.reducers.max=1009",)]
    c.close()
    h = hive.connect(host=HOST, port=PORT, username="learn", auth="NONE")   # auth=NONE 이면 비밀번호 'x' 를 보낸다 (00장의 빈 비밀번호 거부를 피한다)
    h1, h2 = h.cursor(), h.cursor()
    h1.execute("SET hive.exec.reducers.max=7")
    h2.execute("SET hive.exec.reducers.max")
    assert h2.fetchall() == [("hive.exec.reducers.max=7",)]
    h1.execute("SELECT logged_in_user()")
    assert h1.fetchall() == [("learn",)]
    h.close()


def test_both_clients_return_the_same_python_types(db):
    """같은 Thrift 프로토콜이라 값은 같다. ARRAY 만 impyla 는 bytes, PyHive 는 str. 메타데이터 표기도 다르다 ('INT' vs 'INT_TYPE')."""
    sql = f"SELECT d, i, named_struct('x', 1), array(1, 2), map('k', 1) FROM {db}.t_num"
    i = dbapi.connect(host=HOST, port=PORT, auth_mechanism="PLAIN", user="learn", password="any").cursor()
    h = hive.connect(host=HOST, port=PORT, username="learn", auth="NONE").cursor()
    i.execute(sql)
    h.execute(sql)
    assert i.fetchone() == (Decimal("1.01"), 2147483647, '{"x":1}', b"[1,2]", '{"k":1}')
    assert h.fetchone() == (Decimal("1.01"), 2147483647, '{"x":1}', "[1,2]", '{"k":1}')
    assert [d[1] for d in i.description] == ["DECIMAL", "INT", "STRUCT", "ARRAY", "MAP"]
    assert [d[1] for d in h.description] == ["DECIMAL_TYPE", "INT_TYPE", "STRUCT_TYPE", "ARRAY_TYPE", "MAP_TYPE"]


def test_parameter_binding_is_client_side_interpolation(conn, cur):
    cur.execute("SELECT k, v FROM t_kv WHERE k = %s AND v > %s ORDER BY v", ("a", 1))
    assert cur.fetchall() == [("a", 2)]
    cur.execute("SELECT count(*) FROM t_kv WHERE k = %(k)s", {"k": "b"})
    assert cur.fetchall() == [(1,)]
    cur.execute("SELECT count(*) FROM t_kv WHERE k = %s", ("a' OR '1'='1",))    # 따옴표는 이스케이프되어 문자열로 들어간다
    assert cur.fetchall() == [(0,)]
