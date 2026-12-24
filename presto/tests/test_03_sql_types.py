"""notes/03-sql-types.md 의 증거. 암묵 변환, 숫자/문자/시간/컬렉션/JSON 타입, NULL, 집계, 그리고 클라이언트가 값을 어떻게 받는지."""
import json

import pytest
import requests
from prestodb.exceptions import PrestoUserError

from conftest import HOST, PORT, run


def one(conn, exprs):
    return run(conn, f"SELECT {exprs}")[0]


def err(conn, exprs):
    with pytest.raises(PrestoUserError) as e:
        run(conn, f"SELECT {exprs}")
    return e.value


def test_no_implicit_conversion_between_varchar_and_numbers(conn):
    assert "'+' cannot be applied to varchar(1), integer" in err(conn, "'1' + 1").message
    assert "'=' cannot be applied to integer, varchar(1)" in err(conn, "1 = '1'").message
    assert "Unexpected parameters (varchar(1), integer) for function concat" in err(conn, "'a' || 1").message
    assert one(conn, "'a' || CAST(1 AS varchar), CAST('1' AS integer) + 1, CAST(' 1' AS integer)") == ["a1", 2, 1]
    assert one(conn, "1 = 1.0, 1 < 2.5, '10' < '9'") == [True, True, True]          # 숫자끼리는 넓은 쪽으로, 문자열은 사전순


def test_literal_types_and_division(conn):
    assert one(conn, "typeof(1), typeof(10000000000), typeof(1.5), typeof(1e0), typeof('a'), typeof(NULL)") == \
        ["integer", "bigint", "decimal(2,1)", "double", "varchar(1)", "unknown"]
    assert one(conn, "1 / 2, typeof(1 / 2)") == [0, "integer"]                        # 정수 나눗셈은 버림
    assert one(conn, "1 / 2.0, typeof(1 / 2.0)") == ["0.5", "decimal(12,1)"]        # decimal 은 문자열로 온다
    assert one(conn, "1.0 / 3, typeof(1.0 / 3)") == ["0.3", "decimal(2,1)"]          # 자릿수는 피연산자가 정한다
    assert one(conn, "CAST(1 AS double) / 3") == [pytest.approx(1 / 3)]
    assert one(conn, "0.1 + 0.2 = 0.3, 0.1e0 + 0.2e0 = 0.3e0") == [True, False]
    assert one(conn, "typeof(DECIMAL '1.0' + DECIMAL '0.01')") == ["decimal(4,2)"]


def test_integer_overflow_and_cast_rounding(conn):
    e = err(conn, "2147483647 + 1")
    assert e.error_name == "NUMERIC_VALUE_OUT_OF_RANGE" and "integer addition overflow" in e.message
    assert one(conn, "CAST(2147483647 AS bigint) + 1") == [2147483648]
    assert err(conn, "CAST('1.5' AS integer)").error_name == "INVALID_CAST_ARGUMENT"
    assert one(conn, "CAST(1.5 AS integer), CAST(2.5 AS integer), CAST(2.5e0 AS integer), round(2.5), typeof(round(2.5))") == \
        [2, 3, 3, "3", "decimal(2,0)"]                                                # 반올림은 half-up (banker's 아님)
    assert one(conn, "-5 % 3, mod(-5, 3)") == [-2, -2]                                 # 부호는 피제수를 따른다


def test_try_and_errors(conn):
    assert one(conn, "TRY(CAST('x' AS integer)), TRY(1 / 0)") == [None, None]
    assert err(conn, "1 / 0").error_name == "DIVISION_BY_ZERO"
    assert one(conn, "1 = NULL, NULL IS DISTINCT FROM NULL, 1 IS DISTINCT FROM NULL, NULLIF(1, 1), COALESCE(NULL, 2)") == \
        [None, False, True, None, 2]


def test_varchar_truncates_silently_and_char_pads(conn):
    assert one(conn, "CAST('abcdef' AS varchar(3)), CAST('abc' AS char(5)), length(CAST('abc' AS char(5)))") == ["abc", "abc  ", 5]
    assert one(conn, "length('日本語'), substr('日本語', 2, 1)") == [3, "本"]            # 코드 포인트 단위
    assert one(conn, "regexp_extract('a1b22', '\\d+'), split_part('a,b,c', ',', 2)") == ["1", "b"]


def test_timestamp_has_millisecond_precision_and_no_parameter(conn):
    assert one(conn, "typeof(TIMESTAMP '2024-01-01 00:00:00'), TIMESTAMP '2024-01-01 00:00:00.123456'") == \
        ["timestamp", "2024-01-01 00:00:00.123"]                                       # timestamp(6) 같은 건 없다
    assert one(conn, "typeof(TIME '12:00:00'), typeof(TIME '12:00:00 +09:00'), typeof(current_timestamp)") == \
        ["time", "time with time zone", "timestamp with time zone"]
    assert one(conn, "current_timezone()") == ["UTC"]                                  # 클라이언트가 X-Presto-Time-Zone 을 안 보낸다


def test_legacy_timestamp_with_timezone_keeps_embedded_zone(conn):
    assert run(conn, "SHOW SESSION LIKE 'legacy_timestamp_with_timezone'")[0][1] == "true"
    tz = "TIMESTAMP '2024-01-01 00:00:00 Asia/Seoul'"
    assert one(conn, f"CAST({tz} AS varchar), to_unixtime({tz})") == ["2024-01-01 00:00:00.000 Asia/Seoul", 1704034800.0]
    assert one(conn, f"CAST({tz} AS timestamp)") == ["2024-01-01 00:00:00.000"]       # 세션(UTC)이 아니라 박힌 시간대의 벽시계
    assert one(conn, "TIMESTAMP '2024-01-01 10:00:00' AT TIME ZONE 'Asia/Seoul'") == ["2024-01-01 19:00:00.000 Asia/Seoul"]
    assert one(conn, "parse_datetime('2024-01-01 13:05', 'yyyy-MM-dd HH:mm')") == ["2024-01-01 13:05:00.000 UTC"]


def test_date_arithmetic(conn):
    assert one(conn, "date_add('day', 1, DATE '2024-01-31'), date_diff('day', DATE '2024-01-01', DATE '2024-03-01'), date_trunc('month', DATE '2024-02-15')") == \
        ["2024-02-01", 60, "2024-02-01"]
    assert one(conn, "DATE '2024-03-01' - DATE '2024-01-01', typeof(DATE '2024-03-01' - DATE '2024-01-01')") == \
        ["60 00:00:00.000", "interval day to second"]                                  # 날짜 뺄셈은 정수가 아니라 interval
    assert one(conn, "format_datetime(TIMESTAMP '2024-01-01 13:05:00', 'yyyy/MM/dd HH:mm'), date_format(TIMESTAMP '2024-01-01 13:05:00', '%Y/%m/%d %H:%i')") == \
        ["2024/01/01 13:05", "2024/01/01 13:05"]                                       # Joda 패턴 / MySQL 패턴


def test_nested_values_arrive_as_json_strings_in_this_client(conn):
    row = one(conn, "ARRAY[1, 2], MAP(ARRAY['a'], ARRAY[1]), CAST(ROW(1, 'x') AS ROW(a int, b varchar)), DECIMAL '1.50', 1e0, X'0102', DATE '2024-01-01'")
    assert row[:3] == ["[ 1, 2 ]", '{\n  "a" : 1\n}', '[ 1, "x" ]']                 # 서버가 nested-data-serialization-enabled 로 미리 문자열화
    assert [json.loads(v) for v in row[:3]] == [[1, 2], {"a": 1}, [1, "x"]]
    assert row[3:] == ["1.50", 1.0, "AQI=", "2024-01-01"]                              # decimal/date 는 문자열, varbinary 는 base64
    # raw 프로토콜에서도 이미 문자열이다 (클라이언트 탓이 아니다)
    r = requests.post(f"http://{HOST}:{PORT}/v1/statement", data="SELECT ARRAY[1, 2]", headers={"X-Presto-User": "learn"}, timeout=10).json()
    while "nextUri" in r and "data" not in r:
        r = requests.get(r["nextUri"], timeout=10).json()
    assert r["data"] == [["[ 1, 2 ]"]] and r["columns"][0]["type"] == "array(integer)"


def test_array_map_row_access(conn):
    assert one(conn, "ARRAY[1, 2, 3][1], element_at(ARRAY[1, 2, 3], 4), element_at(ARRAY[1, 2, 3], -1)") == [1, None, 3]
    assert err(conn, "ARRAY[1, 2, 3][4]").message == "Array subscript out of bounds"
    assert err(conn, "MAP(ARRAY['a'], ARRAY[1])['zz']").message == "Key not present in map: zz"
    assert one(conn, "element_at(MAP(ARRAY['a'], ARRAY[1]), 'zz')") == [None]
    assert json.loads(one(conn, "transform(ARRAY[1, 2, 3], x -> x * 2)")[0]) == [2, 4, 6]
    assert one(conn, "reduce(ARRAY[1, 2, 3], 0, (s, x) -> s + x, s -> s), cardinality(filter(ARRAY[1, 2, 3], x -> x > 1))") == [6, 2]
    assert one(conn, "CAST(ROW(1, 'a') AS ROW(id int, name varchar)).name") == ["a"]
    assert "cannot be resolved" in err(conn, "ROW(1, 'a').field0").message               # legacy_row_field_ordinal_access=false


def test_unnest_forms(conn):
    assert run(conn, "SELECT k, v, n FROM UNNEST(MAP(ARRAY['a', 'b'], ARRAY[1, 2])) WITH ORDINALITY AS t(k, v, n)") == [["a", 1, 1], ["b", 2, 2]]
    assert run(conn, "SELECT id, x FROM (VALUES (1, ARRAY[10, 20]), (2, ARRAY[30])) AS t(id, arr) CROSS JOIN UNNEST(arr) AS u(x)") == \
        [[1, 10], [1, 20], [2, 30]]
    assert run(conn, "SELECT a, b FROM UNNEST(ARRAY[1, 2], ARRAY['x']) AS t(a, b)") == [[1, "x"], [2, None]]   # 길이가 다르면 NULL 로 채운다
    assert run(conn, "SELECT * FROM UNNEST(ARRAY[ROW(1, 'a'), ROW(2, 'b')]) AS t(id, name)") == [[1, "a"], [2, "b"]]


def test_json_functions(conn):
    assert one(conn, """json_extract_scalar('{"a": {"b": 1}}', '$.a.b'), json_extract('{"a": [1,2]}', '$.a'), typeof(json_parse('1'))""") == \
        ["1", "[1,2]", "json"]
    assert json.loads(one(conn, "CAST(json_parse('[1,2]') AS ARRAY<bigint>)")[0]) == [1, 2]
    assert json.loads(one(conn, """CAST(JSON '{"a":1}' AS MAP<varchar, integer>)""")[0]) == {"a": 1}


def test_grouping_sets_need_column_references(conn):
    e = err(conn, "regionkey, count(*) FROM tpch.tiny.nation GROUP BY GROUPING SETS ((regionkey), (nationkey % 2))")
    assert "GROUP BY expression must be a column reference" in e.message
    rows = run(conn, "SELECT regionkey, odd, count(*), grouping(regionkey, odd) FROM (SELECT regionkey, nationkey % 2 AS odd FROM tpch.tiny.nation) "
                     "GROUP BY GROUPING SETS ((regionkey), (odd), ()) ORDER BY 4, 1, 2")
    assert len(rows) == 5 + 2 + 1 and rows[-1] == [None, None, 25, 3]                  # grouping() 비트: regionkey=2, odd=1
    assert run(conn, "SELECT count(*) FROM (SELECT regionkey, odd, count(*) FROM (SELECT regionkey, nationkey % 2 AS odd FROM tpch.tiny.nation) "
                     "GROUP BY CUBE (regionkey, odd))") == [[5 * 2 + 5 + 2 + 1]]


def test_approximate_and_other_aggregates(conn):
    assert one(conn, "approx_distinct(nationkey), count(DISTINCT nationkey), approx_percentile(nationkey, 0.5) FROM tpch.tiny.nation") == [25, 25, 12]
    row = run(conn, "SELECT array_agg(x ORDER BY x DESC), max_by(x, -x), count_if(x > 1), histogram(x % 2) FROM (VALUES 1, 2, 3) AS t(x)")[0]
    assert json.loads(row[0]) == [3, 2, 1] and row[1:3] == [1, 2] and json.loads(row[3]) == {"0": 1, "1": 2}


def test_nan_equals_nan(conn):
    assert one(conn, "DOUBLE 'NaN' = DOUBLE 'NaN', nan() = nan(), is_nan(nan()), DOUBLE 'Infinity' > 1e308") == [True, True, True, True]
