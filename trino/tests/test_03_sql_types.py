"""notes/03-sql-types.md 의 증거. Trino SQL 은 ANSI 에 가깝고 타입에 엄격하다: 암묵적 변환이 거의 없고 오버플로/0 나누기는 오류다."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest
import trino.exceptions

from conftest import run


def scalar(conn, expr):
    return run(conn, f"SELECT {expr}")[0][0]


def typeof(conn, expr):
    return run(conn, f"SELECT typeof({expr})")[0][0]


def fails_with(conn, sql, name):
    with pytest.raises(trino.exceptions.TrinoUserError) as e:
        run(conn, sql)
    assert e.value.error_name == name, e.value.message
    return e.value.message


def test_no_implicit_conversion_between_text_and_numbers(conn):
    assert "Cannot apply operator: varchar(1) + integer" in fails_with(conn, "SELECT '1' + 1", "TYPE_MISMATCH")
    fails_with(conn, "SELECT 1 WHERE 'a' = 1", "TYPE_MISMATCH")
    assert scalar(conn, "CAST('1' AS integer) + 1") == 2
    assert scalar(conn, "TRY_CAST('x' AS integer)") is None                 # 실패하면 NULL
    fails_with(conn, "SELECT CAST('x' AS integer)", "INVALID_CAST_ARGUMENT")
    assert scalar(conn, "1 = 1.0") is True                                    # 숫자끼리는 넓은 쪽으로 승격된다
    assert typeof(conn, "1") == "integer" and typeof(conn, "1.0") == "decimal(2,1)" and typeof(conn, "1e0") == "double"
    assert typeof(conn, "'abc'") == "varchar(3)" and typeof(conn, "9223372036854775807") == "bigint"


def test_integer_arithmetic_is_strict(conn):
    assert scalar(conn, "7 / 2") == 3 and typeof(conn, "7 / 2") == "integer"  # 정수 나눗셈
    assert scalar(conn, "7 % 2") == 1 and scalar(conn, "-7 % 2") == -1         # 부호는 피제수를 따른다
    fails_with(conn, "SELECT 2147483647 + 1", "NUMERIC_VALUE_OUT_OF_RANGE")   # 오버플로는 래핑이 아니라 오류
    assert scalar(conn, "CAST(2147483647 AS bigint) + 1") == 2147483648
    fails_with(conn, "SELECT 1 / 0", "DIVISION_BY_ZERO")
    assert scalar(conn, "try(1 / 0)") is None                                  # try() 로 오류를 NULL 로
    assert scalar(conn, "1e0 / 0") == float("inf")                             # double 은 IEEE 라 inf
    assert scalar(conn, "CAST(1.5 AS integer)") == 2 and scalar(conn, "CAST(2.5 AS integer)") == 3   # 반올림(half up), 버림이 아니다
    assert scalar(conn, "CAST(-1.5 AS integer)") == -2


def test_decimal_is_exact_and_double_is_not(conn):
    assert scalar(conn, "0.1 + 0.2") == Decimal("0.3") and typeof(conn, "0.1 + 0.2") == "decimal(2,1)"
    assert scalar(conn, "0.1e0 + 0.2e0") == 0.30000000000000004
    # 나눗셈 결과의 scale 은 피연산자 scale 이 아니라 더 넓게 잡힌다 (max(6, s1 + p2 + 1)): 7/2.0 → decimal(17,6)
    assert typeof(conn, "7 / 2.0") == "decimal(17,6)" and scalar(conn, "7 / 2.0") == Decimal("3.500000")
    assert scalar(conn, "1.0 / 3") == Decimal("0.333333333333") and typeof(conn, "1.0 / 3") == "decimal(13,12)"
    assert typeof(conn, "CAST(1 AS decimal(10,4)) / 3") == "decimal(21,15)"
    assert typeof(conn, "DECIMAL '123.45'") == "decimal(5,2)"
    assert scalar(conn, "nan() = nan()") is False and scalar(conn, "nan() > infinity()") is False   # 비교 연산은 IEEE 대로
    assert run(conn, "SELECT x FROM (VALUES nan(), 1e0, infinity()) t(x) ORDER BY x")[-1][0] != 1.0   # 정렬에서는 NaN 을 가장 큰 값으로 둔다
    assert scalar(conn, "count(DISTINCT x) FROM (VALUES nan(), nan()) t(x)") == 1                    # GROUP BY/DISTINCT 에서는 같은 값
    assert scalar(conn, "CAST('abc' AS varchar(2))") == "ab"                  # 짧은 varchar 로 CAST 는 자른다
    assert scalar(conn, "'a' = 'a '") is False and scalar(conn, "CAST('a' AS char(2)) = CAST('a ' AS char(2))") is True


def test_timestamps_have_precision_and_zone(conn):
    assert typeof(conn, "TIMESTAMP '2024-01-01 12:00:00'") == "timestamp(0)"
    assert typeof(conn, "TIMESTAMP '2024-01-01 12:00:00.123456789'") == "timestamp(9)"   # 나노초까지 리터럴로 표현
    assert scalar(conn, "TIMESTAMP '2024-01-01 12:00:00.123456789'") == datetime(2024, 1, 1, 12, 0, 0, 123457)  # 파이썬은 µs 까지: 클라이언트가 반올림
    assert typeof(conn, "current_timestamp") == "timestamp(3) with time zone"
    ts = scalar(conn, "TIMESTAMP '2024-03-10 01:30:00 America/New_York' + INTERVAL '1' HOUR")   # DST 시작일: 02:00 → 03:00
    assert (ts.hour, ts.utcoffset()) == (3, timedelta(hours=-4))
    assert scalar(conn, "CAST(TIMESTAMP '2024-01-01 09:00:00 Asia/Seoul' AS timestamp)") == datetime(2024, 1, 1, 9, 0)   # zone 을 떼면 벽시계 시각
    assert scalar(conn, "TIMESTAMP '2024-01-01 09:00:00 Asia/Seoul' AT TIME ZONE 'UTC'") == datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc)
    assert scalar(conn, "DATE '2024-01-31' + INTERVAL '1' MONTH") == date(2024, 2, 29)
    fails_with(conn, "SELECT DATE '2024-02-30'", "INVALID_LITERAL")
    assert scalar(conn, "date_diff('day', DATE '2024-01-01', DATE '2024-03-01')") == 60
    assert scalar(conn, "from_unixtime(0)") == datetime(1970, 1, 1, tzinfo=timezone.utc)   # 세션 time zone(UTC) 의 timestamp with tz


def test_nested_types_and_lambdas(conn):
    assert scalar(conn, "ARRAY[10, 20, 30][1]") == 10                          # 1-based
    fails_with(conn, "SELECT ARRAY[10, 20, 30][4]", "INVALID_FUNCTION_ARGUMENT")
    assert scalar(conn, "transform(ARRAY[1, 2, 3], x -> x * 2)") == [2, 4, 6]
    assert scalar(conn, "filter(ARRAY[1, NULL, 3], x -> x IS NOT NULL)") == [1, 3]
    assert scalar(conn, "reduce(ARRAY[1, 2, 3], 0, (s, x) -> s + x, s -> s)") == 6
    assert scalar(conn, "MAP(ARRAY['a', 'b'], ARRAY[1, 2])['b']") == 2
    assert scalar(conn, "element_at(MAP(ARRAY['a'], ARRAY[1]), 'zz')") is None  # [] 는 없는 키에 오류, element_at 은 NULL
    fails_with(conn, "SELECT MAP(ARRAY['a'], ARRAY[1])['zz']", "INVALID_FUNCTION_ARGUMENT")
    assert scalar(conn, "CAST(ROW(1, 'x') AS ROW(id integer, name varchar)).name") == "x"
    assert scalar(conn, "ROW(1, 'x')") == (1, "x")                               # 이름 없는 row 는 파이썬 tuple 로 온다
    rows = run(conn, "SELECT id, v, n FROM (VALUES (1, ARRAY['a', 'b'])) AS t(id, arr) CROSS JOIN UNNEST(arr) WITH ORDINALITY AS u(v, n)")
    assert rows == [[1, "a", 1], [1, "b", 2]]
    assert scalar(conn, "json_extract_scalar('{\"a\": {\"b\": 7}}', '$.a.b')") == "7"   # scalar 추출은 항상 varchar
    assert scalar(conn, "CAST(json_parse('[1, 2]') AS ARRAY(integer))") == [1, 2]
    assert typeof(conn, "json_parse('{}')") == "json"


def test_nulls_and_three_valued_logic(conn):
    assert scalar(conn, "NULL = NULL") is None and scalar(conn, "NULL IS DISTINCT FROM NULL") is False
    assert scalar(conn, "NULL AND false") is False and scalar(conn, "NULL OR true") is True and scalar(conn, "NULL AND true") is None
    assert scalar(conn, "coalesce(NULL, 1)") == 1 and scalar(conn, "nullif(1, 1)") is None
    assert run(conn, "SELECT x FROM (VALUES 2, NULL, 1) AS t(x) ORDER BY x") == [[1], [2], [None]]        # ASC: NULL 마지막
    assert run(conn, "SELECT x FROM (VALUES 2, NULL, 1) AS t(x) ORDER BY x DESC") == [[2], [1], [None]]   # DESC 도 NULL 마지막 (기본 NULLS LAST)
    assert run(conn, "SELECT x FROM (VALUES 2, NULL, 1) AS t(x) ORDER BY x DESC NULLS FIRST") == [[None], [2], [1]]
    assert run(conn, "SELECT count(x), count(*), sum(x), avg(x) FROM (VALUES 2, NULL, 4) AS t(x)")[0] == [2, 3, 6, 3.0]


def test_aggregations_approximate_and_grouping_sets(conn):
    exact = scalar(conn, "count(DISTINCT custkey) FROM tpch.tiny.orders")
    approx = scalar(conn, "approx_distinct(custkey) FROM tpch.tiny.orders")
    assert exact == 1000 and abs(approx - exact) / exact < 0.05                   # HyperLogLog, 기본 표준오차 2.3%
    assert abs(scalar(conn, "approx_percentile(totalprice, 0.5) FROM tpch.tiny.orders") - 144000) < 10000
    rows = run(conn, "SELECT orderstatus, orderpriority, count(*), grouping(orderstatus, orderpriority) FROM tpch.tiny.orders "
                     "GROUP BY GROUPING SETS ((orderstatus), (orderpriority), ()) ORDER BY 4, 1, 2")
    by_status = [r for r in rows if r[3] == 1]
    by_priority = [r for r in rows if r[3] == 2]
    total = [r for r in rows if r[3] == 3]
    assert len(by_status) == 3 and len(by_priority) == 5 and len(total) == 1 and total[0][2] == 15000
    assert sum(r[2] for r in by_status) == 15000 == sum(r[2] for r in by_priority)
    assert run(conn, "SELECT typeof(array_agg(x)) FROM (VALUES 1) t(x)")[0][0] == "array(integer)"
    assert scalar(conn, "map_agg(k, v) FROM (VALUES ('a', 1), ('b', 2)) t(k, v)") == {"a": 1, "b": 2}
