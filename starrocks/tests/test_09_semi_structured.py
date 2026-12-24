"""notes/09-semi-structured.md 의 증거. JSON / ARRAY / MAP / STRUCT 열의 저장·조회·전개와, 생성 열(generated column) 로 JSON 추출을 미리 계산하기."""
import re

import pymysql
import pytest

from conftest import rows, scalar, sql


@pytest.fixture(scope="module", autouse=True)
def table(conn, db):
    sql(conn, """CREATE TABLE ev (id INT, j JSON, tags ARRAY<VARCHAR(10)>, m MAP<VARCHAR(10), INT>, s STRUCT<city VARCHAR(10), zip INT>)
                 DUPLICATE KEY(id) DISTRIBUTED BY HASH(id)""")
    sql(conn, """INSERT INTO ev VALUES
        (1, parse_json('{"a": 1, "b": true, "s": "x", "arr": [1,2,3], "nested": {"k": "v"}}'), ['x','y'], map{'p': 1, 'q': 2}, row('seoul', 100)),
        (2, parse_json('{"a": "2", "b": false}'), [], map{}, named_struct('city', 'busan', 'zip', 200)),
        (3, NULL, NULL, NULL, NULL)""")


def test_json_arrow_returns_json_and_cast_makes_it_typed(conn, db):
    assert rows(conn, "SELECT id, j->'a' AS a FROM ev ORDER BY id") == [{"id": 1, "a": "1"}, {"id": 2, "a": '"2"'}, {"id": 3, "a": None}]   # -> 의 결과는 JSON (문자열이면 따옴표째)
    assert scalar(conn, "SELECT cast(j AS VARCHAR) FROM ev WHERE id = 2") == '{"a": "2", "b": false}'
    assert rows(conn, "SELECT id, cast(j->'a' AS INT) AS a, get_json_int(j, '$.a') AS g FROM ev ORDER BY id") == [
        {"id": 1, "a": 1, "g": 1}, {"id": 2, "a": 2, "g": 2}, {"id": 3, "a": None, "g": None}]     # 문자열 "2" 도 INT 로 캐스트된다
    assert sql(conn, "SELECT id FROM ev WHERE j->'a' = 1") == [(1,)]                                 # JSON 끼리 비교: 숫자 1 ≠ 문자열 "2"
    assert sql(conn, "SELECT id FROM ev WHERE cast(j->'a' AS INT) = 2") == [(2,)]
    assert rows(conn, "SELECT j->'nested.k' AS nk, j->'$.arr[1]' AS a1, json_query(j, '$.arr') AS arr, json_exists(j, '$.b') AS hb FROM ev WHERE id = 1") == [
        {"nk": '"v"', "a1": "2", "arr": "[1, 2, 3]", "hb": 1}]                                       # 경로: 점 표기, $ 와 [i]
    assert scalar(conn, "SELECT get_json_string(j, '$.s') FROM ev WHERE id = 2") is None              # 없는 키는 NULL
    assert rows(conn, "SELECT cast(j->'arr' AS ARRAY<INT>) AS arr FROM ev WHERE id = 1") == [{"arr": "[1,2,3]"}]   # JSON 배열 → 타입 있는 ARRAY


def test_json_each_expands_an_object(conn, db):
    got = rows(conn, "SELECT je.`key` AS k, je.`value` AS v FROM ev, json_each(j) AS je WHERE id = 1 ORDER BY k")   # key/value 는 예약어라 백틱
    assert [g["k"] for g in got] == ["a", "arr", "b", "nested", "s"]
    assert dict((g["k"], g["v"]) for g in got)["nested"] == '{"k": "v"}'


def test_array_unnest_and_functions(conn, db):
    assert rows(conn, "SELECT id, t FROM ev, unnest(tags) AS u(t) ORDER BY id, t") == [{"id": 1, "t": "x"}, {"id": 1, "t": "y"}]   # 빈 배열/NULL 행은 사라진다
    assert rows(conn, "SELECT id, t FROM ev LEFT JOIN unnest(tags) AS u(t) ON TRUE ORDER BY id, t") == [
        {"id": 1, "t": "x"}, {"id": 1, "t": "y"}, {"id": 2, "t": None}, {"id": 3, "t": None}]       # 남기려면 LEFT JOIN ... ON TRUE
    assert rows(conn, "SELECT id, array_length(tags) AS n, array_contains(tags, 'x') AS hx, tags[1] AS first, array_join(tags, '-') AS j FROM ev ORDER BY id") == [
        {"id": 1, "n": 2, "hx": 1, "first": "x", "j": "x-y"}, {"id": 2, "n": 0, "hx": 0, "first": None, "j": ""}, {"id": 3, "n": None, "hx": None, "first": None, "j": None}]   # 인덱스는 1부터
    assert scalar(conn, "SELECT array_sum(cast(j->'arr' AS ARRAY<INT>)) FROM ev WHERE id = 1") == 6


def test_map_and_struct_access(conn, db):
    assert rows(conn, "SELECT id, m['p'] AS p, map_keys(m) AS ks, map_size(m) AS n, s.city AS city, s.zip AS zip FROM ev ORDER BY id") == [
        {"id": 1, "p": 1, "ks": '["p","q"]', "n": 2, "city": "seoul", "zip": 100},
        {"id": 2, "p": None, "ks": "[]", "n": 0, "city": "busan", "zip": 200},
        {"id": 3, "p": None, "ks": None, "n": None, "city": None, "zip": None}]
    assert rows(conn, "SELECT k, v FROM ev, unnest(map_keys(m), map_values(m)) AS u(k, v) WHERE id = 1 ORDER BY k") == [{"k": "p", "v": 1}, {"k": "q", "v": 2}]   # 배열 여러 개를 나란히 전개


def test_generated_column_precomputes_and_rewrites(conn, db):
    sql(conn, "CREATE TABLE g (id INT, j JSON, a INT AS cast(j->'a' AS INT)) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id)")
    sql(conn, """INSERT INTO g (id, j) VALUES (1, parse_json('{"a": 5}')), (2, parse_json('{"a": 7}'))""")
    assert rows(conn, "SELECT * FROM g ORDER BY id") == [{"id": 1, "j": '{"a": 5}', "a": 5}, {"id": 2, "j": '{"a": 7}', "a": 7}]   # 적재 때 계산돼 저장
    with pytest.raises(pymysql.err.OperationalError) as e:
        sql(conn, "INSERT INTO g VALUES (3, parse_json('{}'), 9)")                           # 생성 열에는 값을 넣을 수 없다 (열 수 불일치, errno 5604)
    assert e.value.args[0] == 5604
    assert "`a` int(11) NULL AS CAST((`j`->'a') AS INT)" in sql(conn, "SHOW CREATE TABLE g")[0][1]
    plan = "\n".join(r[0] for r in sql(conn, "EXPLAIN VERBOSE SELECT id FROM g WHERE cast(j->'a' AS INT) = 7"))
    assert "Predicates: [3: a, INT, true] = 7" in plan                                       # 같은 식을 쓴 쿼리는 생성 열 a 를 읽도록 재작성된다
    assert "j->" not in plan
    assert sql(conn, "SELECT id FROM g WHERE cast(j->'a' AS INT) = 7") == [(2,)]
