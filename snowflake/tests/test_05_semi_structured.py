"""notes/05-semi-structured.md 의 증거. (fakesnow 서버 + 진짜 커넥터)"""
import json
from decimal import Decimal

import pytest
from snowflake.connector.constants import FIELD_ID_TO_NAME

DOC = {"name": "a", "n": 1, "f": 1.5, "b": True, "nul": None, "arr": [1, "x", {"k": "v"}], "obj": {"x": {"y": "deep"}}}


@pytest.fixture(scope="module", autouse=True)
def table(server_cur):
    server_cur.execute("create table j (id int, v variant)")
    server_cur.execute("insert into j select 1, parse_json(%s)", (json.dumps(DOC),))
    server_cur.execute("insert into j select 2, parse_json('[1, 2, 3]')")
    server_cur.execute("insert into j select 3, parse_json('\"just a string\"')")
    server_cur.execute("insert into j select 4, parse_json('42')")


def one(cur, sql):
    return cur.execute(sql).fetchone()


def test_variant_holds_any_json_and_comes_back_as_text(server_cur):
    rows = server_cur.execute("select id, v from j order by id").fetchall()
    assert FIELD_ID_TO_NAME[server_cur.description[1].type_code] == "VARIANT"
    assert all(isinstance(v, str) for _, v in rows)                           # 커넥터는 VARIANT 를 JSON 문자열로 준다
    assert json.loads(rows[0][1]) == DOC and json.loads(rows[1][1]) == [1, 2, 3]
    assert rows[2][1] == '"just a string"' and rows[3][1] == "42"             # 스칼라도 VARIANT 에 들어간다
    assert one(server_cur, "select to_json(v), v::string from j where id = 2") == ("[1,2,3]", "[1,2,3]")


def test_paths_return_variant_until_cast(server_cur):
    assert one(server_cur, "select v:name, v:name::string, v['name'], v:\"name\"::string from j where id = 1") == ('"a"', "a", '"a"', "a")
    assert one(server_cur, "select v:obj.x.y::string, v:obj:x:y::string, get_path(v, 'obj.x.y')::string from j where id = 1") == ("deep", "deep", "deep")
    assert one(server_cur, "select v:arr[0]::int, v:arr[1]::string, v:arr[2].k::string, v:arr[2]::string from j where id = 1") == (1, "x", "v", '{"k":"v"}')
    assert one(server_cur, "select v:Name, v:NAME, v:missing, v:arr[9] from j where id = 1") == (None, None, None, None)   # 키는 대소문자 구분, 없으면 SQL NULL


def test_json_null_is_not_sql_null_until_cast(server_cur):
    assert one(server_cur, "select v:nul is null, is_null_value(v:nul), v:nul::string is null from j where id = 1") == (False, True, True)
    assert one(server_cur, "select v:missing is null, is_null_value(v:missing) from j where id = 1") == (True, None)
    assert one(server_cur, "select count(v:nul), count(v:missing) from j") == (1, 0)


def test_casting_paths_gives_typed_values(server_cur):
    assert one(server_cur, "select v:n::int = 1, v:n::int + 1, v:f::number(10,2), v:f::int, v:b::boolean, v:n::boolean from j where id = 1") \
        == (True, 2, Decimal("1.50"), 2, True, True)
    assert one(server_cur, "select id from j where v:name::string = 'a'") == (1,)
    assert one(server_cur, "select try_parse_json('{bad'), try_parse_json('{\"ok\": 1}'):ok::int") == (None, 1)


def test_flatten_turns_arrays_and_objects_into_rows(server_cur):
    rows = server_cur.execute("select f.index, f.key, f.path, f.value from j, lateral flatten(input => v:arr) f where id = 1 order by f.index").fetchall()
    assert rows == [(0, None, "[0]", "1"), (1, None, "[1]", '"x"'), (2, None, "[2]", '{"k":"v"}')]   # 배열: index 채워지고 key 는 NULL
    rows = server_cur.execute("select f.key, f.value from j, lateral flatten(input => v) f where id = 1 order by f.key").fetchall()
    assert [k for k, _ in rows] == ["arr", "b", "f", "n", "name", "nul", "obj"]                  # 객체: key 채워진다
    assert dict(rows)["nul"] == "null" and dict(rows)["b"] == "true"
    assert server_cur.execute("select f.value::int from j, lateral flatten(input => v) f where id = 2 order by 1").fetchall() == [(1,), (2,), (3,)]
    assert server_cur.execute("select value::int from table(flatten(input => parse_json('[10, 20]'))) order by 1").fetchall() == [(10,), (20,)]
    assert one(server_cur, "select count(*) from j, lateral flatten(input => v:arr) f") == (3,)   # arr 가 없는 행은 그냥 사라진다 (inner)


def test_constructing_and_aggregating_json(server_cur):
    assert one(server_cur, "select object_construct('a', 1, 'b', null), object_construct_keep_null('a', null), array_construct(1, 'a', null), array_construct()") \
        == ('{"a":1}', '{"a":null}', '[1,"a",null]', "[]")
    assert one(server_cur, "select to_variant(1), to_variant('s'), to_json(object_construct('a', array_construct(1, 2)))") == ("1", '"s"', '{"a":[1,2]}')
    assert one(server_cur, "select array_size(v), array_size(v:arr) from j where id = 1") == (None, 3)
    assert one(server_cur, "select array_agg(v:name::string) within group (order by id) from j where id <= 2") == ('["a",null]',)
    assert json.loads(one(server_cur, "select object_agg(id::string, v) from j where id in (2, 4)")[0]) == {"2": [1, 2, 3], "4": 42}


def test_typed_array_and_object_columns(server_cur):
    server_cur.execute("create table typed (name string, tags array, meta object)")
    server_cur.execute("insert into typed select v:name, v:arr, v:obj from j where id = 1")
    assert one(server_cur, "select name, tags[1]::string, meta:x.y::string, array_size(tags) from typed") == ('"a"', "x", "deep", 3)   # name 은 캐스트 안 해서 따옴표째 들어갔다
