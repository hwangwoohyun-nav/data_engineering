"""notes/03-cdt-list-map.md 의 증거: List/Map CDT 연산(append/insert/pop/rank/index/value 범위, 정렬 리스트, 맵 순서·반환 타입·랭킹),
쓰기 플래그(ADD_UNIQUE/NO_FAIL/CREATE_ONLY/UPDATE_ONLY/PARTIAL), ctx 중첩 경로와 _create ctx, 타입 간 정렬 순서, 중첩 깊이 64 한도(8.2)."""
import aerospike
import pytest
from aerospike import exception as ex
from aerospike_helpers import cdt_ctx
from aerospike_helpers.operations import list_operations as lop
from aerospike_helpers.operations import map_operations as mop
from aerospike_helpers.operations import operations as op

from conftest import NS


def test_list_operations_index_rank_value(client, setname):
    k = (NS, setname("03"), "l")
    client.put(k, {"l": [3, 1, 2]})
    res = client.operate_ordered(k, [
        lop.list_append("l", 5), lop.list_insert("l", 0, 0), lop.list_size("l"), op.read("l"),
        lop.list_get_by_rank("l", -1, aerospike.LIST_RETURN_VALUE),        # rank -1 = 가장 큰 값
        lop.list_get_by_index("l", 0, aerospike.LIST_RETURN_VALUE),        # index = 위치
        lop.list_get_by_value("l", 3, aerospike.LIST_RETURN_INDEX),        # 값 3 이 있는 위치들
        lop.list_pop("l", 0), lop.list_remove_by_rank("l", 0, aerospike.LIST_RETURN_VALUE), op.read("l"),
    ])[2]
    assert res == [("l", 4), ("l", 5), ("l", 5), ("l", [0, 3, 1, 2, 5]), ("l", 5), ("l", 0), ("l", [1]), ("l", 0), ("l", 1), ("l", [3, 2, 5])]
    # append 는 새 길이를, insert 도 길이를 돌려준다. 범위 밖 index 단건은 26, 범위 연산은 빈 결과(0 개)
    with pytest.raises(ex.OpNotApplicable):
        client.operate(k, [lop.list_get_by_index("l", 99, aerospike.LIST_RETURN_VALUE)])
    assert client.operate(k, [lop.list_get_by_index_range("l", 99, 5, aerospike.LIST_RETURN_COUNT)])[2] == {"l": 0}
    # increment/set/trim/pop_range
    client.put(k, {"q": [5, 6, 7, 8, 9]})
    res = client.operate_ordered(k, [lop.list_increment("q", 0, 10), lop.list_set("q", 1, 60), lop.list_trim("q", 0, 3), op.read("q"),
                                     lop.list_pop_range("q", 0, 2), op.read("q")])[2]
    assert res == [("q", 15), ("q", 2), ("q", [15, 60, 7]), ("q", [15, 60]), ("q", [7])]   # trim 은 "지운 개수" 반환


def test_ordered_list_and_write_flags(client, setname):
    k = (NS, setname("03"), "ol")
    client.put(k, {"l": [3, 1, 2]})
    res = client.operate_ordered(k, [lop.list_set_order("l", aerospike.LIST_ORDERED), lop.list_append("l", 5), op.read("l"),
                                     lop.list_get_by_value_range("l", aerospike.LIST_RETURN_VALUE, 2, 5)])[2]
    assert res == [("l", 4), ("l", [1, 2, 3, 5]), ("l", [2, 3])]           # 정렬 리스트: append 가 정렬 위치에 들어간다, 범위는 [begin, end)
    # ADD_UNIQUE: 중복이면 ElementExistsError(24). NO_FAIL 을 같이 주면 조용히 무시
    with pytest.raises(ex.ElementExistsError) as e:
        client.operate(k, [lop.list_append("l", 1, {"write_flags": aerospike.LIST_WRITE_ADD_UNIQUE})])
    assert e.value.code == 24
    res = client.operate_ordered(k, [lop.list_append("l", 1, {"write_flags": aerospike.LIST_WRITE_ADD_UNIQUE | aerospike.LIST_WRITE_NO_FAIL}), op.read("l")])[2]
    assert res == [("l", 4), ("l", [1, 2, 3, 5])]
    # 리스트 정렬과 타입 간 순서: NIL < BOOL < INT < STRING < LIST < MAP < BYTES < DOUBLE
    client.put(k, {"mix": [3, "a", 1.5, None, True, [1], {"x": 1}, b"\x00"]})
    assert client.operate_ordered(k, [lop.list_set_order("mix", aerospike.LIST_ORDERED), op.read("mix")])[2] == \
        [("mix", [None, True, 3, "a", [1], {"x": 1}, b"\x00", 1.5])]
    client.put(k, {"lm": [{"a": 1}, {"a": 3}, {"a": 2}]})
    assert client.operate_ordered(k, [lop.list_sort("lm", aerospike.LIST_SORT_DESCENDING), op.read("lm")])[2] == [("lm", [{"a": 3}, {"a": 2}, {"a": 1}])]
    # 와일드카드/무한대로 "맵 값 기준" 검색
    assert client.operate(k, [lop.list_get_by_value("lm", {"a": aerospike.CDTWildcard()}, aerospike.LIST_RETURN_COUNT)])[2] == {"lm": 3}
    assert client.operate(k, [lop.list_get_by_value_range("lm", aerospike.LIST_RETURN_VALUE, {"a": 2}, aerospike.CDTInfinite())])[2] == {"lm": [{"a": 3}, {"a": 2}]}


def test_map_operations_and_order(client, setname):
    k = (NS, setname("03"), "m")
    client.put(k, {"m": {"b": 2, "a": 1}})
    res = client.operate_ordered(k, [
        mop.map_put("m", "c", 3), mop.map_increment("m", "a", 10), mop.map_size("m"),
        mop.map_get_by_key("m", "a", aerospike.MAP_RETURN_VALUE),
        mop.map_get_by_rank_range("m", -2, 2, aerospike.MAP_RETURN_KEY_VALUE),     # 값 기준 상위 2 (작은 순)
        mop.map_get_by_index_range("m", 0, 2, aerospike.MAP_RETURN_KEY),           # 키 기준 앞 2
        mop.map_remove_by_key("m", "b", aerospike.MAP_RETURN_VALUE), op.read("m"),
    ])[2]
    assert res == [("m", 3), ("m", 11), ("m", 3), ("m", 11), ("m", ["c", 3, "a", 11]), ("m", ["a", "b"]), ("m", 2), ("m", {"a": 11, "c": 3})]
    # KEY_VALUE 반환은 평탄한 [k, v, k, v] 리스트. 정수 키도 된다
    client.put(k, {"im": {3: "c", 1: "a", 2: "b"}})
    assert client.operate(k, [mop.map_get_by_index_range("im", 0, 3, aerospike.MAP_RETURN_KEY)])[2] == {"im": [1, 2, 3]}
    # 맵 순서: put 으로 넣은 맵은 UNORDERED, map_put 정책/set_policy/map_create 로 KEY_ORDERED/KEY_VALUE_ORDERED. 읽으면 둘 다 Python dict
    res = client.operate_ordered(k, [mop.map_set_policy("m", {"map_order": aerospike.MAP_KEY_ORDERED}), mop.map_put("m", "0", 0), op.read("m")])[2]
    assert res == [("m", None), ("m", 3), ("m", {"0": 0, "a": 11, "c": 3})]
    res = client.operate_ordered(k, [mop.map_create("cm", aerospike.MAP_KEY_ORDERED, False), lop.list_create("cl", aerospike.LIST_ORDERED, False, False),
                                     op.read("cm"), op.read("cl")])[2]
    assert res == [("cm", None), ("cl", None), ("cm", {}), ("cl", [])]
    # 쓰기 플래그: CREATE_ONLY(있으면 24), UPDATE_ONLY(없으면 23), NO_FAIL(무시), PARTIAL(되는 것만)
    with pytest.raises(ex.ElementExistsError):
        client.operate(k, [mop.map_put("m", "a", 2, {"map_write_flags": aerospike.MAP_WRITE_FLAGS_CREATE_ONLY})])
    with pytest.raises(ex.ElementNotFoundError) as e:
        client.operate(k, [mop.map_put("m", "zz", 2, {"map_write_flags": aerospike.MAP_WRITE_FLAGS_UPDATE_ONLY})])
    assert e.value.code == 23
    res = client.operate_ordered(k, [mop.map_put_items("m", {"a": 9, "d": 4}, {"map_write_flags": aerospike.MAP_WRITE_FLAGS_CREATE_ONLY | aerospike.MAP_WRITE_FLAGS_PARTIAL | aerospike.MAP_WRITE_FLAGS_NO_FAIL}), op.read("m")])[2]
    assert res == [("m", 4), ("m", {"0": 0, "a": 11, "c": 3, "d": 4})]   # a 는 건너뛰고 d 만 들어감


def test_leaderboard_with_key_value_ordered_map(client, setname):
    """값으로 정렬된 맵(KEY_VALUE_ORDERED) 은 rank 연산이 O(log n): 리더보드 Top-N, 내 순위, 하위 제거를 레코드 안에서 원자적으로."""
    k = (NS, setname("03"), "lb")
    client.operate(k, [mop.map_put_items("lb", {"u1": 50, "u2": 90, "u3": 70, "u4": 10}, {"map_order": aerospike.MAP_KEY_VALUE_ORDERED})])
    top2 = client.operate(k, [mop.map_get_by_rank_range("lb", -2, 2, aerospike.MAP_RETURN_KEY_VALUE)])[2]["lb"]
    assert top2 == ["u3", 70, "u2", 90]                                      # 오름차순 rank: -2 부터 2개
    assert client.operate(k, [mop.map_get_by_key("lb", "u3", aerospike.MAP_RETURN_RANK)])[2] == {"lb": 2}   # 0 부터 센 순위
    assert client.operate(k, [mop.map_get_by_rank_range("lb", -2, 2, aerospike.MAP_RETURN_KEY, inverted=True)])[2] == {"lb": ["u4", "u1"]}   # inverted = 나머지
    assert client.operate(k, [mop.map_get_by_value_range("lb", 60, 100, aerospike.MAP_RETURN_KEY)])[2] == {"lb": ["u2", "u3"]}
    # 값 70 부터 위로 2개. 인자 순서가 (bin, value, offset, return_type, count) 라 count 를 return_type 자리에 넣으면 조용히 다른 결과가 나온다
    assert client.operate(k, [mop.map_get_by_value_rank_range_relative("lb", 70, 0, aerospike.MAP_RETURN_KEY, 2)])[2] == {"lb": ["u3", "u2"]}
    assert client.operate(k, [mop.map_get_by_value_rank_range_relative("lb", 70, 0, 2, aerospike.MAP_RETURN_KEY)])[2] == {"lb": [1, 2]}    # 2 == MAP_RETURN_REVERSE_INDEX 로 해석됨
    res = client.operate_ordered(k, [mop.map_remove_by_rank_range("lb", 0, 1, aerospike.MAP_RETURN_KEY), mop.map_size("lb")])[2]
    assert res == [("lb", ["u4"]), ("lb", 3)]
    client.operate(k, [mop.map_increment("lb", "u1", 100)])                 # 점수 갱신도 원자적
    assert client.operate(k, [mop.map_get_by_rank("lb", -1, aerospike.MAP_RETURN_KEY)])[2] == {"lb": "u1"}


def test_ctx_addresses_nested_elements(client, setname):
    """ctx 목록으로 중첩 경로를 지정해 그 안의 리스트/맵에만 연산한다. 없는 경로는 26, *_create ctx 는 경로를 만들어 준다."""
    k = (NS, setname("03"), "n")
    client.put(k, {"d": {"users": [{"id": 1, "score": 5}, {"id": 2, "score": 7}], "meta": {"tags": ["a"]}}})
    users1 = [cdt_ctx.cdt_ctx_map_key("users"), cdt_ctx.cdt_ctx_list_index(1)]
    res = client.operate_ordered(k, [
        lop.list_append("d", "b", ctx=[cdt_ctx.cdt_ctx_map_key("meta"), cdt_ctx.cdt_ctx_map_key("tags")]),
        mop.map_increment("d", "score", 100, ctx=users1),
        mop.map_get_by_key("d", "score", aerospike.MAP_RETURN_VALUE, ctx=users1),
        op.read("d"),
    ])[2]
    assert res == [("d", 2), ("d", 107), ("d", 107), ("d", {"meta": {"tags": ["a", "b"]}, "users": [{"id": 1, "score": 5}, {"id": 2, "score": 107}]})]
    with pytest.raises(ex.OpNotApplicable):
        client.operate(k, [mop.map_put("d", "x", 1, ctx=[cdt_ctx.cdt_ctx_map_key("missing")])])
    res = client.operate_ordered(k, [mop.map_put("d", "x", 1, ctx=[cdt_ctx.cdt_ctx_map_key_create("new", aerospike.MAP_KEY_ORDERED)]), op.read("d")])[2]
    assert res[0] == ("d", 1) and res[1][1]["new"] == {"x": 1}
    # 중첩 맵 값은 list_get_by_value + 와일드카드로도 찾는다: score 가 무엇이든 id 2 인 원소의 index
    assert client.operate(k, [lop.list_get_by_value("d", {"id": 2, "score": aerospike.CDTWildcard()}, aerospike.LIST_RETURN_INDEX,
                                                      ctx=[cdt_ctx.cdt_ctx_map_key("users")])])[2] == {"d": [1]}


def test_nesting_depth_limit_64(client, setname):
    """8.2 부터 CDT 중첩은 64 단계까지. 넘는 레코드 전체 쓰기는 일반 ServerError(1) 로 거부된다."""
    k = (NS, setname("03"), "deep")

    def nested(depth):
        v = 1
        for _ in range(depth):
            v = {"k": v}
        return v

    client.put(k, {"deep": nested(63)})
    assert client.get(k)[2]["deep"]["k"]["k"] is not None
    with pytest.raises(ex.ServerError) as e:
        client.put(k, {"deep": nested(65)})
    assert e.value.code == 1
