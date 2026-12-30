"""notes/06-secondary-index-query.md 의 증거: 보조 인덱스 생성(integer/string/geo/list/mapvalues/ctx, 멱등·200), sindex-list v1 numeric vs v2 integer,
equals/between/contains/geo 쿼리, 인덱스 없는 where 201, 필터 표현식+select, 스캔/페이지네이션/파티션 필터/max_records/nobins/add_ops,
표현식 인덱스(8.1) 와 where_with_expr/where_with_index_name, 셋 인덱스, expected_duration 통계, sindex-stat."""
import time

import aerospike
import pytest
from aerospike import exception as ex
from aerospike import predicates as p
from aerospike_helpers import cdt_ctx
from aerospike_helpers import expressions as exp
from aerospike_helpers.operations import operations as op

from conftest import NS, info, ns_stats, parse_info, set_stats, sindex_list, wait_for


@pytest.fixture(scope="module")
def data(client, setname):
    s = setname("06")
    for i in range(20):
        client.put((NS, s, i), {"n": i, "name": f"user{i % 5}", "tags": [f"t{i % 3}", "all"], "attrs": {"city": f"c{i % 4}", "age": 20 + i},
                                "loc": aerospike.GeoJSON({"type": "Point", "coordinates": [127.0 + i * 0.01, 37.5]})},
                   policy={"key": aerospike.POLICY_KEY_SEND})
    return s


def _n(records):
    return sorted(r[2]["n"] for r in records)


def test_create_indexes_of_each_kind(client, data, sindex):
    s = data
    assert sindex(s, "n", aerospike.INDEX_INTEGER, "n") == f"{s}_n"
    sindex(s, "name", aerospike.INDEX_STRING, "name")
    sindex(s, "tags", aerospike.INDEX_STRING, "tags", index_type=aerospike.INDEX_TYPE_LIST)
    sindex(s, "attrs", aerospike.INDEX_STRING, "city", index_type=aerospike.INDEX_TYPE_MAPVALUES)
    sindex(s, "loc", aerospike.INDEX_GEO2DSPHERE, "loc")
    sindex(s, "attrs", aerospike.INDEX_INTEGER, "age", ctx=[cdt_ctx.cdt_ctx_map_key("age")])      # 맵 안의 특정 키 값에 인덱스
    lst = sindex_list(client)
    assert lst[f"{s}_n"]["type"] == "integer" and lst[f"{s}_tags"]["indextype"] == "list" and lst[f"{s}_city"]["indextype"] == "mapvalues"
    assert lst[f"{s}_age"]["context"] == "[map_key(<string#3>)]" and lst[f"{s}_loc"]["type"] == "geo2dsphere"
    assert all(v["state"] == "RW" for v in lst.values())
    # v1 응답은 아직 numeric, 8.2 의 v=v2 가 integer. 클라이언트 20 엔 INDEX_NUMERIC 상수가 없다
    assert f"indexname={s}_n:set={s}:bin=n:type=numeric" in info(client, "sindex-list:ns=test")
    assert not hasattr(aerospike, "INDEX_NUMERIC")
    # 같은 정의로 다시 만들면 0(멱등), 같은 이름에 다른 정의면 IndexFoundError(200). 같은 bin 에 다른 이름은 허용
    assert client.index_single_value_create(NS, s, "n", aerospike.INDEX_INTEGER, f"{s}_n") == 0
    with pytest.raises(ex.IndexFoundError) as e:
        client.index_single_value_create(NS, s, "name", aerospike.INDEX_STRING, f"{s}_n")
    assert e.value.code == 200
    st = parse_info(info(client, f"sindex-stat:ns=test;indexname={s}_n"))
    assert st["entries"] == "20" and st["load_pct"] == "100" and st["entries_per_rec"] == "1"


def test_query_predicates(client, data, sindex):
    s = data
    for bin_, dt, suf, it, ctx in [("n", aerospike.INDEX_INTEGER, "n", None, None), ("name", aerospike.INDEX_STRING, "name", None, None),
                                   ("tags", aerospike.INDEX_STRING, "tags", aerospike.INDEX_TYPE_LIST, None),
                                   ("attrs", aerospike.INDEX_STRING, "city", aerospike.INDEX_TYPE_MAPVALUES, None),
                                   ("loc", aerospike.INDEX_GEO2DSPHERE, "loc", None, None),
                                   ("attrs", aerospike.INDEX_INTEGER, "age", None, [cdt_ctx.cdt_ctx_map_key("age")])]:
        if f"{s}_{suf}" not in sindex_list(client):
            sindex(s, bin_, dt, suf, index_type=it, ctx=ctx)

    def q(pred, ctx=None):
        qq = client.query(NS, s)
        qq.where(pred, ctx) if ctx else qq.where(pred)
        return _n(qq.results())

    assert q(p.equals("n", 3)) == [3]
    assert q(p.between("n", 3, 6)) == [3, 4, 5, 6]                                            # 양끝 포함
    assert q(p.equals("name", "user1")) == [1, 6, 11, 16]
    assert q(p.contains("tags", aerospike.INDEX_TYPE_LIST, "t1")) == [1, 4, 7, 10, 13, 16, 19]
    assert q(p.contains("attrs", aerospike.INDEX_TYPE_MAPVALUES, "c2")) == [2, 6, 10, 14, 18]
    assert q(p.between("attrs", 25, 27), [cdt_ctx.cdt_ctx_map_key("age")]) == [5, 6, 7]       # where(predicate, ctx) 위치 인자
    assert q(p.geo_within_radius("loc", 127.05, 37.5, 1500)) == [4, 5, 6]                       # 미터
    region = '{"type":"Polygon","coordinates":[[[127.0,37.4],[127.035,37.4],[127.035,37.6],[127.0,37.6],[127.0,37.4]]]}'
    assert q(p.geo_within_geojson_region("loc", region)) == [1, 2, 3]                            # 경계(127.0, 127.035 근처) 는 부동소수 때문에 빠질 수 있다
    # 인덱스 없는 bin 의 where 는 스캔으로 떨어지지 않고 IndexNotFound(201) 다 (8.2 서버의 allowScansWithWhere 는 Python 클라이언트에 아직 없다)
    with pytest.raises(ex.IndexNotFound) as e:
        qq = client.query(NS, s)
        qq.where(p.equals("noidx", 1))
        qq.results()
    assert e.value.code == 201 and "sub-errors" in e.value.msg
    # 조건은 하나만: where 두 번은 ClientError. 추가 조건은 필터 표현식으로
    qq = client.query(NS, s)
    qq.where(p.between("n", 0, 19))
    with pytest.raises(ex.ClientError):
        qq.where(p.equals("name", "user2"))
    qq.select("n", "name")
    res = qq.results({"expressions": exp.Eq(exp.StrBin("name"), "user2").compile()})
    assert _n(res) == [2, 7, 12, 17] and set(res[0][2]) == {"n", "name"}
    # expected_duration SHORT 는 서버 통계에서 short 로 센다
    before = ns_stats(client)
    qq = client.query(NS, s)
    qq.where(p.equals("n", 3))
    qq.results({"expected_duration": aerospike.QUERY_DURATION_SHORT})
    after = ns_stats(client)
    assert int(after["si_query_short_basic_complete"]) == int(before["si_query_short_basic_complete"]) + 1


def test_scan_pagination_partitions_and_projection(client, data):
    s = data
    assert len(client.query(NS, s).results()) == 20                                              # where 없는 query = 스캔 (pi_query)
    q = client.query(NS, s)
    q.max_records = 7
    q.paginate()
    pages = []
    while not q.is_done():
        pages.append(len(q.results()))
    assert pages == [7, 7, 6]
    # 파티션 필터: 4096 파티션을 반으로 나눠 읽으면 합이 전체. 병렬 스캔/재개의 단위
    a = client.query(NS, s).results({"partition_filter": {"begin": 0, "count": 2048}})
    b = client.query(NS, s).results({"partition_filter": {"begin": 2048, "count": 2048}})
    assert len(a) + len(b) == 20 and 0 < len(a) < 20
    # nobins 옵션은 meta 만, add_ops 로 읽기 연산 프로젝션
    assert client.query(NS, s).results(None, {"nobins": True})[0][2] == {}
    q = client.query(NS, s)
    q.add_ops([op.read("n")])
    assert set(q.results()[0][2]) == {"n"}
    q = client.query(NS, s)
    q.max_records = 5
    assert len(q.results()) == 5
    # Top-K(order_by + top_k) 는 서버 8.2.1+ 라 8.2.0 에선 클라이언트가 거부한다
    q = client.query(NS, s)
    q.order_by("n", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
    q.top_k = 3
    with pytest.raises(ex.ParamError, match="not supported by all nodes"):
        q.results()


def test_expression_index_and_where_with_expr(client, data):
    """8.1 표현식 인덱스: bin 이 아니라 표현식 결과에 인덱스. 조회는 where_with_expr(같은 표현식, predicate(bin=None)) 또는 where_with_index_name."""
    s = data
    age = exp.MapGetByKey(None, aerospike.MAP_RETURN_VALUE, exp.ResultType.INTEGER, "age", exp.MapBin("attrs")).compile()
    name = f"{s}_ageidx"
    assert client.index_expr_create(NS, s, aerospike.INDEX_TYPE_DEFAULT, aerospike.INDEX_INTEGER, age, name) == 0
    try:
        wait_for(lambda: parse_info(info(client, f"sindex-stat:ns=test;indexname={name}")).get("load_pct") == "100", what="expr index")
        row = sindex_list(client)[name]
        assert row["bin"] == "null" and row["exp"] == 'map_get_by_key(NULL, 7, <string#3>, bin_map("attrs"))'
        q = client.query(NS, s)
        q.where_with_expr(age, p.between(None, 25, 27))
        assert _n(q.results()) == [5, 6, 7]
        q = client.query(NS, s)
        q.where_with_index_name(name, p.between(None, 30, 32))
        assert _n(q.results()) == [10, 11, 12]
    finally:
        client.index_remove(NS, name)


def test_set_index(client, data):
    """셋 인덱스(set index): 셋의 레코드만 모은 인덱스라 셋 스캔이 네임스페이스 전체 스캔 대신 그 셋만 돈다. sets 의 enable-index 가 true 가 된다."""
    s = data
    name = f"{s}_set"
    assert set_stats(client, NS, s)["enable-index"] == "false"
    assert client.index_set_create(NS, s, name) == 0
    wait_for(lambda: set_stats(client, NS, s)["enable-index"] == "true", what="set index on")
    assert name in sindex_list(client)
    assert len(client.query(NS, s).results()) == 20
    client.index_remove(NS, name)                                         # 끄기는 index_remove 또는 set-config enable-index=false
    wait_for(lambda: set_stats(client, NS, s)["enable-index"] == "false", what="set index off")
