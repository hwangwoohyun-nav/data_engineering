"""notes/14-data-modeling-patterns.md 의 증거: 1MB 레코드 한도(max-record-size 동적, 13 RecordTooBig)와 bucket 분할, 고정 창 레이트 리미터(셋 default-ttl + TTL_DONT_UPDATE + 필터 표현식)
와 슬라이딩 창(맵), 캐시(CREATE_ONLY + TTL + read touch), 시계열(id:시간버킷 + KEY_ORDERED 맵 + batch_operate 범위), 리더보드(KEY_VALUE_ORDERED 맵 rank),
유니크 카운트(HLL 일별 + union), 위치(geo 인덱스 + 표현식 필터, CmpGeo), 다대다(양방향 맵 vs mapkeys 인덱스), 키 타입(bool==int, bytearray, digest-only)."""
import json
import time

import aerospike
import pytest
from aerospike import exception as ex
from aerospike import predicates as p
from aerospike_helpers import expressions as exp
from aerospike_helpers.operations import expression_operations as eo
from aerospike_helpers.operations import hll_operations as hop
from aerospike_helpers.operations import list_operations as lop
from aerospike_helpers.operations import map_operations as mop
from aerospike_helpers.operations import operations as op

from conftest import MEM_NS, NS, aql, info, parse_info, set_config, wait_for


def size_of(client, key):
    return client.operate(key, [eo.expression_read("sz", exp.RecordSize().compile())])[2]["sz"]


def test_record_size_limit_and_buckets(client, setname):
    s = setname("14")
    assert "max-record-size=1048576" in info(client, "get-config:context=namespace;id=test")   # 기본 1MiB (device/memory 둘 다)
    client.put((NS, s, "big"), {"b": bytearray(900_000)})
    assert 900_000 < size_of(client, (NS, s, "big")) < 900_200                                  # 데이터 + 헤더/셋 이름/bin 이름 오버헤드 (수십 B)
    with pytest.raises(ex.RecordTooBig) as e:
        client.put((NS, s, "too"), {"b": bytearray(1_100_000)})
    assert e.value.code == 13
    set_config(client, "namespace;id=test", **{"max-record-size": str(2 * 1024 * 1024)})          # 동적으로 올릴 수 있다 (write block 8MiB 안에서)
    try:
        client.put((NS, s, "big2"), {"b": bytearray(1_500_000)})
        with pytest.raises(ex.RecordTooBig):
            client.put((MEM_NS, s, "big2"), {"b": bytearray(1_500_000)})                           # 네임스페이스마다 따로
        with pytest.raises(ex.InvalidRequest, match="invalid set-config"):
            set_config(client, "namespace;id=test", **{"max-record-size": str(9 * 1024 * 1024)})
    finally:
        set_config(client, "namespace;id=test", **{"max-record-size": str(1024 * 1024)})
    # 맵 엔트리 하나(문자열 키 10자 + 정수) 가 13B 정도. 8만 개쯤에서 한도에 닿는다 → 팔로워 같은 큰 집합은 bucket 으로 나눈다
    client.put((NS, s, "fan50k"), {"f": {f"user{i:06d}": 1 for i in range(50_000)}})
    assert 640_000 < size_of(client, (NS, s, "fan50k")) < 660_000
    with pytest.raises(ex.RecordTooBig):
        client.put((NS, s, "fan85k"), {"f": {f"user{i:06d}": 1 for i in range(85_000)}})
    bucket = 1000
    for i in range(2500):
        client.operate((NS, s, f"feed:{i // bucket}"), [lop.list_append("l", i)])                # 키 = id:버킷번호, 각 버킷은 작은 레코드
    assert [client.operate((NS, s, f"feed:{b}"), [lop.list_size("l")])[2]["l"] for b in range(3)] == [1000, 1000, 500]
    recs = client.batch_read([(NS, s, f"feed:{b}") for b in range(3)]).batch_records
    assert [v for r in recs for v in r.record[2]["l"]] == list(range(2500))                      # 재조립은 batch 한 번


def test_rate_limiter_fixed_and_sliding_window(client, setname):
    s = setname("14")
    rl = f"{s}_rl"
    set_config(client, f"namespace;id=test;set={rl}", **{"default-ttl": "2"})                     # 셋 수준 default-ttl (7.1+)
    try:
        assert "default-ttl=2" in [r for r in info(client, "sets/test").split(";") if f"set={rl}:" in r][0]
        key = (NS, rl, "user1")
        limit = 3

        def hit():
            try:
                _, meta, bins = client.operate(key, [op.increment("n", 1), op.read("n")],
                                               policy={"ttl": aerospike.TTL_DONT_UPDATE, "expressions": exp.LT(exp.IntBin("n"), limit).compile()})
                return ("ok", bins["n"], meta["ttl"])
            except ex.FilteredOut as e:                                                           # 27: 한도 초과는 서버에서 거른다 (쓰기 없음)
                assert e.code == 27
                return ("limited", client.get(key)[2]["n"], client.get(key)[1]["ttl"])

        assert [hit() for _ in range(5)] == [("ok", 1, 2), ("ok", 2, 2), ("ok", 3, 2), ("limited", 3, 2), ("limited", 3, 2)]
        # 첫 increment 가 레코드를 만들 때 셋 default-ttl 을 받고, 이후는 TTL_DONT_UPDATE 라 창이 밀리지 않는다 → 만료가 곧 창 리셋
        wait_for(lambda: client.exists(key)[1] is None, timeout=6, what="window expiry")
        assert hit() == ("ok", 1, 2)
        # 레코드가 없을 때 필터 표현식(LT(IntBin n, 3)) 은 쓰기를 막지 않는다 → 첫 요청이 레코드를 만든다
        assert client.operate((NS, s, "nx"), [op.increment("n", 1), op.read("n")], policy={"expressions": exp.LT(exp.IntBin("n"), limit).compile()})[2] == {"n": 1}
    finally:
        set_config(client, f"namespace;id=test;set={rl}", **{"default-ttl": "0"})
        client.truncate(NS, rl, 0)
    # 슬라이딩 창: 맵 {timestamp: 1}, 한 operate 로 "오래된 것 제거 → 추가 → 크기"
    key = (NS, s, "slide")
    window = 300
    seen = []
    for i in range(6):
        t = 1_000_000 + i * 100
        res = client.operate_ordered(key, [mop.map_remove_by_key_range("w", 0, t - window, aerospike.MAP_RETURN_COUNT),
                                           mop.map_put("w", t, 1, {"map_order": aerospike.MAP_KEY_ORDERED}),
                                           mop.map_size("w")])
        seen.append(tuple(v for _, v in res[2]))
    assert seen == [(None, 1, 1), (0, 2, 2), (0, 3, 3), (0, 4, 4), (1, 4, 4), (1, 4, 4)]            # 창 안 최대 4개(0,100,200,300), 매번 1개 밀려남


def test_cache_aside(client, setname):
    s = setname("14")
    key = (NS, s, "cache")
    client.put(key, {"v": "db-value"}, policy={"exists": aerospike.POLICY_EXISTS_CREATE, "ttl": 10})     # populate 는 create-only: 경쟁해도 한 번만
    with pytest.raises(ex.RecordExistsError):
        client.put(key, {"v": "other"}, policy={"exists": aerospike.POLICY_EXISTS_CREATE, "ttl": 10})
    time.sleep(1.2)
    assert client.get(key)[1]["ttl"] <= 9
    assert client.get(key, policy={"read_touch_ttl_percent": 100})[2] == {"v": "db-value"}           # 읽을 때 TTL 연장 (LRU 비슷한 효과)
    assert client.get(key)[1]["ttl"] == 10


def test_time_series_buckets(client, setname):
    s = setname("14")
    base = 1_700_000_000 - 1_700_000_000 % 3600                                                # 시간 경계에 맞춘 시작
    for h in range(2):
        for m in range(0, 60, 10):
            ts = base + h * 3600 + m * 60
            client.operate((NS, s, f"sensor1:{ts // 3600}"), [mop.map_put("v", ts, h * 100 + m, {"map_order": aerospike.MAP_KEY_ORDERED})])   # 키 = id:시간버킷
    lo, hi = base + 40 * 60, base + 3600 + 20 * 60 + 1
    keys = [(NS, s, f"sensor1:{h}") for h in range(lo // 3600, hi // 3600 + 1)]                 # 범위가 걸치는 버킷만 계산해서
    res = client.batch_operate(keys, [mop.map_get_by_key_range("v", lo, hi, aerospike.MAP_RETURN_KEY_VALUE)])   # 한 번에 범위 읽기
    assert [r.result for r in res.batch_records] == [0, 0]
    assert res.batch_records[0].record[2]["v"] == [base + 2400, 40, base + 3000, 50]
    assert res.batch_records[1].record[2]["v"] == [base + 3600, 100, base + 4200, 110, base + 4800, 120]
    assert size_of(client, keys[0]) < 200


def test_leaderboard(client, setname):
    s = setname("14")
    key = (NS, s, "lb")
    client.operate(key, [mop.map_put_items("lb", {"a": 10, "b": 30, "c": 20, "d": 25}, {"map_order": aerospike.MAP_KEY_VALUE_ORDERED})])
    assert client.operate(key, [mop.map_get_by_rank_range("lb", -2, 2, aerospike.MAP_RETURN_KEY_VALUE)])[2]["lb"] == ["d", 25, "b", 30]   # 상위 2 (값 기준 rank)
    assert client.operate(key, [mop.map_get_by_key("lb", "c", aerospike.MAP_RETURN_REVERSE_RANK)])[2]["lb"] == 2                        # c 는 3등 (0-based 2)
    res = client.operate_ordered(key, [mop.map_increment("lb", "a", 25), mop.map_get_by_key("lb", "a", aerospike.MAP_RETURN_REVERSE_RANK)])
    assert res[2] == [("lb", 35), ("lb", 0)]                                                                                         # 점수 갱신과 새 순위를 한 번에
    assert client.operate(key, [mop.map_get_by_value_rank_range_relative("lb", 20, -1, aerospike.MAP_RETURN_KEY_VALUE, 3)])[2]["lb"] == ["c", 20, "d", 25]   # 20점(rank 0) 주변 -1..+1: 아래쪽은 없어 2개
    assert client.operate(key, [mop.map_remove_by_rank_range("lb", 0, 1, aerospike.MAP_RETURN_KEY), mop.map_size("lb")])[2]["lb"] == 3   # 꼴찌 잘라 상위 N 유지


def test_unique_count_hll(client, setname):
    s = setname("14")
    for day in range(3):
        client.operate((NS, s, f"uv:{day}"), [hop.hll_add("h", [f"u{i}" for i in range(day * 500, day * 500 + 1000)], 12)])   # 일별 HLL, 하루 1000명·절반 겹침
    others = [client.get((NS, s, f"uv:{d}"))[2]["h"] for d in range(1, 3)]
    day0 = client.operate((NS, s, "uv:0"), [hop.hll_get_count("h")])[2]["h"]
    union = client.operate((NS, s, "uv:0"), [hop.hll_get_union_count("h", others)])[2]["h"]
    assert 950 <= day0 <= 1050 and 1900 <= union <= 2100                                           # 진짜 2000, 오차 ~2%
    assert 3000 < len(others[0]) < 3200                                                           # index_bits 12 → 3KB 고정 크기 (원소 수 무관)


def test_geo_with_filter(client, setname, sindex):
    s = setname("14")
    sindex(s, "loc", aerospike.INDEX_GEO2DSPHERE, "geo")
    pts = {"cafe1": (127.0, 37.5, "cafe"), "cafe2": (127.01, 37.51, "cafe"), "bar1": (127.005, 37.505, "bar"), "far": (128.0, 36.0, "cafe")}
    for name, (lon, lat, cat) in pts.items():
        client.put((NS, s, name), {"loc": aerospike.GeoJSON({"type": "Point", "coordinates": [lon, lat]}), "cat": cat, "n": name})
    q = client.query(NS, s)
    q.where(p.geo_within_radius("loc", 127.0, 37.5, 3000))
    q.select("n")
    assert sorted(r[2]["n"] for r in q.results()) == ["bar1", "cafe1", "cafe2"]
    assert sorted(r[2]["n"] for r in q.results({"expressions": exp.Eq(exp.StrBin("cat"), "cafe").compile()})) == ["cafe1", "cafe2"]   # 인덱스 + 표현식 필터
    circle = aerospike.GeoJSON({"type": "AeroCircle", "coordinates": [[127.0, 37.5], 1000]})
    near = client.operate((NS, s, "cafe1"), [eo.expression_read("near", exp.CmpGeo(exp.GeoBin("loc"), circle).compile())])[2]["near"]
    assert near is True                                                                           # 표현식의 geo 리터럴은 GeoJSON 객체 (JSON 문자열은 4 REQUEST_INVALID)
    with pytest.raises(ex.InvalidRequest):
        client.operate((NS, s, "cafe1"), [eo.expression_read("near", exp.CmpGeo(exp.GeoBin("loc"), json.dumps(circle.unwrap())).compile())])


def test_many_to_many(client, setname, sindex):
    s = setname("14")
    now = 1_700_000_000
    client.operate((NS, s, "u:A"), [mop.map_put("following", "B", now), mop.map_put("following", "C", now + 1)])   # 양방향 맵: 두 레코드를 따로 쓴다 (원자적이지 않음)
    client.operate((NS, s, "u:B"), [mop.map_put("followers", "A", now)])
    client.operate((NS, s, "u:C"), [mop.map_put("followers", "A", now + 1)])
    client.put((NS, s, "posts:B"), {"p": ["b1", "b2"]})
    client.put((NS, s, "posts:C"), {"p": ["c1"]})
    following = client.operate((NS, s, "u:A"), [mop.map_get_by_key_range("following", aerospike.null(), aerospike.CDTInfinite(), aerospike.MAP_RETURN_KEY)])[2]["following"]
    assert following == ["B", "C"]
    feed = client.batch_read([(NS, s, f"posts:{u}") for u in following]).batch_records            # 읽기 팬아웃은 batch
    assert [r.record[2]["p"] for r in feed] == [["b1", "b2"], ["c1"]]
    # 역방향 맵을 유지하는 대신 mapkeys 보조 인덱스로 역조회할 수도 있다 (쓰기 1번, 읽기는 인덱스 쿼리)
    sindex(s, "following", aerospike.INDEX_STRING, "fk", index_type=aerospike.INDEX_TYPE_MAPKEYS)
    q = client.query(NS, s)
    q.where(p.contains("following", aerospike.INDEX_TYPE_MAPKEYS, "B"))
    assert [r[2]["following"] for r in q.results()] == [{"B": now, "C": now + 1}]


def test_key_types(client, setname):
    s = setname("14")
    client.put((NS, s, 42), {"t": "int"})
    client.put((NS, s, "42"), {"t": "str"})
    client.put((NS, s, bytearray(b"\x01\x02")), {"t": "blob", "flag": True}, policy={"key": aerospike.POLICY_KEY_SEND})
    assert client.get((NS, s, 42))[2]["t"] == "int" and client.get((NS, s, "42"))[2]["t"] == "str"   # 42 와 "42" 는 다른 레코드
    assert client.get((NS, s, bytearray(b"\x01\x02")), policy={"key": aerospike.POLICY_KEY_SEND})[0][2] == bytearray(b"\x01\x02")
    assert aerospike.calc_digest(NS, s, True) == aerospike.calc_digest(NS, s, 1)                  # bool 키는 정수 1/0 과 같은 레코드 (함정)
    client.put((NS, s, True), {"t": "bool"})
    assert client.get((NS, s, 1))[2]["t"] == "bool"
    for bad in (1.5, [1, 2], {"a": 1}):
        with pytest.raises(ex.ParamError, match="key is invalid"):
            client.put((NS, s, bad), {"t": "x"})
    digest = aerospike.calc_digest(NS, s, bytearray(b"\x01\x02"))
    assert len(digest) == 20 and client.get((NS, s, None, digest))[2]["t"] == "blob"                # digest-only 키: (ns, set, None, bytearray)
    with pytest.raises(ex.ParamError, match="expected a bytearray"):
        client.get((NS, s, None, bytes(digest)))
    assert client.operate((NS, s, bytearray(b"\x01\x02")), [eo.expression_read("b", exp.Eq(exp.BoolBin("flag"), True).compile())])[2]["b"] is True   # bool bin 은 네이티브 bool (send_bool_as 기본 AS_BOOL)
    assert "| true " in [l for l in aql(f"SELECT t, flag FROM test.{s}").splitlines() if "blob" in l][0]
