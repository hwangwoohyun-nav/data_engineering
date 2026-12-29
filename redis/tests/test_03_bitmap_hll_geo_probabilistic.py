"""notes/03-bitmap-hll-geo-probabilistic.md 의 증거: 비트맵(문자열/8.12 Roaring), BITFIELD, HyperLogLog, Geo, Bloom/Cuckoo/CMS/Top-K/t-digest."""
import math
import random

import pytest
import redis

from conftest import unique


def test_bitmap_is_a_string_and_bit_ops(r, key):
    b = key("bm")
    assert r.setbit(b, 7, 1) == 0 and r.getbit(b, 7) == 1 and r.getbit(b, 100) == 0   # 없는 비트는 0
    assert r.type(b) == "string" and r.strlen(b) == 1                 # 비트맵은 그냥 문자열
    assert r.setbit(b, 1_000_000, 1) == 0
    assert r.strlen(b) == 125_001                                      # 가장 먼 비트까지 0 으로 채운다 (122 KB)
    assert r.bitcount(b) == 2 and r.bitcount(b, 0, 0) == 1 and r.bitcount(b, 0, 10, "BIT") == 1
    assert r.bitpos(b, 1) == 7 and r.bitpos(b, 1, 1) == 1_000_000      # 바이트 1 부터
    assert r.bitrangeintarray(b, 0, -1) == [7, 1_000_000]              # 8.12: 켜진 비트의 오프셋 목록
    assert r.bitrangeintarray(b, 0, 100, "BIT") == [7]
    r.set(b, "foobar")
    assert r.bitcount(b) == 26 and r.bitcount(b, 1, 1) == 6 and r.bitcount(b, 5, 30, "BIT") == 17
    # BITOP: 짧은 쪽은 0 패딩, 결과 길이는 가장 긴 입력. 8.2 DIFF/DIFF1/ANDOR/ONE
    x, y1, y2, d = key("x"), key("y1"), key("y2"), key("d")
    for bit in (0, 1, 2, 3):
        r.setbit(x, bit, 1)
    r.setbit(y1, 1, 1)
    r.setbit(y2, 3, 1)
    r.setbit(y2, 9, 1)
    assert r.bitop("AND", d, x, y1) == 1 and r.bitrangeintarray(d, 0, -1) == [1]
    assert r.bitop("OR", d, x, y2) == 2 and r.bitrangeintarray(d, 0, -1) == [0, 1, 2, 3, 9]   # 길이 2 = 긴 쪽
    assert r.bitop("XOR", d, x, y1) == 1 and r.bitrangeintarray(d, 0, -1) == [0, 2, 3]
    assert r.bitop("NOT", d, y1) == 1 and r.bitcount(d) == 7
    assert r.bitop("DIFF", d, x, y1, y2) == 2 and r.bitrangeintarray(d, 0, -1) == [0, 2]       # X 에만
    assert r.bitop("DIFF1", d, x, y1, y2) == 2 and r.bitrangeintarray(d, 0, -1) == [9]        # Y 에는 있고 X 에 없음
    assert r.bitop("ANDOR", d, x, y1, y2) == 2 and r.bitrangeintarray(d, 0, -1) == [1, 3]     # X 이고 Y 중 하나 이상
    assert r.bitop("ONE", d, x, y1, y2) == 2 and r.bitrangeintarray(d, 0, -1) == [0, 2, 9]    # 정확히 하나에만
    with pytest.raises(redis.ResponseError):
        r.bitop("NOT", d, x, y1)                                       # NOT 은 단항


def test_roaring_bitmap_is_a_separate_type(r, key, restore_config):
    """8.12: bitmap-default-roaring yes 면 SETBIT 이 'bitmap' 타입(encoding bitmap-roaring) 을 만든다. 희소 비트맵이 수백 배 작다."""
    restore_config("bitmap-default-roaring")
    plain, roar = key("plain"), key("roar")
    r.setbit(plain, 1_000_000, 1)
    r.config_set("bitmap-default-roaring", "yes")
    r.setbit(roar, 1_000_000, 1)
    assert r.type(plain) == "string" and r.object("encoding", plain) == "raw"
    assert r.type(roar) == "bitmap" and r.object("encoding", roar) == "bitmap-roaring"
    assert r.memory_usage(plain) > 125_000 and r.memory_usage(roar) < 1_000   # 122 KB vs 320 B
    # 비트 명령은 같은 의미로 동작한다
    r.setbit(roar, 5, 1)
    assert r.bitcount(roar) == 2 and r.getbit(roar, 5) == 1 and r.bitpos(roar, 1) == 5
    assert r.bitrangeintarray(roar, 0, -1) == [5, 1_000_000]
    assert r.bitfield(roar).get("u8", 0).execute() == [4]              # 비트 5 → 00000100
    # 문자열 명령은 WRONGTYPE
    for fn in (lambda: r.get(roar), lambda: r.strlen(roar), lambda: r.append(roar, "x")):
        with pytest.raises(redis.ResponseError, match="WRONGTYPE"):
            fn()
    # BITOP 은 문자열/Roaring 을 섞어도 되고, 입력에 Roaring 이 하나라도 있으면 결과도 Roaring (설정과 무관)
    out = key("out")
    r.config_set("bitmap-default-roaring", "no")
    assert r.bitop("OR", out, plain, roar) == 125_001
    assert r.object("encoding", out) == "bitmap-roaring"
    assert r.bitop("OR", out, plain, plain) == 125_001 and r.type(out) == "string"


def test_bitfield_overflow_modes(r, key):
    b = key("bf")
    assert r.bitfield(b).set("i8", "#0", 100).set("i8", "#1", -2).execute() == [0, 0]   # #n = n 번째 i8 슬롯
    assert r.bitfield(b).get("i8", "#0").get("i8", "#1").get("u8", 8).execute() == [100, -2, 254]
    assert r.bitfield(b).incrby("i8", "#0", 30).execute() == [-126]                   # WRAP 기본
    assert r.bitfield(b, default_overflow="SAT").incrby("i8", "#0", -100).execute() == [-128]
    assert r.bitfield(b, default_overflow="FAIL").incrby("i8", "#0", -1).execute() == [None]   # 실패는 nil, 값 유지
    assert r.bitfield(b).get("i8", "#0").execute() == [-128]
    with pytest.raises(redis.ResponseError):
        r.bitfield(b).get("u64", 0).execute()                                          # unsigned 는 u63 까지
    assert r.bitfield_ro(b, "u4", 0) == [8]                                            # 읽기 전용 변형(복제본에서 가능)


def test_hyperloglog_sparse_dense_and_error(r, rb, key):
    h = key("hll")
    assert r.pfadd(h, "a", "b", "c") == 1 and r.pfadd(h, "a") == 0     # 추정이 바뀌었는지 0/1
    assert r.pfcount(h) == 3
    assert r.type(h) == "string" and r.strlen(h) < 100                   # sparse 표현 (문자열)
    assert r.execute_command("PFDEBUG", "ENCODING", h) == "sparse"
    r.pfadd(h, *range(20_000))
    assert r.execute_command("PFDEBUG", "ENCODING", h) == "dense" and r.strlen(h) == 12_304   # 12 KB 상한
    est = r.pfcount(h)
    assert abs(est - 20_003) / 20_003 < 0.03                             # 표준 오차 0.81%
    # 100 만 개를 넣어도 12 KB
    r.pfadd(h, *(f"u{i}" for i in range(200_000)))
    assert r.strlen(h) == 12_304 and abs(r.pfcount(h) - 220_003) / 220_003 < 0.03
    # PFMERGE 는 합집합 (중복은 한 번), PFCOUNT 여러 키도 합집합
    a, b, m = key("a"), key("b"), key("m")
    r.pfadd(a, *range(1000))
    r.pfadd(b, *range(500, 1500))
    assert r.pfmerge(m, a, b) and abs(r.pfcount(m) - 1500) < 50
    assert abs(r.pfcount(a, b) - 1500) < 50
    copy = key("copy")
    rb.set(copy, rb.get(h))                                              # HLL 은 문자열이라 GET/SET 으로 옮길 수 있다 (바이너리라 bytes 클라이언트)
    assert r.pfcount(copy) == r.pfcount(h)


def test_geo_is_a_sorted_set_of_geohashes(r, key):
    g = key("geo")
    assert r.geoadd(g, [13.361389, 38.115556, "Palermo", 15.087269, 37.502669, "Catania"]) == 2
    assert r.type(g) == "zset" and 0 < r.zscore(g, "Palermo") < 2**52    # 52 비트 geohash 가 점수
    assert r.geohash(g, "Palermo") == ["sqc8b49rny0"]
    assert r.geodist(g, "Palermo", "Catania") == 166274.1516 and r.geodist(g, "Palermo", "Catania", "km") == 166.2742
    lon, lat = r.geopos(g, "Palermo")[0]
    assert abs(lon - 13.361389) < 1e-5 and abs(lat - 38.115556) < 1e-5  # 저장 정밀도 ~0.5 m
    assert r.geopos(g, "nope") == [None]
    with pytest.raises(redis.ResponseError):
        r.geoadd(g, [200, 0, "bad"])                                     # 경도 ±180, 위도 ±85.05
    assert r.geoadd(g, [12.758489, 38.788135, "edge1", 17.241510, 38.788135, "edge2"]) == 2
    assert r.geosearch(g, longitude=15, latitude=37, radius=200, unit="km", sort="ASC") == ["Catania", "Palermo"]
    box = r.geosearch(g, longitude=15, latitude=37, width=400, height=400, unit="km", sort="ASC", withdist=True)
    assert [m for m, _ in box] == ["Catania", "Palermo", "edge2", "edge1"] and box[0][1] == 56.4413
    assert r.geosearch(g, member="Palermo", radius=200, unit="km", count=1, any=True)      # ANY: 가까운 순 보장 없음
    near = key("near")
    assert r.geosearchstore(near, g, longitude=15, latitude=37, radius=200, unit="km", storedist=True) == 2
    member, dist = r.zrange(near, 0, -1, withscores=True)[0]
    assert member == "Catania" and abs(dist - 56.4413) < 1e-3                             # STOREDIST: 점수가 거리(전체 정밀도)
    assert r.zrem(g, "edge1") == 1                                       # 삭제는 zset 명령으로


def test_bloom_filter_scaling_and_false_positives(r, key):
    b = key("bf")
    assert r.bf().reserve(b, 0.01, 1000)
    assert r.type(b) == "MBbloom--"                                      # 모듈 타입 이름
    assert r.bf().add(b, "a") == 1 and r.bf().add(b, "a") == 0            # 이미 있으면 0
    assert r.bf().madd(b, "b", "c") == [1, 1] and r.bf().mexists(b, "a", "zz") == [1, 0]
    info = r.bf().info(b)
    assert info.capacity == 1000 and info.filterNum == 1 and info.insertedNum == 3 and info.expansionRate == 2
    assert 9 * 1000 / 8 < info.size < 12 * 1000 / 8 * 2                 # 1% 오류율 ≈ 9.6 bits/item
    r.bf().insert(b, [f"m{i}" for i in range(3000)])
    info = r.bf().info(b)
    assert info.filterNum >= 2                                           # 용량을 넘으면 sub-filter 를 쌓는다(expansion 2)
    assert 2950 <= info.insertedNum < 3003 and r.bf().card(b) == info.insertedNum   # 거짓 양성으로 "이미 있음" 판정된 항목은 세지 않는다
    assert all(r.bf().mexists(b, *(f"m{i}" for i in range(3000))))       # 거짓 음성은 없다
    fp = sum(r.bf().mexists(b, *(f"x{i}" for i in range(10_000))))
    assert fp < 10_000 * 0.03                                            # 거짓 양성은 오류율 근처 (쌓이면 누적)
    ns = key("ns")
    r.bf().create(ns, 0.01, 10, noScale=True)
    res = r.bf().insert(ns, [f"n{i}" for i in range(100)])               # NONSCALING 은 가득 차면 항목별 오류로 멈춘다
    assert res[:10] == [True] * 10 and isinstance(res[10], redis.ResponseError) and len(res) == 11
    with pytest.raises(redis.ResponseError, match="full"):
        r.bf().add(ns, "more")
    assert r.bf().add(key("auto"), "x") == 1                              # 예약 없이도 기본값(0.01/100) 으로 생성


def test_cuckoo_filter_supports_delete_and_count(r, key):
    c = key("cf")
    assert r.cf().reserve(c, 1000)
    assert r.cf().add(c, "a") == 1 and r.cf().add(c, "a") == 1            # 중복 삽입도 1 (두 번 들어감)
    assert r.cf().count(c, "a") == 2 and r.cf().addnx(c, "a") == 0        # ADDNX 는 있으면 안 넣음
    assert r.cf().delete(c, "a") == 1 and r.cf().count(c, "a") == 1 and r.cf().exists(c, "a") == 1
    assert r.cf().delete(c, "a") == 1 and r.cf().exists(c, "a") == 0
    assert r.cf().delete(c, "never") == 0                                 # 없는 항목 삭제는 0 (있는 척하면 다른 항목이 망가질 수 있다)
    r.cf().insert(c, [f"m{i}" for i in range(500)])
    assert all(r.cf().mexists(c, *(f"m{i}" for i in range(500))))
    fp = sum(r.cf().mexists(c, *(f"x{i}" for i in range(10_000))))
    assert fp < 10_000 * 0.05                                            # bucketsize 2 기본 → 약 1.5~3%


def test_count_min_sketch_never_underestimates(r, key):
    c = key("cms")
    assert r.cms().initbyprob(c, 0.001, 0.002)
    info = r.cms().info(c)
    assert info.width == 2000 and info.depth == 9                        # width = 2/error, depth = ln(1/prob)
    assert r.cms().incrby(c, ["a", "b"], [100, 50]) == [100, 50]
    assert r.cms().query(c, "a", "b", "zz") == [100, 50, 0]
    assert r.cms().info(c).count == 150
    rnd = random.Random(3)
    items = [f"i{rnd.randrange(5000)}" for _ in range(50_000)]
    exact = {}
    for it in items:
        exact[it] = exact.get(it, 0) + 1
    r.cms().incrby(c, items, [1] * len(items))
    est = r.cms().query(c, *exact)
    assert all(e >= t for e, t in zip(est, exact.values()))             # 과대추정만, 과소추정은 없다
    assert max(e - t for e, t in zip(est, exact.values())) <= 0.001 * (50_150) * 5   # 오차 ≈ error × 총합
    d = key("dim")
    assert r.cms().initbydim(d, 2000, 9) and r.cms().merge(d, 1, [c], weights=[2])
    assert r.cms().query(d, "a") == [200]


def test_topk_returns_evicted_items(r, key):
    t = key("topk")
    assert r.topk().reserve(t, 3, 8, 7, 0.9)                              # k, width, depth, decay
    assert r.topk().add(t, "a", "b", "c") == [None, None, None]
    assert r.topk().incrby(t, ["a"], [10]) == [None]
    assert r.topk().add(t, "d", "d")[-1] == "c" or "c" not in r.topk().list(t)   # 밀려난 항목이 반환된다
    assert r.topk().query(t, "a", "zz") == [1, 0]
    assert r.topk().list(t)[0] == "a"                                     # TOPK.COUNT 는 deprecated(2.4) → LIST WITHCOUNT
    lst = r.topk().list(t, withcount=True)
    assert lst[0] == "a" and lst[1] == 11                                 # [item, count, ...]


def test_tdigest_quantiles(r, key):
    t = key("td")
    assert r.tdigest().create(t, 100)
    assert r.tdigest().info(t).compression == 100
    assert r.tdigest().min(t) != r.tdigest().min(t)                       # 비면 nan
    vals = list(range(1, 10_001))
    random.Random(1).shuffle(vals)
    assert r.tdigest().add(t, vals)
    assert r.tdigest().min(t) == 1 and r.tdigest().max(t) == 10_000       # 극값은 정확
    q50, q99 = r.tdigest().quantile(t, 0.5, 0.99)
    assert abs(q50 - 5000) < 50 and abs(q99 - 9900) < 20                 # 꼬리에서 더 정확
    assert abs(r.tdigest().cdf(t, 2500)[0] - 0.25) < 0.01
    assert abs(r.tdigest().rank(t, 2500)[0] - 2500) < 100
    assert abs(r.tdigest().byrank(t, 0)[0] - 1) < 1
    assert abs(r.tdigest().trimmed_mean(t, 0.1, 0.9) - 5000) < 50
    with pytest.raises(redis.ResponseError):
        r.tdigest().add(key("nocreate"), [1])                             # TDIGEST.ADD 는 키를 만들지 않는다
    m, t2 = key("merge"), key("t2")
    r.tdigest().create(t2)
    r.tdigest().add(t2, [20_000] * 100)
    assert r.tdigest().merge(m, 2, t, t2)
    assert r.tdigest().max(m) == 20_000 and r.tdigest().info(m).merged_weight + r.tdigest().info(m).unmerged_weight == 10_100
