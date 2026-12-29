"""notes/02-collections.md 의 증거: Hash/List/Set/Sorted Set 의 명령과 인코딩 전환, 필드/멤버 만료, 블로킹 pop, 집합 연산, SCAN 계열."""
import threading
import time

import pytest
import redis
from redis.commands.core import SetDataPersistOptions

from conftest import fresh, unique


def test_encoding_thresholds_from_config(r):
    cfg = r.config_get("*max*")
    assert cfg["hash-max-listpack-entries"] == "512" and cfg["hash-max-listpack-value"] == "64"   # 8.x 는 512 (문서의 128 은 옛 값)
    assert cfg["set-max-intset-entries"] == "512" and cfg["set-max-listpack-entries"] == "128"
    assert cfg["zset-max-listpack-entries"] == "128" and cfg["zset-max-listpack-value"] == "64"
    assert cfg["list-max-listpack-size"] == "-2"                     # 노드 하나 8 KiB 까지 listpack, 넘으면 quicklist(노드 연결)
    assert cfg["hash-max-ziplist-entries"] == "512"                 # 옛 이름(ziplist) 은 alias


def test_hash_basics_and_encoding(r, key, restore_config):
    h = key("h")
    assert r.hset(h, mapping={"name": "redis", "ver": "8"}) == 2
    assert r.hset(h, "ver", "8.12") == 0                             # 덮어쓰기는 새 필드 0
    assert r.hget(h, "name") == "redis" and r.hmget(h, "name", "nope") == ["redis", None]
    assert r.hgetall(unique("none")) == {} and r.hlen(h) == 2
    assert r.hsetnx(h, "name", "x") == 0                            # redis-py 8 은 int (bool 아님)
    assert r.hincrby(h, "n", 5) == 5 and r.hincrbyfloat(h, "n", 0.5) == 5.5
    assert sorted(r.hkeys(h)) == ["n", "name", "ver"]
    assert r.object("encoding", h) == "listpack"                     # 작은 해시: 필드/값을 한 바이트열에 연속 저장
    r.hset(h, "big", "x" * 65)                                       # 값 하나가 64 바이트를 넘으면
    assert r.object("encoding", h) == "hashtable"
    r.hdel(h, "big")
    assert r.object("encoding", h) == "hashtable"                    # 전환은 한 방향(되돌아가지 않음)
    # 같은 100 필드를 listpack 과 hashtable 로 만들면 메모리 차이가 3~4배
    small, big = key("lp"), key("ht")
    r.hset(small, mapping={f"f{i}": f"v{i}" for i in range(100)})
    restore_config("hash-max-listpack-entries")
    r.config_set("hash-max-listpack-entries", 0)
    r.hset(big, mapping={f"f{i}": f"v{i}" for i in range(100)})
    assert r.object("encoding", small) == "listpack" and r.object("encoding", big) == "hashtable"
    assert r.memory_usage(big) > 3 * r.memory_usage(small)
    assert r.hgetall(small) == r.hgetall(big)                        # 인코딩은 보이지 않는다


def test_hash_field_expiration(r, key):
    """7.4+ 필드 단위 TTL. 8.0 HSETEX/HGETEX/HGETDEL. TTL 이 붙은 listpack 해시는 listpackex 인코딩."""
    h = key("hx")
    r.hset(h, mapping={"a": "1", "b": "2", "c": "3"})
    assert r.hexpire(h, 100, "a", "zz") == [1, -2]                   # 1 설정됨, -2 필드 없음
    assert r.hexpire(h, 50, "a", nx=True) == [0]                     # 조건 불충족 0
    assert r.hexpire(h, 200, "a", gt=True) == [1]
    assert r.object("encoding", h) == "listpackex"
    ttl = r.httl(h, "a", "b", "zz")
    assert 190 < ttl[0] <= 200 and ttl[1] == -1 and ttl[2] == -2
    assert r.hpersist(h, "a") == [1] and r.httl(h, "a") == [-1]
    assert r.hexpire(h, 0, "c") == [2] and r.hget(h, "c") is None   # TTL 0 = 즉시 삭제 (2)
    # HSETEX: 값 + TTL 을 한 번에, FNX/FXX 는 전부-아니면-전무
    assert r.hsetex(h, "d", "4", ex=100) == 1
    assert r.execute_command("HSETEX", h, "FNX", "EX", 100, "FIELDS", 2, "d", "x", "e", "y") == 0   # d 가 있어서 전체 실패
    assert r.hget(h, "e") is None
    assert r.execute_command("HSETEX", h, "FXX", "KEEPTTL", "FIELDS", 1, "d", "4b") == 1 and r.httl(h, "d")[0] > 0
    r.hset(h, "d", "plain")
    assert r.httl(h, "d") == [-1]                                    # HSET 으로 덮어쓰면 필드 TTL 이 사라진다
    assert r.execute_command("HGETEX", h, "PX", 300, "FIELDS", 1, "a") == ["1"]
    assert r.hgetdel(h, "b") == ["2"] and r.hexists(h, "b") is False
    time.sleep(0.5)
    assert r.hget(h, "a") is None and r.hexists(h, "a") is False     # 만료된 필드는 바로 안 보인다
    # 필드가 전부 만료되면 키 자체가 사라진다
    r.hsetex(h, "only", "1", px=200)
    r.hdel(h, "d")
    assert r.hlen(h) == 1
    time.sleep(0.5)
    assert not r.exists(h)


def test_list_ops_and_blocking_pop(r, key):
    l = key("l")
    assert r.rpush(l, "b", "c") == 2 and r.lpush(l, "a") == 3
    assert r.lrange(l, 0, -1) == ["a", "b", "c"] and r.lindex(l, -1) == "c" and r.llen(l) == 3
    assert r.lpos(l, "c") == 2 and r.lpos(l, "zz") is None
    assert r.linsert(l, "BEFORE", "b", "ab") == 4
    assert r.lset(l, 0, "A") and r.lrange(l, 0, 1) == ["A", "ab"]
    assert r.ltrim(l, 1, -1) and r.lrange(l, 0, -1) == ["ab", "b", "c"]
    assert r.lpop(l, 2) == ["ab", "b"] and r.rpop(l) == "c" and r.lpop(l) is None
    assert not r.exists(l)                                           # 비면 키도 사라진다
    assert r.object("encoding", l) is None
    r.rpush(l, *range(300))
    assert r.object("encoding", l) == "listpack"                     # 300 개여도 8 KiB 안이면 listpack 하나
    r.rpush(l, *["x" * 100] * 100)
    assert r.object("encoding", l) == "quicklist"                    # 노드가 커지면 listpack 들의 연결 리스트
    # BLPOP: 비어 있으면 다른 클라이언트가 push 할 때까지 기다린다. 응답은 (키, 값)
    q = key("q")
    assert r.blpop(q, timeout=0.3) is None                           # 타임아웃이면 nil
    got = {}

    def waiter():
        c = fresh()
        got["v"] = c.blpop(q, timeout=5)
        c.close()

    t = threading.Thread(target=waiter)
    t.start()
    time.sleep(0.2)
    assert r.client_list()[0] is not None
    r.rpush(q, "job1")
    t.join()
    assert got["v"] == (q, "job1")
    # LMOVE(원자적 큐 이동) 와 8.10 LMOVEM(여러 개). OBO 는 하나씩 옮겨 뒤집히고 BULK 는 순서 유지
    src, dst = key("src"), key("dst")
    r.rpush(src, 1, 2, 3, 4)
    assert r.lmove(src, dst, "LEFT", "RIGHT") == "1"
    assert r.execute_command("LMOVEM", src, dst, "LEFT", "LEFT", "COUNT", 2, "OBO") == ["3", "2"]
    assert r.lrange(dst, 0, -1) == ["3", "2", "1"]
    assert r.execute_command("LMOVEM", src, dst, "LEFT", "RIGHT", "EXACTLY", 5, "BULK") is None   # 부족하면 아무것도 안 옮김
    assert r.lrange(src, 0, -1) == ["4"]


def test_set_ops_encoding_and_member_expiration(r, key):
    s, s2 = key("s"), key("s2")
    assert r.sadd(s, 1, 2, 3) == 3 and r.sadd(s, 3) == 0
    assert r.object("encoding", s) == "intset"                       # 정수만이면 정렬된 정수 배열
    r.sadd(s, "a")
    assert r.object("encoding", s) == "listpack"                     # 문자열 섞이면 listpack(≤128)
    r.sadd(s2, *range(600))
    assert r.object("encoding", s2) == "hashtable"                   # 512 개를 넘으면 hashtable
    assert r.sismember(s, "a") and r.smismember(s, "a", "zz") == [True, False]
    assert r.scard(s) == 4 and r.srem(s, "a") == 1
    assert r.sinter(s, s2) == {"1", "2", "3"} and r.sdiff(s2, s) == {str(i) for i in range(600) if i not in (1, 2, 3)}
    assert r.sintercard(2, [s, s2]) == 3 and r.sintercard(2, [s, s2], limit=2) == 2
    assert r.sunioncard(2, [s, s2]) == 600 and r.sdiffcard(2, [s, s2]) == 0   # 8.10: 결과를 만들지 않고 개수만
    assert r.sunionstore(key("u"), s, s2) == 600
    assert r.srandmember(s) in {"1", "2", "3"} and len(r.srandmember(s, 10)) == 3   # 양수 count 는 중복 없이 최대 cardinality
    assert len(r.srandmember(s, -10)) == 10                           # 음수는 중복 허용 정확히 10
    assert r.spop(s) in {"1", "2", "3"} and r.scard(s) == 2
    assert r.smove(s2, s, "100") is True and r.sismember(s, "100")
    # 8.12 멤버 만료: SEXPIRE / SADDEX / STTL / SPERSIST. 만료 멤버는 SMEMBERS 에서 바로 빠진다
    m = key("sx")
    r.sadd(m, "a", "b")
    assert r.sexpire(m, 100, "a", "zz") == [1, -2]
    assert r.object("encoding", m) == "listpackex"
    assert r.sttl(m, "a", "b") == [100, -1] or r.sttl(m, "a", "b")[0] in (99, 100)
    assert r.spersist(m, "a") == [1]
    assert r.saddex(m, "c", "d", px=200) == 1                        # 추가하며 TTL
    assert r.saddex(m, "a", "zz", ex=10, data_persist_option=SetDataPersistOptions.MNX) == 0   # a 가 있어서 전체 실패
    assert not r.sismember(m, "zz")
    assert r.sadd(m, "c") == 0 and r.sttl(m, "c")[0] >= 0           # SADD 는 기존 멤버의 TTL 을 건드리지 않는다
    time.sleep(0.5)
    assert r.smembers(m) == {"a", "b"} and not r.sismember(m, "c")


def test_sorted_set_ops_and_encoding(r, key):
    z = key("z")
    assert r.zadd(z, {"a": 1, "b": 1, "c": 0}) == 3
    assert r.zrange(z, 0, -1) == ["c", "a", "b"]                     # 같은 점수는 멤버의 바이트 순
    assert r.zadd(z, {"a": 5}, nx=True) == 0 and r.zscore(z, "a") == 1      # NX: 기존 멤버는 안 바꿈
    assert r.zadd(z, {"a": 5, "new": 9}, xx=True) == 0 and r.zscore(z, "a") == 5 and r.zscore(z, "new") is None
    assert r.zadd(z, {"a": 3}, gt=True, ch=True) == 0 and r.zadd(z, {"a": 7}, gt=True, ch=True) == 1   # CH: 바뀐 개수
    assert r.zadd(z, {"a": 1}, incr=True) == 8.0                    # INCR = ZINCRBY
    assert r.zrank(z, "a") == 2 and r.zrevrank(z, "a") == 0
    assert r.zrank(z, "a", withscore=True) == [2, 8.0]
    assert r.zrange(z, 0, 1, desc=True) == ["a", "b"]
    assert r.zrange(z, "(0", "1", byscore=True) == ["a", "b"] or r.zrange(z, "(0", "1", byscore=True) == ["b"]
    assert r.zrangebyscore(z, 0, 1, start=0, num=2) == ["c", "b"]   # LIMIT offset count
    assert r.zcount(z, "-inf", "+inf") == 3 and r.zcard(z) == 3
    assert r.zrangestore(key("zs"), z, 0, 1) == 2
    assert r.zpopmin(z) == [("c", 0.0)] and r.zpopmax(z) == [("a", 8.0)]
    assert r.zadd(z, {"x": 2**53, "y": 2**53 + 1}) == 2
    assert r.zscore(z, "y") == float(2**53)                          # double 이라 2^53 넘는 정수는 정밀도 상실
    # 인코딩: 128 개까지 listpack, 넘으면 8.12 의 B+tree
    big = key("zb")
    r.zadd(big, {f"m{i}": i for i in range(128)})
    assert r.object("encoding", big) == "listpack"
    r.zadd(big, {"m128": 128})
    assert r.object("encoding", big) == "btree"
    # 집합 연산(가중치/집계) 과 8.8 COUNT 집계, 8.12 ZMOVE
    a, b2 = key("za"), key("zb2")
    r.zadd(a, {"p": 1, "q": 2})
    r.zadd(b2, {"q": 10, "r": 3})
    assert r.zunion([a, b2], withscores=True) == [("p", 1.0), ("r", 3.0), ("q", 12.0)]      # 기본 SUM
    assert r.zinter([a, b2], aggregate="MAX", withscores=True) == [("q", 10.0)]
    assert r.zunion({a: 1, b2: 0.5}, withscores=True)[-1] == ("q", 7.0)                    # 가중치
    assert r.execute_command("ZUNION", 2, a, b2, "AGGREGATE", "COUNT", "WITHSCORES")[-1] == ["q", 2.0]   # 몇 개 셋에 있나
    assert r.zmove(a, b2, min=True) == [["p", 1.0]]                 # 원자적으로 옮김 (점수 유지)
    assert r.zmove(b2, a, byscore=("-inf", "(5"), count=10) == [["p", 1.0], ["r", 3.0]]
    assert r.zmove(a, b2, max=True) == [["r", 3.0]] and r.zrange(a, 0, -1) == ["p", "q"]
    assert r.zmove(key("none"), a, min=True) is None
    # BZPOPMIN 도 리스트처럼 블로킹
    assert r.bzpopmin(key("empty"), timeout=0.2) is None


def test_scan_family_small_collections_return_all_at_once(r, key):
    h, s, z = key("h"), key("s"), key("z")
    r.hset(h, mapping={f"f{i}": i for i in range(50)})
    r.sadd(s, *range(50))
    r.zadd(z, {f"m{i}": i for i in range(50)})
    # listpack/intset 처럼 작은 인코딩은 COUNT 와 무관하게 한 번에 전부 돌려주고 커서가 0 이다
    cursor, items = r.hscan(h, 0, count=5)
    assert cursor == 0 and len(items) == 50
    cursor, items = r.sscan(s, 0, count=5)
    assert cursor == 0 and len(items) == 50
    cursor, items = r.zscan(z, 0, count=5)
    assert cursor == 0 and len(items) == 50 and items[0] == ("m0", 0.0)
    # 큰 hashtable 은 나눠서 온다
    big = key("bigh")
    r.hset(big, mapping={f"f{i}": "x" * 70 for i in range(300)})   # 값 > 64 → hashtable
    assert r.object("encoding", big) == "hashtable"
    cursor, items = r.hscan(big, 0, count=10)
    assert cursor != 0 and 0 < len(items) < 300
    assert len(dict(r.hscan_iter(big, count=50))) == 300
    assert r.hrandfield(big) in dict(r.hscan_iter(big))
    assert len(r.hrandfield(big, 3, withvalues=True)) == 6          # [f, v, f, v, f, v]
    cursor, names = r.hscan(big, 0, count=10, no_values=True)
    assert all(isinstance(n, str) for n in names)
