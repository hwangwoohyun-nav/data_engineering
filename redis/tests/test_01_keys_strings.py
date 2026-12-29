"""notes/01-keys-strings.md 의 증거: SET 옵션/조건부 SET, 문자열 인코딩, INCR 계열과 INCREX, SCAN vs KEYS, DEL vs UNLINK, GETEX/GETDEL/DELEX/MSETEX, 키 메타 명령."""
import time

import pytest
import redis

from conftest import fresh, unique


def test_set_options_nx_xx_get_ttl(r, key):
    k = key("s")
    assert r.set(k, "v1") is True
    assert r.set(k, "v2", nx=True) is None                 # 있으면 NX 실패 → nil
    assert r.set(unique("nope"), "x", xx=True) is None     # 없으면 XX 실패 (키 안 생김)
    assert r.set(k, "v3", get=True) == "v1"                # GET: 옛 값 돌려주며 덮어씀
    assert r.set(k, "v4", ex=100) is True and 95 < r.ttl(k) <= 100
    assert r.set(k, "v5") is True and r.ttl(k) == -1       # 평범한 SET 은 TTL 을 버린다
    r.set(k, "v6", ex=100)
    assert r.set(k, "v7", keepttl=True) is True and r.ttl(k) > 0   # KEEPTTL 로 유지
    assert r.ttl(unique("nope")) == -2                     # 없는 키 -2, TTL 없는 키 -1
    with pytest.raises(redis.ResponseError, match="syntax error"):
        r.execute_command("SET", k, "v", "NX", "XX")       # 조건 옵션은 서로 배타


def test_compare_and_set_ifeq_ifne_digest(r, key):
    """8.4: SET … IFEQ/IFNE(값 비교), IFDEQ/IFDNE(DIGEST 해시 비교). 락 토큰 검증 같은 CAS 를 Lua 없이 한다."""
    k = key("cas")
    assert r.execute_command("SET", k, "v1", "IFEQ", "zzz") is None   # 없는 키 + IFEQ → 만들지 않음
    assert not r.exists(k)
    assert r.execute_command("SET", k, "v1", "IFNE", "zzz") is True   # IFNE 는 없는 키도 만든다 (redis-py 가 OK → True)
    assert r.execute_command("SET", k, "v2", "IFEQ", "v1") is True
    assert r.execute_command("SET", k, "v3", "IFEQ", "v1") is None    # 이미 v2 → 실패
    assert r.get(k) == "v2"
    d = r.execute_command("DIGEST", k)
    assert len(d) == 16 and int(d, 16)                                 # XXH3 64비트 16진수
    assert r.execute_command("SET", k, "v3", "IFDEQ", d) is True
    assert r.execute_command("DIGEST", k) != d
    # DELEX: 값이 같을 때만 지운다 (잠금 해제 스크립트 대체)
    assert r.execute_command("DELEX", k, "IFEQ", "nope") == 0
    assert r.execute_command("DELEX", k, "IFEQ", "v3") == 1 and not r.exists(k)


def test_string_encodings(r, key):
    k = key("enc")
    r.set(k, "12345")
    assert r.object("encoding", k) == "int"                # 64비트 정수로 표현되면 int
    # 문서의 "44 바이트까지 embstr" 는 옛 값. 8.x 는 키 이름까지 객체에 박으므로 키 길이 + 값 길이 <= 41 일 때 embstr (64 바이트 할당 한 칸)
    r.set(k, "a" * (41 - len(k)))
    assert r.object("encoding", k) == "embstr"             # 객체와 같은 할당에 박힘(불변)
    r.set(k, "a" * (42 - len(k)))
    assert r.object("encoding", k) == "raw"
    short = "k"
    r.set(short, "a" * 40)
    assert r.object("encoding", short) == "embstr"
    r.set(short, "a" * 41)
    assert r.object("encoding", short) == "raw"
    r.delete(short)
    r.set(k, "abc")
    assert r.object("encoding", k) == "embstr"
    r.append(k, "d")                                        # embstr 은 수정 불가 → 수정하면 raw 로 바뀐다
    assert r.object("encoding", k) == "raw" and r.get(k) == "abcd"
    r.set(k, "7")
    r.incr(k)
    assert r.object("encoding", k) == "int" and r.get(k) == "8"
    # 옛 Redis 는 0~9999 를 공유 정수 객체(refcount 2147483647) 로 썼지만, 8.x 는 키 이름을 값 객체에 박으므로 공유하지 않는다
    assert r.object("refcount", k) == 1
    r.set(k, "100000")
    assert r.object("refcount", k) == 1


def test_incr_family_is_atomic_and_typed(r, key):
    k = key("ctr")
    assert r.incr(k) == 1                                  # 없는 키는 0 에서 시작
    assert r.incrby(k, 10) == 11 and r.decr(k) == 10
    r.expire(k, 100)
    r.incr(k)
    assert r.ttl(k) > 0                                     # INCR 은 TTL 을 보존한다 (SET 과 다름)
    r.set(k, "abc")
    with pytest.raises(redis.ResponseError, match="not an integer"):
        r.incr(k)
    r.set(k, str(2**63 - 1))
    with pytest.raises(redis.ResponseError, match="overflow"):
        r.incr(k)
    r.set(k, "1.5")
    assert r.incrbyfloat(k, 1) == 2.5                       # 문자열 "2.5" 로 저장(float 는 int 인코딩 안 됨)
    assert r.object("encoding", k) in ("embstr", "raw")
    with pytest.raises(redis.ResponseError, match="not an integer"):
        r.incr(k)                                           # "2.5" 는 정수가 아니다
    # 여러 연결이 동시에 INCR 해도 단일 스레드라 잃어버리는 증가가 없다
    c = key("race")
    clients = [fresh() for _ in range(4)]
    for i in range(100):
        clients[i % 4].incr(c)
    for cl in clients:
        cl.close()
    assert r.get(c) == "100"


def test_increx_window_counter(r, key):
    """8.8: INCR + 범위 + 만료를 한 명령으로. [새 값, 실제 적용된 증분] 두 개를 돌려준다."""
    k = key("rl")
    assert r.execute_command("INCREX", k, "BYINT", 1, "UBOUND", 3, "EX", 60, "ENX") == [1, 1]
    r.execute_command("INCREX", k, "BYINT", 1, "UBOUND", 3, "EX", 60, "ENX")
    assert r.execute_command("INCREX", k, "BYINT", 1, "UBOUND", 3, "EX", 60, "ENX") == [3, 1]
    assert r.execute_command("INCREX", k, "BYINT", 1, "UBOUND", 3, "EX", 60, "ENX") == [3, 0]   # 한도: 건너뛰고 증분 0
    assert r.execute_command("INCREX", k, "BYINT", 5, "UBOUND", 3, "SATURATE") == [3, 0]
    r.set(k, "1")
    assert r.execute_command("INCREX", k, "BYINT", 5, "UBOUND", 3, "SATURATE") == [3, 2]       # 포화: 한도까지만
    r.set(k, "1", ex=500)
    r.execute_command("INCREX", k, "EX", 10, "ENX")
    assert r.ttl(k) > 400                                   # ENX: TTL 이 이미 있으면 안 바꾼다 (윈도우 연장 방지)
    assert r.execute_command("INCREX", k, "BYFLOAT", 0.5) == [2.5, 0.5]   # BYFLOAT 는 RESP3 double 로 와서 float


def test_scan_vs_keys(r, key):
    prefix = unique("scan")
    names = [f"{prefix}:{i}" for i in range(500)]
    others = [f"{prefix}-other:{i}" for i in range(500)]              # MATCH 에 안 걸리는 키
    pipe = r.pipeline(transaction=False)
    for n in names + others:
        pipe.set(n, 1)
    pipe.execute()
    try:
        # KEYS 는 한 번에 전부 (블로킹, 운영 금지). SCAN 은 커서로 나눠 받고 전체를 최소 1번씩 돌려준다 (중복 가능)
        assert set(r.keys(f"{prefix}:*")) == set(names)
        seen, calls, cursor = [], 0, 0
        while True:
            cursor, batch = r.scan(cursor, match=f"{prefix}:*", count=100)
            seen += batch
            calls += 1
            if cursor == 0:
                break
        assert set(seen) == set(names) and calls > 1
        # COUNT 는 힌트일 뿐이고 MATCH 는 가져온 뒤에 거른다: 다른 키가 많으면 한 번의 응답이 비어도 끝이 아니다
        sizes, cursor = [], 0
        while True:
            cursor, batch = r.scan(cursor, match=f"{prefix}:*", count=10)
            sizes.append(len(batch))
            if cursor == 0:
                break
        assert any(s < 10 for s in sizes) and sum(sizes) >= 500, sizes       # 응답 크기는 10 이 아니다 (걸러진 뒤라 더 적다)
        # TYPE 필터
        h = key("hash")
        r.hset(h, "f", "v")
        assert h in list(r.scan_iter(match=f"{h}", _type="hash"))
        assert h not in list(r.scan_iter(match=f"{h}", _type="string"))
        # 키 공간이 바뀌는 동안 SCAN 해도 처음부터 끝까지 있던 키는 반드시 나온다
        cursor, got = 0, []
        while True:
            cursor, batch = r.scan(cursor, match=f"{prefix}:*", count=50)
            got += batch
            r.set(f"{prefix}:new:{cursor}", 1)
            if cursor == 0:
                break
        assert set(names) <= set(got)
    finally:
        r.delete(*r.keys(f"{prefix}*"))


def test_del_vs_unlink_big_key(r, key):
    """DEL 은 메인 스레드에서 해제, UNLINK 는 키만 떼고 해제는 백그라운드 스레드. 큰 키일수록 차이가 난다."""
    members = [str(i) for i in range(400_000)]
    a, b = key("big-del"), key("big-unlink")
    r.sadd(a, *members)
    r.sadd(b, *members)
    freed_before = r.info("memory")["lazyfreed_objects"]
    t0 = time.perf_counter()
    assert r.delete(a) == 1
    t_del = time.perf_counter() - t0
    t0 = time.perf_counter()
    assert r.unlink(b) == 1
    t_unlink = time.perf_counter() - t0
    assert t_unlink < t_del, (t_del, t_unlink)
    time.sleep(0.5)                                         # 해제는 백그라운드 스레드에서 끝난 뒤 센다
    assert r.info("memory")["lazyfreed_objects"] >= freed_before + 1   # 백그라운드에서 해제된 객체 수
    # 작은 키는 UNLINK 도 그냥 메인 스레드에서 지운다 (lazyfree 는 해제 비용이 64 이상일 때만)
    s = key("small")
    r.set(s, "x")
    n = r.info("memory")["lazyfreed_objects"]
    r.unlink(s)
    time.sleep(0.2)
    assert r.info("memory")["lazyfreed_objects"] == n


def test_getex_getdel_msetex(r, key):
    k = key("gx")
    r.set(k, "v")
    assert r.getex(k, ex=100) == "v" and r.ttl(k) > 0      # 읽으면서 TTL 설정
    assert r.getex(k, persist=True) == "v" and r.ttl(k) == -1
    assert r.getdel(k) == "v" and not r.exists(k)           # 읽고 지움 (원자적)
    assert r.getdel(k) is None
    # 8.4 MSETEX: 여러 키 + 공통 만료 + NX/XX 가 전부-아니면-전무
    a, b = key("m1"), key("m2")
    assert r.execute_command("MSETEX", 2, a, "1", b, "2", "EX", 60) == 1
    assert r.mget(a, b) == ["1", "2"] and r.ttl(a) > 0
    assert r.execute_command("MSETEX", 2, a, "9", unique("m3"), "9", "NX") == 0   # 하나라도 있으면 NX 전체 실패
    assert r.get(a) == "1"
    assert r.execute_command("MSETEX", 2, a, "x", b, "y", "XX", "KEEPTTL") == 1
    assert r.ttl(b) > 0
    # MSET 은 조건 없이 원자적으로 전부 덮어쓴다
    r.mset({a: "p", b: "q"})
    assert r.mget(a, b, unique("none")) == ["p", "q", None]


def test_substring_ops_and_strlen(r, rb, key):
    k = key("sub")
    r.set(k, "Hello")
    assert r.append(k, " World") == 11                      # 새 길이
    assert r.getrange(k, 0, 4) == "Hello" and r.getrange(k, -5, -1) == "World"
    assert r.setrange(k, 6, "Redis") == 11 and r.get(k) == "Hello Redis"
    assert r.setrange(k, 13, "!") == 14                     # 길이 너머는 \x00 으로 채운다
    assert rb.get(k) == b"Hello Redis\x00\x00!"
    assert r.strlen(k) == 14 and r.strlen(unique("none")) == 0
    assert r.execute_command("LCS", k, k) == "Hello Redis\x00\x00!"   # 최장 공통 부분열 (자기 자신)


def test_key_metadata_rename_copy_type(r, key):
    k, k2 = key("meta"), key("meta2")
    r.set(k, "v", ex=100)
    assert r.exists(k, k, unique("none")) == 2              # EXISTS 는 같은 키를 두 번 센다
    assert r.type(k) == "string"
    r.rename(k, k2)                                         # RENAME 은 TTL 을 가져가고 대상이 있으면 덮어쓴다
    assert not r.exists(k) and r.ttl(k2) > 0
    r.set(k, "other")
    assert r.renamenx(k2, k) is False                       # 대상이 있으면 실패
    assert r.copy(k2, k) is False and r.copy(k2, k, replace=True) is True and r.get(k) == "v"
    with pytest.raises(redis.ResponseError, match="no such key"):
        r.rename(unique("none"), k)
    # OBJECT IDLETIME 은 마지막 접근 뒤 초 (LRU 시계, 07장). 접근하면 0 으로
    time.sleep(1.1)
    assert r.object("idletime", k2) >= 1
    r.get(k2)
    assert r.object("idletime", k2) == 0
    assert 40 <= r.memory_usage(k2) <= 120                  # 짧은 문자열 하나의 메모리 (키 + 객체 + dict 엔트리)
    # 타입이 다른 키에 문자열 명령 → WRONGTYPE. SET 은 타입과 무관하게 덮어쓴다
    h = key("h")
    r.hset(h, "f", "v")
    with pytest.raises(redis.ResponseError, match="WRONGTYPE"):
        r.get(h)
    assert r.set(h, "now-a-string") is True and r.type(h) == "string"
    assert r.delete(h, unique("none")) == 1                 # 있던 키 수만
