"""notes/06-pubsub-notifications-tracking.md 의 증거: Pub/Sub 전달 의미론(fire-and-forget, RESP2 구독 모드 제한, sharded),
출력 버퍼 한도로 느린 구독자 끊기, keyspace/subkey notification 과 expired 타이밍, CLIENT TRACKING 모드와 redis-py CacheConfig."""
import time

import pytest
import redis
from redis.cache import CacheConfig

from conftest import fresh, unique


def drain(p, n=10, timeout=0.2):
    out = []
    for _ in range(n):
        m = p.get_message(timeout=timeout)
        if m is None:
            break
        out.append(m)
    return out


def await_subscribed(p, n=None):
    """구독 확인 메시지를 기다려 전부 소비한다. redis-py 는 첫 get_message 가 구독 확인 전엔 기다리지 않고,
    연결 시 on_connect 가 SUBSCRIBE 를 한 번 더 보내 확인이 2 개 올 수도 있어 개수를 세지 않는다."""
    deadline = time.time() + 2
    while not p.subscribed and time.time() < deadline:
        p.get_message(timeout=0.2)
    assert p.subscribed, "subscribe 확인이 오지 않음"
    drain(p, n=10, timeout=0.2)


def subscribed(client, *channels, patterns=(), shards=()):
    p = client.pubsub()
    p.owner = client            # 클라이언트가 GC 되면 풀이 닫혀 pubsub 연결이 끊기고, redis-py 가 조용히 재접속·재구독한다
    if channels:
        p.subscribe(*channels)
    if patterns:
        p.psubscribe(*patterns)
    if shards:
        p.ssubscribe(*shards)
    await_subscribed(p)
    return p


def test_pubsub_is_fire_and_forget(r, key):
    ch = unique("ch")
    assert r.publish(ch, "nobody") == 0                                   # 구독자 없으면 0 — 메시지는 사라진다
    p = subscribed(r, ch, patterns=[ch[:-2] + "*"])
    assert r.publish(ch, "hi") == 2                                       # 반환값 = 전달된 구독(채널+패턴) 수
    msgs = drain(p)
    assert [(m["type"], m["pattern"], m["channel"], m["data"]) for m in msgs] == [
        ("message", None, ch, "hi"), ("pmessage", ch[:-2] + "*", ch, "hi")]   # 채널과 패턴 둘 다 맞으면 두 번 받는다
    assert r.pubsub_numsub(ch) == [(ch, 1)] and r.pubsub_numpat() >= 1 and ch in r.pubsub_channels(ch[:-2] + "*")
    other_db = fresh(db=3)
    assert other_db.publish(ch, "from db3") == 2                          # 채널은 키 공간/DB 번호와 무관
    assert drain(p)[0]["data"] == "from db3"
    p.close()
    r.publish(ch, "while away")                                           # 끊긴 동안 발행된 것은
    p = subscribed(r, ch)
    assert drain(p) == []                                                 # 다시 구독해도 안 온다 (at-most-once)
    p.close()


def test_subscribed_mode_commands_resp2_vs_resp3(r):
    ch = unique("ch")
    p2 = subscribed(fresh(protocol=2), ch)
    with pytest.raises(redis.ResponseError, match="only \\(P\\|S\\)SUBSCRIBE"):
        p2.execute_command("GET", "x")                                    # RESP2: 구독 연결에선 (P|S)SUBSCRIBE/UNSUBSCRIBE/PING/QUIT/RESET 만
        p2.get_message(timeout=0.5)                                       # (에러는 다음 읽기에서 올라온다)
    p2.execute_command("PING")
    assert drain(p2)[0]["type"] == "pong"                                 # PING 응답도 메시지 형태로 온다
    p3 = subscribed(fresh(protocol=3), ch)
    p3.execute_command("GET", "x")                                        # RESP3: 같은 연결에서 아무 명령이나 (push 와 reply 가 구분되므로)
    p2.close()
    p3.close()


def test_sharded_pubsub_on_single_node(r):
    ch = unique("shard")
    p = subscribed(r, shards=[ch])
    assert r.pubsub_shardnumsub(ch) == [(ch, 1)] and ch in r.pubsub_shardchannels()
    assert r.publish(ch, "global") == 0 and drain(p) == []                # PUBLISH 와 SSUBSCRIBE 는 다른 네임스페이스
    assert r.spublish(ch, "sharded") == 1
    assert [(m["type"], m["data"]) for m in drain(p)] == [("smessage", "sharded")]
    p.close()


def test_slow_subscriber_is_disconnected_by_output_buffer_limit(r, restore_config):
    restore_config("client-output-buffer-limit")
    assert r.config_get("client-output-buffer-limit")["client-output-buffer-limit"].split("pubsub ")[1] == "33554432 8388608 60"   # 기본 32mb hard / 8mb 60s soft
    r.config_set("client-output-buffer-limit", "pubsub 1mb 0 0")
    before = r.info("stats")["client_output_buffer_limit_disconnections"]
    ch = unique("big")
    client = fresh()
    p = client.pubsub()
    p.owner = client
    p.execute_command("CLIENT", "ID")
    cid = p.connection.read_response()
    p.subscribe(ch)
    await_subscribed(p)
    assert any(c["id"] == str(cid) and c["sub"] == "1" for c in r.client_list())
    for _ in range(6):
        r.publish(ch, "x" * 2_000_000)                                    # 구독자가 읽지 않는 동안 2 MB 씩 쌓인다
    time.sleep(0.3)
    assert not any(c["id"] == str(cid) for c in r.client_list())          # 하드 리밋 초과 → 서버가 구독자를 끊는다
    assert r.info("stats")["client_output_buffer_limit_disconnections"] == before + 1
    assert len(drain(p, n=10, timeout=0.3)) < 6                           # 느린 구독자는 메시지를 잃는다


def test_keyspace_notifications_and_expired_timing(r, key, restore_config):
    restore_config("notify-keyspace-events")
    assert r.config_get("notify-keyspace-events")["notify-keyspace-events"] == ""   # 기본 꺼짐 (CPU 비용)
    r.config_set("notify-keyspace-events", "KEA")                        # K 키공간, E 키이벤트, A = g$lshztdxe (m/n/o/c 제외)
    p = subscribed(r, patterns=["__key*@0__:*"])
    k, h, s = key("k"), key("h"), key("s")
    r.set(k, "v", px=150)
    r.hset(h, "f", "v")
    r.hexpire(h, 1, "f")
    r.sadd(s, "a")
    r.srem(s, "zzz")                                                      # 실제로 바뀌지 않으면 이벤트 없음
    time.sleep(0.05)
    ev = [(m["channel"], m["data"]) for m in drain(p)]
    assert ev == [
        (f"__keyspace@0__:{k}", "set"), (f"__keyevent@0__:set", k),         # 키공간 채널엔 이벤트명, 키이벤트 채널엔 키 이름
        (f"__keyspace@0__:{k}", "expire"), (f"__keyevent@0__:expire", k),   # SET PX = set + expire
        (f"__keyspace@0__:{h}", "hset"), (f"__keyevent@0__:hset", h),
        (f"__keyspace@0__:{h}", "hexpire"), (f"__keyevent@0__:hexpire", h),
        (f"__keyspace@0__:{s}", "sadd"), (f"__keyevent@0__:sadd", s)]
    t0 = time.time()
    m = p.get_message(timeout=2)
    assert (m["channel"], m["data"]) == (f"__keyspace@0__:{k}", "expired") and 0.05 < time.time() - t0 < 1   # expired 는 실제 삭제 시점(active expire 가 돌 때)
    m = p.get_message(timeout=2)
    assert (m["channel"], m["data"]) == (f"__keyevent@0__:expired", k)
    later = [(m["channel"], m["data"]) for m in drain(p, n=4, timeout=1.5)]
    assert later == [(f"__keyspace@0__:{h}", "hexpired"), (f"__keyevent@0__:hexpired", h),
                     (f"__keyspace@0__:{h}", "del"), (f"__keyevent@0__:del", h)]   # 마지막 필드 만료 → 키 삭제 del
    # 'n'(new) 은 A 에 없다. 그리고 접근 없는 키 2만 개도 active expire 가 1 초 안에 치운다
    r.config_set("notify-keyspace-events", "En")
    ne = subscribed(r, "__keyevent@0__:new")
    r.set(key("new1"), 1)
    r.set(key("new1"), 2)
    assert [m["data"] for m in drain(ne)] != [] and len(drain(ne)) == 0
    r.config_set("notify-keyspace-events", "Ex")
    xe = subscribed(r, "__keyevent@0__:expired")
    prefix = unique("exp")
    pipe = r.pipeline(transaction=False)
    for i in range(20_000):
        pipe.set(f"{prefix}:{i}", "v", px=100)
    pipe.execute()
    t0, n = time.time(), 0
    while time.time() - t0 < 5 and n < 20_000:
        if xe.get_message(timeout=0.1):
            n += 1
    assert n == 20_000 and time.time() - t0 < 5 and not r.keys(f"{prefix}:*")
    p.close(), ne.close(), xe.close()


def test_subkey_notifications_8_8(r, key, restore_config):
    restore_config("notify-keyspace-events")
    r.config_set("notify-keyspace-events", "STh")                        # S 서브키공간, T 서브키이벤트 + h (타입 플래그도 켜야)
    p = subscribed(r, patterns=["__subkey*"])
    h = key("h")
    r.hset(h, mapping={"f1": "a", "f2": "b"})
    r.hexpire(h, 1, "f1")
    time.sleep(0.05)
    assert [(m["channel"], m["data"]) for m in drain(p)] == [
        (f"__subkeyspace@0__:{h}", "hset|2:f1,2:f2"),                      # <event>|<len>:<subkey>,...
        (f"__subkeyevent@0__:hset", f"{len(h)}:{h}|2:f1,2:f2"),
        (f"__subkeyspace@0__:{h}", "hexpire|2:f1"),
        (f"__subkeyevent@0__:hexpire", f"{len(h)}:{h}|2:f1")]
    assert [m["data"] for m in drain(p, n=2, timeout=1.5)] == ["hexpired|2:f1", f"{len(h)}:{h}|2:f1"]   # 필드 만료도 필드 이름과 함께
    p.close()


def invalidation_channel():
    """RESP2 용 무효화 수신 연결: (pubsub, 그 연결의 client id)"""
    client = fresh(protocol=2)
    p = client.pubsub()
    p.owner = client
    p.execute_command("CLIENT", "ID")
    cid = p.connection.read_response()                                    # 구독 전에 ID 를 읽어 둔다 (구독 후엔 RESP2 에서 CLIENT 불가)
    p.subscribe("__redis__:invalidate")
    await_subscribed(p)
    return p, cid


def test_client_tracking_redirect_bcast_optin_noloop(r, key):
    inv, cid = invalidation_channel()
    d = fresh(protocol=2, single_connection_client=True)
    assert d.client_trackinginfo() == ["flags", ["off"], "redirect", -1, "prefixes", []]
    d.client_tracking_on(clientid=cid)
    assert d.client_trackinginfo() == ["flags", ["on"], "redirect", cid, "prefixes", []] and d.execute_command("CLIENT", "GETREDIR") == cid
    a, b, c = key("a"), key("b"), key("c")
    d.get(a), d.mget(b, c)                                                # 읽기 명령에 나온 키는 모두 추적 (존재하지 않아도)
    r.set(a, 1), r.mset({b: 1, c: 1}), r.set(key("unread"), 1)
    time.sleep(0.05)
    assert [m["data"] for m in drain(inv)] == [[a], [b], [c]]             # 메시지 페이로드는 키 배열
    r.set(a, 2)
    time.sleep(0.05)
    assert drain(inv) == []                                               # 한 번 무효화된 키는 다시 읽기 전까지 추적 안 함
    d.get(a), r.expire(a, 100)
    time.sleep(0.05)
    assert [m["data"] for m in drain(inv)] == [[a]]                       # EXPIRE 같은 메타 변경도 무효화
    # BCAST: 서버 메모리 0, 접두사 기준으로 읽지 않은 키도 알림
    bc = fresh(protocol=2, single_connection_client=True)
    bc.client_tracking_on(clientid=cid, bcast=True, prefix=[f"{a}:bc:"])
    assert bc.client_trackinginfo()[1] == ["on", "bcast"] and bc.client_trackinginfo()[5] == [f"{a}:bc:"]
    with pytest.raises(redis.ResponseError, match="overlaps"):
        bc.client_tracking_on(clientid=cid, bcast=True, prefix=[f"{a}:bc:x"])
    with pytest.raises(redis.DataError, match="Prefix can only be used with bcast"):
        fresh(protocol=2, single_connection_client=True).client_tracking_on(clientid=cid, prefix=["p"])   # redis-py 가 먼저
    with pytest.raises(redis.ResponseError, match="PREFIX option requires BCAST"):
        fresh(protocol=2, single_connection_client=True).execute_command("CLIENT", "TRACKING", "ON", "REDIRECT", cid, "PREFIX", "p")
    r.set(f"{a}:bc:1", 1), r.set(f"{a}:other", 1), r.delete(f"{a}:bc:1")
    time.sleep(0.05)
    assert [m["data"] for m in drain(inv)] == [[f"{a}:bc:1"], [f"{a}:bc:1"]]
    # OPTIN: CLIENT CACHING YES 바로 다음 명령만 추적. NOLOOP: 내가 쓴 키는 알리지 않음
    o = fresh(protocol=2, single_connection_client=True)
    o.client_tracking_on(clientid=cid, optin=True, noloop=True)
    assert o.client_trackinginfo()[1] == ["on", "optin", "noloop"]
    k = key("optin")
    o.get(k), r.set(k, 1)
    time.sleep(0.05)
    assert drain(inv) == []
    o.execute_command("CLIENT", "CACHING", "YES"), o.get(k), r.set(k, 2)
    time.sleep(0.05)
    assert [m["data"] for m in drain(inv)] == [[k]]
    o.execute_command("CLIENT", "CACHING", "YES"), o.get(k), o.set(k, 3)
    time.sleep(0.05)
    assert drain(inv) == []                                               # NOLOOP: 내 쓰기엔 조용하지만 추적은 풀린다
    r.set(k, 4)
    time.sleep(0.05)
    assert drain(inv) == []
    for cli in (d, bc, o):
        cli.close()
    inv.close()
    r.delete(f"{a}:bc:1", f"{a}:other")


def test_client_tracking_resp3_push_and_redis_py_cache(r, key):
    t = fresh(protocol=3, single_connection_client=True)
    pushes = []
    t.connection._parser.set_invalidation_push_handler(lambda m: pushes.append(m) or m)
    t.client_tracking_on()                                                # RESP3: 같은 연결로 push 가 온다 (REDIRECT 불필요)
    k = key("k")
    t.set(k, 1), t.get(k)
    r.set(k, 2)
    assert t.ping() and pushes == [["invalidate", [k]]]                    # 다음 응답을 읽을 때 앞에 끼어 있던 push 가 처리된다
    # REDIRECT 대상이 끊기면 broken_redirect 플래그
    inv, cid = invalidation_channel()
    t2 = fresh(protocol=3, single_connection_client=True)
    t2.client_tracking_on(clientid=cid), t2.get(k)
    inv.close()
    time.sleep(0.1)
    r.set(k, 3)
    assert t2.ping() and t2.client_trackinginfo()["flags"] == ["on", "broken_redirect"]
    # redis-py CacheConfig: RESP3 필수, GET 은 로컬 캐시에서, 무효화 push 가 오면 캐시 삭제
    with pytest.raises(redis.RedisError, match="only supported with RESP version 3"):
        fresh(protocol=2, cache_config=CacheConfig())
    c = fresh(protocol=3, cache_config=CacheConfig())
    calls = lambda: r.info("commandstats")["cmdstat_get"]["calls"]  # noqa: E731
    c.set(k, "a")
    n0 = calls()
    assert [c.get(k) for _ in range(3)] == ["a", "a", "a"] and calls() - n0 == 1   # 서버엔 한 번만 간다
    assert c.get_cache().size == 1
    r.set(k, "b")
    time.sleep(0.05)
    n1 = calls()
    assert c.get(k) == "b" and calls() - n1 == 1                          # 무효화 뒤 첫 읽기는 서버로
    h = key("h")
    c.hset(h, "f", "v")
    n2 = r.info("commandstats").get("cmdstat_hrandfield", {"calls": 0})["calls"]
    c.hrandfield(h), c.hrandfield(h)
    assert r.info("commandstats")["cmdstat_hrandfield"]["calls"] - n2 == 2   # 비결정적 명령은 캐시 안 함
    for cli in (t, t2, c):
        cli.close()
