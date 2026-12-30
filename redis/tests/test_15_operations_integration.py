"""15. 운영과 데이터 엔지니어링 연계: INFO/CONFIG, RDB 백업·복원, DUMP/RESTORE/MIGRATE, 흔한 장애(fork·OOM·연결 폭주),
JSON/검색 모듈, 캐시 패턴(cache-aside·스탬피드·레이트 리미터·Lock), Pub/Sub vs Streams 를 브로커 관점에서.

단일 노드(16379) 와 컨테이너 안 보조 서버(6380 → 호스트 16380) 를 쓴다. Kafka/RabbitMQ 비교는 노트의 표로 하고 여기서는 Redis 쪽 성질만 확인한다.
"""
import threading
import time

import pytest
import redis
from redis.commands.json.path import Path
from redis.commands.search import reducers
from redis.commands.search.aggregation import AggregateRequest
from redis.commands.search.field import NumericField, TagField, TextField
from redis.commands.search.index_definition import IndexDefinition, IndexType
from redis.commands.search.query import Query

from conftest import CONTAINER, fresh, redis_cli, sh, side_server, wait_for

PREFIX = "learn:15:"
SIDE = 6380


@pytest.fixture(scope="module", autouse=True)
def ops_sandbox(r):
    sh(f"[ -f /tmp/side-{SIDE}/pid ] && kill $(cat /tmp/side-{SIDE}/pid); true")
    yield
    r.config_set("maxmemory", 0)
    r.config_set("maxmemory-policy", "noeviction")
    sh(f"[ -f /tmp/side-{SIDE}/pid ] && kill $(cat /tmp/side-{SIDE}/pid); true")
    try:
        r.ft("learn15idx").dropindex(delete_documents=False)
    except redis.ResponseError:
        pass
    pipe = r.pipeline(transaction=False)
    for k in r.scan_iter(PREFIX + "*", count=5000):
        pipe.unlink(k)
    pipe.execute()


def side():
    return fresh(port=10000 + SIDE)


def test_info_sections_and_config(r):
    r.set(f"{PREFIX}k", 1, ex=100)                                             # 빈 DB 면 keyspace 섹션에 db0 줄이 없다
    default, all_, everything = r.info(), r.info("all"), r.info("everything")
    assert len(default) < len(all_) < len(everything)                          # 기본은 commandstats/latencystats 제외, everything 은 모듈 섹션까지
    for sec, key in [("server", "redis_version"), ("clients", "connected_clients"), ("memory", "used_memory"), ("persistence", "rdb_last_save_time"),
                     ("stats", "total_commands_processed"), ("replication", "role"), ("cpu", "used_cpu_sys"), ("errorstats", None), ("keyspace", "db0")]:
        sec_info = r.info(sec)
        assert key is None or key in sec_info, sec
    ks = r.info("keyspace")["db0"]
    assert {"keys", "expires", "avg_ttl", "subexpiry"} <= set(ks) and ks["expires"] >= 1   # redis-py 가 db0=keys=…,expires=… 를 dict 로 푼다
    assert "db0_distrib_strings_sizes" in r.info("keysizes")                   # 8.0+: 타입별 크기 분포 히스토그램 (2 의 거듭제곱 구간)
    names = {m["name"] for m in r.module_list()}                                # 모듈 5 개가 내장 (JSON/검색/확률/시계열/벡터)
    assert {"ReJSON", "search", "bf", "timeseries", "vectorset"} <= names
    assert set(r.config_get("maxmemory*")) == {"maxmemory", "maxmemory-policy", "maxmemory-samples", "maxmemory-clients", "maxmemory-eviction-tenacity"}   # glob
    with pytest.raises(redis.ResponseError, match="possibly related to argument 'maxmemory-policy'"):
        r.config_set("maxmemory", "100mb", "maxmemory-policy", "nope")         # 7.0+ 여러 설정을 한 번에: 하나라도 틀리면 전부 안 바뀐다
    assert r.config_get("maxmemory")["maxmemory"] == "0"
    assert r.config_set("maxmemory", "100mb", "maxmemory-policy", "allkeys-lru") is True and r.config_get("maxmemory")["maxmemory"] == "104857600"
    r.config_set("maxmemory", 0, "maxmemory-policy", "noeviction")
    before = r.info("stats")["total_commands_processed"]
    assert r.config_resetstat() is True and r.info("stats")["total_commands_processed"] < before   # 통계(stats/commandstats/errorstats/latencystats) 초기화
    with pytest.raises(redis.ResponseError, match="Permission denied"):
        r.config_rewrite()                                                     # 이 실습은 redis.conf 가 :ro — 런타임 변경은 재시작하면 사라진다


def test_rdb_backup_restore_and_dump_restore_migrate(r, rb):
    for i in range(100):
        r.set(f"{PREFIX}bk:{i}", i)
    r.set(f"{PREFIX}bk:ttl", "t", ex=600)
    assert r.bgsave() is True
    wait_for(lambda: r.info("persistence")["rdb_bgsave_in_progress"] == 0 and r.info("persistence")["rdb_last_bgsave_status"] == "ok")
    assert r.info("stats")["latest_fork_usec"] > 0 and r.info("stats")["total_forks"] >= 1   # fork 지연 지표
    # 1) 파일 복사 → 새 서버: dump.rdb 를 그대로 들고 가면 TTL 까지 복원된다
    side_server(SIDE, copy=("/data/dump.rdb",))
    s = side()
    assert s.get(f"{PREFIX}bk:42") == "42" and 0 < s.ttl(f"{PREFIX}bk:ttl") <= 600 and s.dbsize() == r.dbsize()
    # 2) redis-cli --rdb: 복제 프로토콜(SYNC) 로 실행 중인 서버에서 RDB 를 받아 온다 + redis-check-rdb
    out = sh(f"cd /tmp && redis-cli --rdb /tmp/learn15.rdb 2>&1; redis-check-rdb /tmp/learn15.rdb 2>&1 | tail -4")
    assert "Transfer finished with success" in out and "keys read" in out and "[info]" in out   # check-rdb 의 마지막 요약 줄들
    # 3) DUMP/RESTORE: 키 하나의 직렬화 (버전+CRC64 꼬리, TTL 은 따로 준다)
    raw = rb.dump(f"{PREFIX}bk:ttl")
    assert isinstance(raw, bytes) and raw.startswith(b"\x00") and len(raw) == 13   # 타입 바이트 + 값 + RDB 버전(2) + CRC64(8)
    with pytest.raises(redis.ResponseError, match="BUSYKEY Target key name already exists"):
        rb.restore(f"{PREFIX}bk:ttl", 0, raw)
    assert rb.restore(f"{PREFIX}bk:copy", 5000, raw) == b"OK" and 0 < r.pttl(f"{PREFIX}bk:copy") <= 5000 and r.get(f"{PREFIX}bk:copy") == "t"
    assert rb.restore(f"{PREFIX}bk:ttl", 0, raw, replace=True) == b"OK" and r.ttl(f"{PREFIX}bk:ttl") == -1   # REPLACE, ttl 0 = 영구
    with pytest.raises(redis.ResponseError, match="DUMP payload version or checksum are wrong"):
        rb.restore(f"{PREFIX}bad", 0, b"garbage")
    # 4) MIGRATE: DUMP → 대상에 RESTORE → 원본 DEL 을 서버끼리 원자적으로 (기본은 이동, COPY 면 복사, TTL 유지)
    r.set(f"{PREFIX}mg:1", "a", ex=50)
    r.set(f"{PREFIX}mg:2", "b")
    assert r.migrate("127.0.0.1", SIDE, [f"{PREFIX}mg:1", f"{PREFIX}mg:2"], 0, 5000) == "OK"
    assert r.exists(f"{PREFIX}mg:1", f"{PREFIX}mg:2") == 0 and s.get(f"{PREFIX}mg:1") == "a" and 0 < s.ttl(f"{PREFIX}mg:1") <= 50
    r.set(f"{PREFIX}mg:3", "c")
    assert r.migrate("127.0.0.1", SIDE, f"{PREFIX}mg:3", 0, 5000, copy=True) == "OK" and r.get(f"{PREFIX}mg:3") == "c" == s.get(f"{PREFIX}mg:3")
    with pytest.raises(redis.ResponseError, match="Target instance replied with error: BUSYKEY"):
        r.migrate("127.0.0.1", SIDE, f"{PREFIX}mg:3", 0, 5000)
    assert r.migrate("127.0.0.1", SIDE, f"{PREFIX}nope", 0, 5000) == "NOKEY"
    with pytest.raises(redis.ResponseError, match="IOERR error or timeout"):
        r.migrate("127.0.0.1", 6399, f"{PREFIX}mg:3", 0, 300)                  # 대상이 없으면 IOERR, 원본은 남는다
    assert r.get(f"{PREFIX}mg:3") == "c"
    s.close()
    sh(f"kill $(cat /tmp/side-{SIDE}/pid); true")


def test_common_failures_oom_and_connection_storm(r):
    used = r.info("memory")["used_memory"]
    r.config_set("maxmemory-policy", "noeviction")
    r.config_set("maxmemory", used + 200_000)
    try:
        with pytest.raises(redis.exceptions.OutOfMemoryError, match="command not allowed when used memory > 'maxmemory'"):
            for i in range(200):
                r.set(f"{PREFIX}oom:{i}", "x" * 10_000)                        # noeviction 이면 쓰기만 OOM, 읽기/삭제는 된다
        assert r.get(f"{PREFIX}oom:0") is not None and r.delete(f"{PREFIX}oom:0") == 1
        assert r.info("errorstats")["errorstat_OOM"]["count"] >= 1
    finally:
        r.config_set("maxmemory", 0)
    for i in range(200):
        r.delete(f"{PREFIX}oom:{i}")
    # 연결 폭주: 연결마다 서버 메모리(클라이언트 버퍼) 와 fd 를 쓴다 → CLIENT LIST 로 보고 CLIENT KILL 로 정리한다
    base = r.info("clients")["connected_clients"]
    received0 = r.info("stats")["total_connections_received"]
    mem0 = r.memory_stats()["clients.normal"]
    conns = [fresh(client_name="learn-15-storm") for _ in range(100)]
    for c in conns:
        c.ping()
    st = r.info("clients")
    assert st["connected_clients"] >= base + 100 and r.info("stats")["total_connections_received"] >= received0 + 100
    wait_for(lambda: r.memory_stats()["clients.normal"] - mem0 > 100 * 500, timeout=5, what="clients.normal grows")   # clientsCron 이 조금씩 재계산해 값이 흔들린다 (놀고 있는 연결 하나는 ~1 KB 안팎, 버퍼는 쓸 때 커진다)
    killed = sum(r.client_kill_filter(_id=int(x["id"])) for x in r.client_list() if x["name"] == "learn-15-storm")
    assert killed == 100
    wait_for(lambda: r.info("clients")["connected_clients"] <= base + 2)
    for c in conns:
        c.close()


def test_json_and_search_modules(r):
    j = r.json()
    assert j.set(f"{PREFIX}doc:1", Path.root_path(), {"name": "alice", "age": 30, "tags": ["a"], "addr": {"city": "seoul"}}) is True
    j.set(f"{PREFIX}doc:2", "$", {"name": "bob", "age": 41, "tags": [], "addr": {"city": "busan"}})
    assert j.get(f"{PREFIX}doc:1", "$.addr.city") == ["seoul"] and j.numincrby(f"{PREFIX}doc:1", "$.age", 1) == [31]   # JSONPath 결과는 항상 리스트
    assert j.arrappend(f"{PREFIX}doc:1", "$.tags", "b") == [2] and j.type(f"{PREFIX}doc:1", "$.tags") == ["array"] and r.type(f"{PREFIX}doc:1") == "ReJSON-RL"
    assert j.get(f"{PREFIX}doc:1", "$.age", "$.name") == {"$.age": [31], "$.name": ["alice"]}
    idx = r.ft("learn15idx")
    assert idx.create_index([TextField("$.name", as_name="name"), NumericField("$.age", as_name="age"), TagField("$.addr.city", as_name="city")],
                            definition=IndexDefinition(prefix=[f"{PREFIX}doc:"], index_type=IndexType.JSON)) == "OK"   # 접두사의 기존 문서도 비동기로 색인
    wait_for(lambda: idx.info()["num_docs"] == 2 and idx.info()["indexing"] == 0)
    res = idx.search(Query("@age:[30 35]").return_fields("name", "age"))
    assert res.total == 1 and res.docs[0].id == f"{PREFIX}doc:1" and res.docs[0].name == "alice"
    assert [d.id for d in idx.search(Query("@city:{seoul|busan}").sort_by("age", asc=False)).docs] == [f"{PREFIX}doc:2", f"{PREFIX}doc:1"]
    assert idx.search(Query("ali*")).total == 1 and idx.search(Query("@name:bob @age:[40 +inf]")).total == 1
    j.set(f"{PREFIX}doc:3", "$", {"name": "carol", "age": 35, "tags": [], "addr": {"city": "seoul"}})   # 쓰면 바로 색인에 반영
    wait_for(lambda: idx.info()["num_docs"] == 3)
    rows = idx.aggregate(AggregateRequest("*").group_by("@city", reducers.count().alias("n"), reducers.avg("@age").alias("avg"))).rows
    assert sorted(tuple(x) for x in rows) == [("city", "busan", "n", "1", "avg", "41"), ("city", "seoul", "n", "2", "avg", "33")]
    assert idx.dropindex(delete_documents=False) == "OK" and r.exists(f"{PREFIX}doc:1") == 1   # DD 없이 지우면 문서는 남는다
    with pytest.raises(redis.ResponseError):
        idx.info()


def test_cache_patterns_stampede_rate_limit_lock(r):
    origin_calls = []

    def origin(k):                                                             # 느린 원천 (DB)
        origin_calls.append(k)
        time.sleep(0.2)
        return f"value-of-{k}"

    def cache_aside(k):
        v = r.get(f"{PREFIX}cache:{k}")
        if v is None:
            v = origin(k)
            r.set(f"{PREFIX}cache:{k}", v, ex=60)
        return v

    assert cache_aside("a") == "value-of-a" and cache_aside("a") == "value-of-a" and origin_calls == ["a"] and r.ttl(f"{PREFIX}cache:a") > 0
    # 스탬피드: 캐시 미스 순간 10 요청이 동시에 오면 원천을 10 번 때린다
    origin_calls.clear()
    threads = [threading.Thread(target=cache_aside, args=("b",)) for _ in range(10)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert len(origin_calls) == 10

    def cache_aside_locked(k):                                                 # SET NX 로 적재권을 하나만 주고 나머지는 잠깐 기다렸다 다시 읽는다
        while True:
            v = r.get(f"{PREFIX}cache:{k}")
            if v is not None:
                return v
            if r.set(f"{PREFIX}cache:{k}:lock", 1, nx=True, px=2000):
                try:
                    v = origin(k)
                    r.set(f"{PREFIX}cache:{k}", v, ex=60)
                    return v
                finally:
                    r.delete(f"{PREFIX}cache:{k}:lock")
            time.sleep(0.02)

    origin_calls.clear()
    results = []
    threads = [threading.Thread(target=lambda: results.append(cache_aside_locked("c"))) for _ in range(10)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert len(origin_calls) == 1 and results == ["value-of-c"] * 10
    # 고정 윈도 레이트 리미터: INCR + 첫 호출에 EXPIRE (파이프라인/MULTI 로 묶는다)
    def allow(user, limit=3, window=1):
        key = f"{PREFIX}rl:{user}:{int(time.time()) // window}"
        with r.pipeline() as p:
            p.incr(key)
            p.expire(key, window * 2)
            n, _ = p.execute()
        return n <= limit

    assert [allow("u") for _ in range(5)] == [True, True, True, False, False]
    # 슬라이딩 윈도: ZSET 에 타임스탬프를 쌓고 윈도 밖을 ZREMRANGEBYSCORE
    def allow_sliding(user, limit=3, window_ms=500):
        key, now = f"{PREFIX}rls:{user}", time.time() * 1000
        with r.pipeline() as p:
            p.zremrangebyscore(key, 0, now - window_ms)
            p.zadd(key, {str(now): now})
            p.zcard(key)
            p.pexpire(key, window_ms)
            _, _, n, _ = p.execute()
        return n <= limit

    assert [allow_sliding("v") for _ in range(4)] == [True, True, True, False]
    time.sleep(0.55)
    assert allow_sliding("v") is True
    # redis-py Lock: SET NX PX 토큰 + Lua 로 "내 토큰일 때만" 해제/연장
    lock = r.lock(f"{PREFIX}lock", timeout=5, blocking_timeout=0.5)
    assert lock.acquire() is True and 4 <= r.ttl(f"{PREFIX}lock") <= 5 and len(r.get(f"{PREFIX}lock")) == 32   # 값은 토큰(uuid hex)
    other = r.lock(f"{PREFIX}lock", timeout=5, blocking_timeout=0.5)
    t0 = time.time()
    assert other.acquire() is False and 0.4 <= time.time() - t0 < 1.0 and other.locked() is True and other.owned() is False
    assert lock.extend(5) is True and 9 <= r.ttl(f"{PREFIX}lock") <= 10         # 기본 replace_ttl=False: 남은 시간에 더한다
    assert lock.extend(3, replace_ttl=True) is True and r.ttl(f"{PREFIX}lock") <= 3
    with pytest.raises(redis.exceptions.LockError, match="not owned"):
        other.release()                                                        # 남의 락은 못 푼다 (토큰 비교)
    lock.release()
    assert r.exists(f"{PREFIX}lock") == 0 and other.acquire() is True
    other.release()


def test_pubsub_vs_streams_as_a_broker(r):
    ch, st = f"{PREFIX}ch", f"{PREFIX}stream"
    assert r.publish(ch, "before-subscribe") == 0                              # Pub/Sub: 구독자가 없으면 그냥 버려진다 (보존 없음, at-most-once)
    ps = r.pubsub()
    ps.subscribe(ch)
    assert ps.get_message(timeout=1)["type"] == "subscribe"
    r.publish(ch, "after")
    assert ps.get_message(timeout=1)["data"] == "after" and ps.get_message(timeout=0.2) is None
    ps.close()
    # Streams: 추가 전 데이터도 남아 있고(보존), 소비자 그룹이 ack 하기 전까지 pending 에 남는다 (at-least-once)
    ids = [r.xadd(st, {"n": i}) for i in range(5)]
    r.xgroup_create(st, "g1", id="0")                                          # 0 = 처음부터
    got = r.xreadgroup("g1", "c1", {st: ">"}, count=3)
    assert [m[1]["n"] for m in got[0][1]] == ["0", "1", "2"] and r.xpending(st, "g1")["pending"] == 3
    assert r.xack(st, "g1", ids[0], ids[1]) == 2 and r.xpending(st, "g1")["pending"] == 1
    replay = r.xreadgroup("g1", "c1", {st: "0"})                               # 0 = 내 pending 다시 읽기 (재처리)
    assert [m[0] for m in replay[0][1]] == [ids[2]]
    claimed = r.xautoclaim(st, "g1", "c2", min_idle_time=0, start_id="0")      # 죽은 소비자의 pending 을 다른 소비자가 가져간다
    assert [m[0] for m in claimed[1]] == [ids[2]]
    r.xgroup_create(st, "g2", id="0")                                          # 두 번째 그룹은 독립적으로 처음부터 (Kafka consumer group 과 같은 fan-out)
    assert len(r.xreadgroup("g2", "x", {st: ">"})[0][1]) == 5
    # 보존은 길이(MAXLEN)/ID(MINID) 기준으로 잘라 내는 것뿐이고 잘린 항목은 pending 에 있어도 사라진다 (Kafka 의 시간/크기 retention 과 비슷하지만 오프셋 재생은 남은 범위만)
    assert r.xtrim(st, maxlen=2, approximate=False) == 3 and r.xlen(st) == 2
    assert r.xrange(st)[0][0] == ids[3]
    assert r.xpending(st, "g1")["pending"] == 1 and r.xreadgroup("g1", "c2", {st: "0"})[0][1] == [(ids[2], {})]   # 잘린 항목의 pending 은 빈 본문
    assert r.xinfo_stream(st)["length"] == 2 and r.xinfo_stream(st)["groups"] == 2
    cutoff = r.xadd(st, {"n": 99})
    assert r.xtrim(st, minid=cutoff) == 0 and r.xtrim(st, minid=cutoff, approximate=False) == 2 and r.xlen(st) == 1   # MINID: 이 ID 보다 오래된 것 제거(ms 타임스탬프라 시간 기준 보존). redis-py 기본 approximate(~) 는 노드 단위라 작은 스트림에선 0
