"""notes/07-expiration-eviction.md 의 증거: EXPIRE 옵션과 TTL 을 지우는/남기는 명령, lazy vs active expire, 복제본의 만료,
maxmemory 정책(noeviction OOM, volatile-* 폴백, 근사 LRU 와 samples, volatile-ttl, LFU 카운터, 8.6 LRM), 8.12 BLESS 와 1.25× 초과 허용."""
import time

import pytest
import redis

from conftest import HA_PORTS, current_master_port, fresh, unique, wait_for


def used_for_evict(r):
    """eviction 판정에 쓰는 메모리 = used_memory - 복제 버퍼/AOF 버퍼 등 제외분 (복제본을 붙였다 뗀 뒤엔 backlog 가 1MB 남는다)."""
    m = r.info("memory")
    return m["used_memory"] - m["mem_not_counted_for_evict"]


def fill(r, prefix, n, size=1000, **kw):
    pipe = r.pipeline(transaction=False)
    for i in range(n):
        pipe.set(f"{prefix}{i}", "x" * size, **kw)
    pipe.execute()


def alive(r, prefix, rng):
    return sum(r.exists(f"{prefix}{i}") for i in rng)


@pytest.fixture
def eviction_sandbox(r, restore_config):
    """maxmemory 실험: 설정을 되돌리고 접두사 키·bless 를 치운다."""
    restore_config("maxmemory", "maxmemory-policy", "maxmemory-samples", "lfu-log-factor", "notify-keyspace-events", "save", "rdb-key-save-delay")
    r.config_set("save", "")                                                 # 수천 키를 넣으면 save 규칙이 BGSAVE 를 띄우고, 자식이 있는 동안엔 읽기가 LRU/LFU 를 안 건드린다
    wait_for(lambda: r.info("persistence")["rdb_bgsave_in_progress"] == 0, what="no bgsave")
    prefix = unique("ev") + ":"
    yield prefix
    r.config_set("maxmemory", 0)
    for k in r.execute_command("BLESS", "SCAN", 0, "NO-EVICT")[1]:
        r.execute_command("BLESS", "CLEAR", k, "NO-EVICT")
    keys = r.keys(prefix + "*")
    if keys:
        r.delete(*keys)


def test_expire_options_and_what_keeps_ttl(r, key):
    k = key("k")
    r.set(k, 1)
    assert r.ttl(k) == -1 and r.ttl(key("missing")) == -2                   # -1 TTL 없음, -2 키 없음
    assert r.expire(k, 100, xx=True) is False and r.expire(k, 100, nx=True) is True
    assert r.expire(k, 50, gt=True) is False and r.expire(k, 50, lt=True) is True and r.ttl(k) == 50
    assert abs(r.expiretime(k) - int(time.time()) - 50) <= 1                 # EXPIRETIME = 절대 Unix 초
    r.persist(k)
    assert r.expire(k, 10, lt=True) is True and r.ttl(k) == 10               # 비휘발 키는 TTL 무한 취급: LT 는 되고
    r.persist(k)
    assert r.expire(k, 10, gt=True) is False and r.ttl(k) == -1              # GT 는 안 된다
    r.expire(k, 100)
    r.incr(k)
    assert r.ttl(k) == 100                                                   # 값을 바꾸는 명령은 TTL 유지
    r.set(k, 5)
    assert r.ttl(k) == -1                                                    # 값을 교체하는 SET/GETSET/*STORE 는 TTL 제거
    r.set(k, 6, ex=100, keepttl=False), r.set(k, 7, keepttl=True)
    assert r.ttl(k) == 100
    k2 = key("renamed")
    r.rename(k, k2)
    assert r.ttl(k2) == 100 and r.ttl(k) == -2                              # RENAME 은 TTL 을 옮긴다
    assert r.expire(k2, -1) is True and r.exists(k2) == 0                   # 과거/음수 = 즉시 DEL (이벤트도 del)


def test_lazy_vs_active_expiry(r, key):
    k = key("k")
    r.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", 0)                      # active expire 끄기 (enable-debug-command yes)
    try:
        r.set(k, "v", px=50)
        time.sleep(0.15)
        size0, expired0 = r.dbsize(), r.info("stats")["expired_keys"]
        assert r.info("keyspace")["db0"]["keys"] == size0 >= 1               # TTL 이 지나도 키는 아직 메모리에 있다 (DBSIZE/INFO 는 센다)
        assert r.keys(k) == [] and r.dbsize() == size0                         # KEYS 는 만료 키를 숨기기만 하고
        assert list(r.scan_iter(match=k)) == [] and r.dbsize() == size0 - 1 and r.info("stats")["expired_keys"] == expired0 + 1   # SCAN(전체 순회)/EXISTS/GET… 키를 만지는 명령이 lazy 삭제
        assert r.exists(k) == 0 and r.type(k) == "none"
        r.set(k, "v", px=50)
        time.sleep(0.15)
        assert r.info("keyspace")["db0"]["expires"] >= 1 and r.dbsize() == size0
    finally:
        r.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", 1)
    t0 = time.time()
    while r.dbsize() == size0 and time.time() - t0 < 2:
        time.sleep(0.01)
    assert r.dbsize() == size0 - 1                                           # 켜자마자 active cycle 이 치운다
    # 접근 없는 5 만 개도 hz 10 / effort 1 기본값에서 금방 사라진다 (06장의 expired 이벤트 타이밍 근거)
    assert r.config_get("hz")["hz"] == "10" and r.config_get("active-expire-effort")["active-expire-effort"] == "1"
    prefix = unique("ax") + ":"
    fill(r, prefix, 50_000, size=1, px=100)
    t0 = time.time()
    while r.info("keyspace").get("db0", {}).get("expires", 0) > 0 and time.time() - t0 < 10:
        time.sleep(0.02)
    assert time.time() - t0 < 3 and r.keys(prefix + "*") == []
    st = r.info("stats")
    assert st["expired_keys_active"] > 50_000 and st["expire_cycle_cpu_milliseconds"] > 0 and "expired_stale_perc" in st


def test_replica_does_not_expire_keys_by_itself(ha):
    mp = current_master_port()
    m, s = fresh(port=mp), fresh(port=[p for p in HA_PORTS if p != mp][0])
    k = unique("repl-exp")
    m.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", 0)
    try:
        m.set(k, "v", px=100)
        time.sleep(0.05)
        assert s.exists(k) == 1 and 0 < s.pttl(k) <= 100                     # TTL 은 절대 시각으로 복제된다
        time.sleep(0.2)
        expired0 = s.info("stats")["expired_keys"]
        assert s.get(k) is None and s.exists(k) == 0 and s.ttl(k) == -2      # 복제본은 읽기엔 "만료됨" 으로 답하지만
        assert s.info("keyspace")["db0"]["keys"] == 1 and s.info("stats")["expired_keys"] == expired0   # 지우진 않는다 (마스터의 DEL 을 기다림)
        assert m.dbsize() == 1
        m.exists(k)                                                          # 마스터가 lazy 삭제 → DEL 전파
        time.sleep(0.1)
        assert m.dbsize() == 0 and s.dbsize() == 0
    finally:
        m.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", 1)
        m.delete(k)
    with pytest.raises(redis.ReadOnlyError):
        s.set(k, 1)


def test_noeviction_oom_and_volatile_fallback(r, eviction_sandbox):
    prefix = eviction_sandbox
    fill(r, prefix, 300)
    used = used_for_evict(r)
    r.config_set("maxmemory", used - 100_000)
    with pytest.raises(redis.OutOfMemoryError, match="used memory > 'maxmemory'"):
        r.set(prefix + "new", "x")                                           # noeviction: 쓰기는 OOM
    assert r.get(prefix + "0") and r.delete(prefix + "0") == 1 and r.exists(prefix + "zzz") == 0   # 읽기·DEL 은 된다
    r.config_set("maxmemory-policy", "volatile-lru")
    with pytest.raises(redis.OutOfMemoryError):
        r.set(prefix + "new", "x")                                           # volatile-*: TTL 있는 키가 없으면 noeviction 처럼
    ev0 = r.info("stats")["evicted_keys"]                                    # (INFO 도 명령이라 그 앞에서 evict 가 돈다 — 먼저 읽어 둔다)
    for i in range(1, 151):
        assert r.expire(f"{prefix}{i}", 1000)                                # EXPIRE 는 denyoom 이 아니라 OOM 중에도 된다
    r.set(prefix + "new2", "x")                                              # 이제 휘발 키들이 제물
    evicted = r.info("stats")["evicted_keys"] - ev0
    assert 80 <= evicted <= 150
    survivors = alive(r, prefix, range(1, 151))
    assert 150 <= survivors + (r.info("stats")["evicted_keys"] - ev0) <= 155  # 세는 동안 명령마다 몇 개 더 evict 될 수 있다
    r.config_set("maxmemory", used - 400_000)                                # 휘발 키를 다 지워도 못 맞추는 한도
    with pytest.raises(redis.OutOfMemoryError):
        r.set(prefix + "new3", "x")                                          # 제물이 떨어지면 다시 OOM
    assert alive(r, prefix, range(1, 151)) == 0 and alive(r, prefix, range(151, 300)) == 149


def test_approximated_lru_prefers_idle_keys(r, eviction_sandbox):
    prefix = eviction_sandbox
    fill(r, prefix, 2000)
    time.sleep(1.5)                                                          # LRU 시계 해상도가 1 초라 같은 초에 만든 키는 구분 못 한다
    for i in range(1000, 2000):
        r.get(f"{prefix}{i}")
    assert r.object("idletime", f"{prefix}0") >= 1 and r.object("idletime", f"{prefix}1500") == 0
    r.touch(f"{prefix}0")
    assert r.object("idletime", f"{prefix}0") == 0                           # TOUCH 는 값 없이 LRU 만 갱신
    used, ev0 = used_for_evict(r), r.info("stats")["evicted_keys"]
    r.config_set("notify-keyspace-events", "Ee")
    p = r.pubsub()
    p.subscribe("__keyevent@0__:evicted")
    r.config_set("maxmemory-policy", "allkeys-lru")
    r.config_set("maxmemory", used - 800_000)                                # 설정만으로는 안 지우고
    r.set(prefix + "trigger", "v")                                           # 다음 명령 앞에서 한도 아래로 내려갈 때까지 evict
    time.sleep(0.2)
    evicted = r.info("stats")["evicted_keys"] - ev0
    assert 700 <= evicted <= 800 and used_for_evict(r) <= used - 800_000
    old, new = alive(r, prefix, range(1, 1000)), alive(r, prefix, range(1000, 2000))
    assert old < 320 and new >= 975                                          # samples 5 근사 LRU: 최근 읽은 쪽은 거의 살아남는다 (실측 250~260 / 985~998)
    events = []
    while (m := p.get_message(timeout=0.2)) is not None:
        if m["type"] == "message":
            events.append(m["data"])
    mine = [e for e in events if e.startswith(prefix)]                      # 다른 모듈이 남긴 키가 섞여 지워질 수 있다
    evicted_now = r.info("stats")["evicted_keys"] - ev0                     # 이벤트를 읽는 동안의 명령들이 몇 개 더 지운다
    assert evicted - 5 <= len(mine) <= evicted_now                          # evicted 키마다 이벤트 하나 (e 클래스)
    p.close()


def test_volatile_ttl_and_lfu_and_lrm(r, eviction_sandbox):
    prefix = eviction_sandbox
    for i in range(200):
        r.set(f"{prefix}t{i}", "x" * 1000, ex=1000 + i * 10)                 # t0 이 가장 짧은 TTL
    fill(r, prefix + "p", 200)
    used = used_for_evict(r)
    r.config_set("maxmemory-policy", "volatile-ttl")
    r.config_set("maxmemory", used - 100_000)
    r.set(prefix + "trigger", "v")
    assert alive(r, prefix + "p", range(200)) == 200                         # 영구 키는 후보가 아니다
    assert alive(r, prefix + "t", range(20)) <= 5 and alive(r, prefix + "t", range(180, 200)) == 20   # 남은 TTL 짧은 순 (samples 5 근사)
    r.config_set("maxmemory", 0)
    # LFU: OBJECT FREQ 는 LFU 정책에서만, 새 키 5, 로그 증가 (factor 10: 100 회 ≈ 10, 1000 회 ≈ 18)
    k = prefix + "lfu"
    r.set(k, 1)
    with pytest.raises(redis.ResponseError, match="LFU maxmemory policy is not selected"):
        r.object("freq", k)
    r.config_set("maxmemory-policy", "allkeys-lfu")
    r.set(prefix + "lfu2", 1)
    assert r.object("freq", prefix + "lfu2") == 5                            # LFU_INIT_VAL
    for _ in range(100):
        r.get(prefix + "lfu2")
    f100 = r.object("freq", prefix + "lfu2")
    for _ in range(1000):
        r.get(prefix + "lfu2")
    f1100 = r.object("freq", prefix + "lfu2")
    assert 6 <= f100 <= 18 and f100 < f1100 <= 45                            # Morris 카운터라 확률적 (실측 7~13 / 16~27)
    with pytest.raises(redis.ResponseError, match="idle time not tracked"):
        r.object("idletime", prefix + "lfu2")
    r.config_set("lfu-log-factor", 0)
    r.set(prefix + "lfu3", 1)
    for _ in range(100):
        r.get(prefix + "lfu3")
    assert r.object("freq", prefix + "lfu3") == 105                          # factor 0 = 선형 (255 에서 포화)
    # 8.6 LRM: 읽기는 시계를 안 건드리고 쓰기만 갱신
    r.config_set("maxmemory-policy", "allkeys-lrm")
    r.set(prefix + "lrm", 1)
    time.sleep(1.1)
    r.get(prefix + "lrm")
    assert r.object("idletime", prefix + "lrm") >= 1
    r.incr(prefix + "lrm")
    assert r.object("idletime", prefix + "lrm") == 0


def test_reads_do_not_touch_lru_lfu_while_child_process(r, eviction_sandbox):
    """fork 자식(BGSAVE/AOF rewrite) 이 살아 있는 동안엔 lookup 이 LRU 시계/LFU 카운터를 갱신하지 않는다 (COW 페이지 복사를 막으려고)."""
    prefix = eviction_sandbox
    fill(r, prefix, 3000, size=100)
    k = prefix + "lru"
    r.set(k, 1)
    time.sleep(1.1)
    r.config_set("rdb-key-save-delay", 1000)                                 # 키마다 1ms → 3000 키 ≈ 3 초 동안 자식이 산다
    r.bgsave()
    wait_for(lambda: r.info("persistence")["rdb_bgsave_in_progress"] == 1, what="bgsave running")
    r.get(k)
    assert r.object("idletime", k) >= 1                                      # 읽었는데도 idle 그대로
    r.config_set("maxmemory-policy", "allkeys-lfu")
    r.set(prefix + "lfu", 1)
    for _ in range(100):
        r.get(prefix + "lfu")
    assert r.object("freq", prefix + "lfu") == 5                             # 카운터도 초기값 그대로
    r.config_set("rdb-key-save-delay", 0)
    wait_for(lambda: r.info("persistence")["rdb_bgsave_in_progress"] == 0, what="bgsave done")
    for _ in range(100):
        r.get(prefix + "lfu")
    assert r.object("freq", prefix + "lfu") >= 6                             # 자식이 끝나면 다시 센다
    r.config_set("maxmemory-policy", "allkeys-lru")
    r.get(k)
    assert r.object("idletime", k) == 0


def test_bless_protects_from_eviction_up_to_1_25x(r, eviction_sandbox):
    prefix = eviction_sandbox
    k = prefix + "b0"
    with pytest.raises(redis.ResponseError, match="no such key"):
        r.execute_command("BLESS", "SET", k, "NO-EVICT")
    fill(r, prefix + "b", 300)
    assert r.execute_command("BLESS", "GET", k) == []
    assert r.execute_command("BLESS", "SET", k, "NO-EVICT") == 1 and r.execute_command("BLESS", "SET", k, "NO-EVICT") == 0
    assert r.execute_command("BLESS", "GET", k) == ["NO-EVICT"]
    for i in range(1, 300):
        r.execute_command("BLESS", "SET", f"{prefix}b{i}", "NO-EVICT")
    assert r.info("stats")["blessed_keys"] == 300
    cursor, batch = r.execute_command("BLESS", "SCAN", 0, "NO-EVICT", "COUNT", 50)
    assert cursor != "0" and len(batch) >= 50 and all(b.startswith(prefix) for b in batch)
    fill(r, prefix + "u", 300)
    used = used_for_evict(r)
    r.config_set("maxmemory-policy", "allkeys-lru")
    r.config_set("maxmemory", used - 250_000)
    r.set(prefix + "trigger", "v")
    assert alive(r, prefix + "b", range(300)) == 300 and alive(r, prefix + "u", range(300)) < 100   # bless 된 키는 어떤 정책에서도 후보 제외
    # 후보가 전부 bless 면 evict 로 못 줄이는 상태: used 가 maxmemory 의 1.25 배가 될 때까지 쓰기 허용
    mm = int(r.config_get("maxmemory")["maxmemory"])
    n = 0
    with pytest.raises(redis.OutOfMemoryError):
        while n < 5000:
            pipe = r.pipeline(transaction=True)                              # SET+BLESS 를 MULTI 로 묶어야 사이에 evict 되지 않는다
            pipe.set(f"{prefix}o{n}", "x" * 1000)
            pipe.execute_command("BLESS", "SET", f"{prefix}o{n}", "NO-EVICT")
            pipe.execute()
            n += 1
    assert n > 100 and used_for_evict(r) / mm == pytest.approx(1.25, abs=0.01)
    assert r.execute_command("BLESS", "CLEAR", k, "NO-EVICT") == 1 and r.execute_command("BLESS", "GET", k) == []   # CLEAR 는 OOM 중에도 된다
