"""13. 클라이언트와 성능: 파이프라인/연결 풀/블로킹/SLOWLOG/LATENCY/큰 키·핫 키/CLIENT */KEYS·DEL 블로킹/MONITOR/io-threads.

단일 노드(16379) 만 쓴다. 큰 키와 100 만 개 키를 만들었다 지운다 (메모리 ~200 MB). 시간 비교는 loopback 기준이라 비율로만 단정한다.
"""
import re
import threading
import time

import pytest
import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from conftest import CONTAINER, docker, fresh, wait_for

PREFIX = "learn:13:"
NO_RETRY = Retry(NoBackoff(), 0)


def cli(*args):
    return docker("exec", CONTAINER, "redis-cli", *args)


def timed(fn):
    t0 = time.perf_counter()
    out = fn()
    return time.perf_counter() - t0, out


def in_thread(fn):
    box = {}

    def run():
        try:
            box["value"] = fn()
        except Exception as e:  # noqa: BLE001
            box["error"] = e

    th = threading.Thread(target=run, daemon=True)
    th.start()
    box["thread"] = th
    return box


@pytest.fixture(scope="module", autouse=True)
def perf_sandbox(r):
    wait_for(lambda: r.info("persistence")["rdb_bgsave_in_progress"] == 0, what="no bgsave")
    yield
    r.client_unpause()
    pipe = r.pipeline(transaction=False)
    n = 0
    for k in r.scan_iter(PREFIX + "*", count=5000):
        pipe.unlink(k)
        n += 1
        if n % 5000 == 0:
            pipe.execute()
    pipe.execute()


def test_pipeline_cuts_round_trips(r):
    n = 2000
    t_single, _ = timed(lambda: [r.set(f"{PREFIX}p{i}", i) for i in range(n)])

    def pipelined():
        p = r.pipeline(transaction=False)
        for i in range(n):
            p.set(f"{PREFIX}p{i}", i)
        return p.execute()

    t_pipe, res = timed(pipelined)
    assert res == [True] * n and t_single / t_pipe > 3                        # 왕복(RTT) 을 n 번 → 1 번 (loopback 에서도 7~10 배, 실제 네트워크에선 훨씬 크다)
    c = fresh()
    c.ping()
    p = c.pipeline(transaction=False)
    for i in range(500):
        p.get(f"{PREFIX}p{i}")
    p.execute()
    info = c.client_info()                                                     # 8.x: 읽기 이벤트당 명령 수 = avg-pipeline-len-sum / cnt
    assert int(info["avg-pipeline-len-sum"]) >= 502 and int(info["avg-pipeline-len-sum"]) / int(info["avg-pipeline-len-cnt"]) > 10 and info["multi"] == -1   # MULTI 가 아니다
    c.close()


def test_connection_pool_and_maxclients(r, restore_config):
    c = fresh(max_connections=2)
    ps = c.pubsub()
    ps.subscribe(PREFIX + "ch")                                                 # 연결 1: 구독 전용
    blocked = in_thread(lambda: c.blpop(PREFIX + "nolist", 2))                 # 연결 2: 블로킹 중
    time.sleep(0.3)
    with pytest.raises(redis.exceptions.MaxConnectionsError, match="Too many connections"):   # ConnectionError 의 하위 클래스. 기본 풀은 기다리지 않고 바로 실패
        c.ping()
    blocked["thread"].join()
    assert blocked["value"] is None and c.ping() is True                       # 돌려받으면 다시 쓴다
    ps.close()
    c.close()
    bp = redis.Redis(host="127.0.0.1", port=r.connection_pool.connection_kwargs["port"], decode_responses=True,
                     connection_pool=redis.BlockingConnectionPool(host="127.0.0.1", port=r.connection_pool.connection_kwargs["port"], max_connections=1, timeout=0.3, decode_responses=True))
    ps2 = bp.pubsub()
    ps2.subscribe(PREFIX + "ch")
    t, _ = timed(lambda: pytest.raises(redis.ConnectionError, match="No connection available").__enter__() and None)
    with pytest.raises(redis.ConnectionError, match="No connection available"):
        bp.ping()                                                              # BlockingConnectionPool 은 timeout 만큼 기다렸다 실패
    ps2.close()
    bp.close()
    # 서버 쪽 한도: maxclients (연결이 넘치면 명령 응답이 에러, 접속은 끊긴다)
    restore_config("maxclients")
    cur = r.info("clients")["connected_clients"]
    r.config_set("maxclients", cur + 1)
    e1, e2 = fresh(), fresh(retry=NO_RETRY)
    rejected0 = r.info("stats")["rejected_connections"]
    assert e1.ping() is True
    with pytest.raises(redis.ConnectionError, match="max number of clients reached"):
        e2.ping()
    assert r.info("stats")["rejected_connections"] == rejected0 + 1
    r.config_set("maxclients", 10000)
    assert e2.ping() is True
    e1.close()
    e2.close()


def test_blocking_commands_timeouts_and_unblock(r):
    k = PREFIX + "bl"
    c = fresh(socket_timeout=1, retry=NO_RETRY)
    t, res = timed(lambda: c.blpop(k, 0.5))
    assert res is None and 0.4 < t < 0.9                                       # 서버 timeout 이 먼저 → None
    t, _ = timed(lambda: pytest.raises(redis.TimeoutError, c.blpop, k, 3))
    assert 0.9 < t < 1.5                                                       # socket_timeout 이 먼저 → 클라이언트가 포기하고 연결을 끊는다 (서버도 그때 푼다)
    wait_for(lambda: r.info("clients")["blocked_clients"] == 0, timeout=5)
    c2 = fresh(socket_timeout=None)
    cid = c2.client_id()
    box = in_thread(lambda: c2.blpop(k, 0))                                    # 0 = 무한 대기
    wait_for(lambda: any(x["id"] == str(cid) and "b" in x["flags"] and x["cmd"] == "blpop" for x in r.client_list()), what="blocked flag")
    assert r.info("clients")["blocked_clients"] >= 1
    assert r.client_unblock(cid) is True                                       # CLIENT UNBLOCK id [TIMEOUT]: 타임아웃처럼 None 으로 풀어 준다
    box["thread"].join(5)
    assert box["value"] is None and r.client_unblock(cid) is False             # 안 막혀 있으면 0
    box = in_thread(lambda: c2.blpop(k, 0))
    wait_for(lambda: any(x["id"] == str(cid) and "b" in x["flags"] for x in r.client_list()))
    assert r.client_unblock(cid, error=True) is True                           # ERROR 모드: 블로킹 명령이 에러를 받는다
    box["thread"].join(5)
    assert isinstance(box["error"], redis.ResponseError) and "UNBLOCKED client unblocked via CLIENT UNBLOCK" in str(box["error"])
    box = in_thread(lambda: c2.blpop(k, 0))
    wait_for(lambda: any(x["id"] == str(cid) and "b" in x["flags"] for x in r.client_list()))
    r.lpush(k, "x")
    box["thread"].join(5)
    assert box["value"] == (k, "x")                                            # 데이터가 오면 즉시 깨어난다
    c2.close()


def test_slowlog_measures_execution_time_only(r, restore_config):
    restore_config("slowlog-log-slower-than", "slowlog-max-len")
    k = PREFIX + "slow"
    r.slowlog_reset()
    r.config_set("slowlog-log-slower-than", 0)                                 # 0 = 모든 명령 기록 (-1 = 끄기), 기본 10000 µs
    r.set(k, "v")
    e = [x for x in r.slowlog_get(10) if x["command"].startswith(b"SET")][0]
    assert set(e) == {"id", "start_time", "duration", "command", "client_address", "client_name"} and e["duration"] < 10000
    r.mset({f"{PREFIX}m{i}": "v" * 200 for i in range(40)})
    e = [x for x in r.slowlog_get(10) if x["command"].startswith(b"MSET")][0]
    assert b"... (72 more bytes)" in e["command"] and e["command"].endswith(b"... (50 more arguments)")   # 인자 32 개, 인자당 128 바이트까지만
    r.config_set("slowlog-log-slower-than", 20000)
    r.slowlog_reset()
    c2 = fresh()
    c2.client_setname("learn-13-slow")
    box = in_thread(lambda: c2.execute_command("DEBUG", "SLEEP", 0.2))
    time.sleep(0.05)
    waited, _ = timed(lambda: r.get(k))
    box["thread"].join()
    assert waited > 0.1                                                        # 단일 스레드: 뒤에 줄 선 GET 도 그만큼 기다린다
    log = r.slowlog_get(10)
    assert len(log) == 1 and log[0]["command"] == b"DEBUG SLEEP 0.2" and log[0]["duration"] >= 200_000 and log[0]["client_name"] == b"learn-13-slow"
    # 기다린 GET 은 없다: SLOWLOG 는 명령 '실행' 시간만 재고 큐 대기/네트워크는 안 센다 → 느린 건 범인이지 피해자가 아니다
    r.config_set("slowlog-max-len", 2)
    for _ in range(3):
        r.execute_command("DEBUG", "SLEEP", 0.03)
    assert r.slowlog_len() == 2                                                # 링 버퍼
    c2.close()


def test_latency_monitor_and_latencystats(r, restore_config):
    restore_config("latency-monitor-threshold")
    r.latency_reset()
    r.config_set("latency-monitor-threshold", 50)                              # ms. 기본 0 = 꺼짐
    time.sleep(1 - time.time() % 1 + 0.02)                                     # 초 경계 직후에 시작해 두 샘플이 같은 초에 들어가게
    r.execute_command("DEBUG", "SLEEP", 0.1)
    r.execute_command("DEBUG", "SLEEP", 0.15)
    latest = r.latency_latest()                                                # [event, 시각, 최근 ms, 최대 ms]
    cmd = [x for x in latest if x[0] == "command"][0]
    assert cmd[2] >= 100 and cmd[3] >= 150
    assert len(r.latency_history("command")) == 1                             # 같은 초의 샘플은 하나로 합쳐진다(최대값만) → 초당 1 샘플, 160 개 링
    time.sleep(1.1)
    r.execute_command("DEBUG", "SLEEP", 0.1)
    assert len(r.latency_history("command")) == 2 and all(ms >= 100 for _, ms in r.latency_history("command"))
    assert "command" in r.execute_command("LATENCY", "DOCTOR")                # redis-py 는 latency_doctor() 를 일부러 구현하지 않았다(사람용 보고서)
    assert r.latency_reset() >= 1 and r.latency_latest() == []
    ls = r.info("latencystats")                                                # 7.0+: 명령별 지연 백분위 (서버 시작/CONFIG RESETSTAT 이후 누적)
    assert ls["latency_percentiles_usec_debug"]["p99.9"] >= 90_000 and ls["latency_percentiles_usec_get"]["p50"] < 1000
    assert r.info("commandstats")["cmdstat_debug"]["usec_per_call"] > 1000


def test_bigkeys_memkeys_keystats_hotkeys(r, restore_config):
    restore_config("maxmemory-policy")
    r.config_set("maxmemory-policy", "allkeys-lfu")                           # redis-cli --hotkeys 는 OBJECT FREQ 를 쓰므로 LFU 가 필요하다. 키도 이 정책 아래서 만든다
    big_list, big_str = PREFIX + "biglist", PREFIX + "bigstr"
    p = r.pipeline(transaction=False)
    for i in range(0, 20000, 5000):
        p.rpush(big_list, *range(i, i + 5000))
    p.set(big_str, "x" * 1_000_000)
    p.execute()
    pat = ("--pattern", PREFIX + "*")
    out = cli("--bigkeys", *pat)                                               # 타입별 '원소 수' 기준 (SCAN + TYPE + LLEN/STRLEN…, 비차단)
    assert f'Biggest   list found "{big_list}" has 20000 items' in out and f'Biggest string found "{big_str}" has 1000000 bytes' in out
    out = cli("--memkeys", *pat)                                               # MEMORY USAGE 기준 (바이트)
    m = re.search(rf'Biggest string found "{re.escape(big_str)}" has (\d+) bytes', out)
    assert m and int(m.group(1)) >= 1_000_000
    out = cli("--keystats", *pat)                                              # 7.4+: 둘을 합친 보고서
    assert "Top 10 key sizes" in out and big_str in out and big_list in out
    # 8.6+ HOTKEYS: 서버가 키별 CPU 시간/네트워크 바이트 상위 K 를 추적한다 (샘플링 가능)
    assert r.execute_command("HOTKEYS", "START", "METRICS", 2, "CPU", "NET", "COUNT", 3) == "OK"
    for _ in range(200):
        r.get(big_str)
    for _ in range(50):
        r.lrange(big_list, 0, -1)
    for _ in range(500):
        r.get(PREFIX + "small")
    got = r.execute_command("HOTKEYS", "GET")[0]
    assert got["tracking-active"] == 1 and got["by-net-bytes"][0] == big_str and got["by-net-bytes"][1] >= 200_000_000   # 1 MB × 200
    assert got["by-cpu-time-us"][0] == big_list                               # 20000 원소 LRANGE 가 CPU 를 가장 많이 쓴다
    assert r.execute_command("HOTKEYS", "STOP") == "OK" and r.execute_command("HOTKEYS", "GET")[0]["tracking-active"] == 0
    r.execute_command("HOTKEYS", "RESET")
    for _ in range(300):
        r.get(big_str)
    out = cli("--hotkeys", *pat)
    hot = re.findall(r'hot key found with counter: (\d+)\tkeyname: "([^"]+)"', out)   # 카운터 내림차순 보고
    assert hot[0][1] == big_str and int(hot[0][0]) > int(hot[1][0])
    assert r.object("freq", big_str) >= 10                                     # LFU 카운터(로그 스케일) 로 고른다


def test_client_list_kill_pause_notouch(r):
    c = fresh()
    c.client_setname("learn-13-victim")
    cid = c.client_id()
    me = [x for x in r.client_list() if x["name"] == "learn-13-victim"][0]
    assert me["id"] == str(cid) and me["lib-name"] == "redis-py" and me["resp"] == "3" and me["cmd"] == "client|id" and me["user"] == "default"
    assert r.client_kill_filter(_id=cid) == 1 and r.client_kill_filter(_id=cid) == 0
    assert c.client_id() != cid                                                # redis-py 는 끊긴 연결을 조용히 다시 맺는다 (CLIENT KILL 은 그 연결의 상태만 지운다)
    # CLIENT PAUSE WRITE: 쓰기(와 만료/eviction) 만 멈추고 읽기는 된다 → 무중단 failover/스위치용
    k = PREFIX + "pause"
    assert r.client_pause(1500, all=False) is True
    t_get, _ = timed(lambda: r.get(k))
    t_set, _ = timed(lambda: r.set(k, 1))
    assert t_get < 0.2 and t_set > 1.0
    r.client_pause(10000, all=False)
    box = in_thread(lambda: timed(lambda: r.set(k, 2))[0])
    time.sleep(0.3)
    assert r.client_unpause() == "OK"                                           # redis-py 가 bool 로 안 바꾼다
    box["thread"].join(5)
    assert 0.3 <= box["value"] < 1.5                                           # UNPAUSE 로 바로 푼다
    # CLIENT NO-TOUCH: 이 연결의 읽기는 LRU/LFU 를 건드리지 않는다 (관리용 스캔이 eviction 순서를 망치지 않게)
    assert c.client_no_touch("ON") == "OK"                                     # 인자는 ON|OFF 문자열 그대로
    r.set(k, "v")
    time.sleep(1.1)
    c.get(k)
    assert r.object("idletime", k) >= 1
    r.get(k)
    assert r.object("idletime", k) == 0
    c.close()


def test_keys_and_del_block_everyone(r, restore_config):
    restore_config("lazyfree-lazy-user-del")
    t_pop, _ = timed(lambda: r.execute_command("DEBUG", "POPULATE", 1_000_000, PREFIX + "pop", 10))   # learn:13:pop:0 … 100 만 개
    assert r.dbsize() >= 1_000_000
    probe = fresh()

    def ping_during(fn):
        box = in_thread(lambda: timed(fn)[0])
        time.sleep(0.02)
        t_ping, _ = timed(probe.ping)
        box["thread"].join()
        return box["value"], t_ping

    t_keys, ping_wait = ping_during(lambda: r.keys(PREFIX + "pop:9999*"))
    assert t_keys > 0.05 and ping_wait > 0.5 * t_keys                          # KEYS 는 전체 키 공간을 훑는 동안 모든 클라이언트를 막는다
    t_scan, ping_wait = ping_during(lambda: list(r.scan_iter(match=PREFIX + "pop:9999*", count=2000)))
    assert t_scan > t_keys and ping_wait < 0.05                                # SCAN 은 더 오래 걸리지만 조각조각이라 다른 클라이언트가 끼어든다
    # 큰 키 삭제: DEL 은 동기 해제(크기에 비례해 막힘), UNLINK 는 백그라운드 스레드
    hashes = [PREFIX + f"bighash{i}" for i in range(3)]
    for h in hashes:
        p = r.pipeline(transaction=False)
        for i in range(0, 300_000, 10_000):
            p.hset(h, mapping={f"f{j}": "v" for j in range(i, i + 10_000)})
        p.execute()
    freed0 = r.info("memory")["lazyfreed_objects"]
    t_del, _ = timed(lambda: r.delete(hashes[0]))
    t_unlink, _ = timed(lambda: r.unlink(hashes[1]))
    assert t_del > 0.01 and t_unlink < 0.005 and t_del / t_unlink > 5
    wait_for(lambda: r.info("memory")["lazyfreed_objects"] == freed0 + 1 and r.info("memory")["lazyfree_pending_objects"] == 0)
    r.config_set("lazyfree-lazy-user-del", "yes")                              # DEL 을 UNLINK 처럼 (6.0+)
    t_del2, _ = timed(lambda: r.delete(hashes[2]))
    assert t_del2 < 0.005
    wait_for(lambda: r.info("memory")["lazyfreed_objects"] == freed0 + 2)
    p = r.pipeline(transaction=False)                                          # 정리: 100 만 개도 UNLINK 파이프라인으로 (FLUSHALL 은 서버 전체라 쓰지 않는다)
    for i in range(1_000_000):
        p.unlink(f"{PREFIX}pop:{i}")
        if i % 10_000 == 9_999:
            p.execute()
    p.execute()
    assert r.exists(PREFIX + "pop:0") == 0


def test_monitor_cost_io_threads_benchmark(r):
    mc = fresh()
    mon = mc.monitor()
    k = PREFIX + "mon"
    with mon as m:
        r.set(k, 1)
        first = next(m.listen())
        assert first["command"].startswith(f"SET {k} 1") and first["client_type"] == "tcp"   # 모든 클라이언트의 모든 명령이 실시간으로 복사된다
        me = [x for x in r.client_list() if "O" in x["flags"]]
        assert len(me) == 1 and me[0]["cmd"] == "monitor"
        p = r.pipeline(transaction=False)
        for i in range(20000):
            p.set(k, i)
        p.execute()
        def monitor_bytes():
            x = [x for x in r.client_list() if "O" in x["flags"]][0]
            return int(x["tot-net-out"]) + int(x["omem"])
        wait_for(lambda: monitor_bytes() >= 20000 * 40)                        # 명령마다 ~40+ 바이트를 MONITOR 연결로 더 쓴다 (client_list 값은 전부 문자열)
    mc.close()
    assert r.config_get("io-threads")["io-threads"] == "1" and r.info("server")["io_threads_active"] == 0
    with pytest.raises(redis.ResponseError, match="can't set immutable config"):
        r.config_set("io-threads", 4)                                          # 재시작 필요. 명령 실행은 여전히 메인 스레드, I/O 만 나눈다
    out = docker("exec", CONTAINER, "redis-benchmark", "-q", "-n", "20000", "-t", "set,get", "-P", "16", "-c", "8", "-r", "1000", "--threads", "2")
    rps = {m.group(1): float(m.group(2)) for m in re.finditer(r"^(SET|GET): ([\d.]+) requests per second", out, re.M)}
    pipe = r.pipeline(transaction=False)                                       # 벤치마크가 남긴 key:000000000NNN 정리 (-r 1000)
    for k in r.scan_iter("key:0000*", count=5000):
        pipe.unlink(k)
    pipe.execute()
    assert set(rps) == {"SET", "GET"} and all(v > 10_000 for v in rps.values())   # -P 파이프라인 깊이, -c 동시 연결, -r 키 범위(랜덤), --threads 벤치 클라이언트 스레드
