"""notes/15-benchmark-comparison.md 의 증거: asbench 스레드 스케일링·메모리 vs device 네임스페이스·오브젝트 크기, 파이썬 단건 vs batch vs 스레드, 서버 latencies 로 교차 확인,
Redis(redis 주제 단일 노드 127.0.0.1:16379) 와 같은 워크로드(redis-benchmark/redis-py) 및 자료구조·TTL·영속성·복제 모델 대조. Redis 가 없으면 그 테스트만 skip.
수치는 이 머신(48코어, 로컬 docker) 기준이라 단정은 비율과 자릿수로만 한다."""
import concurrent.futures as cf
import re
import socket
import subprocess
import time

import aerospike
import pytest
from aerospike_helpers.batch import records as br
from aerospike_helpers.operations import hll_operations as hop
from aerospike_helpers.operations import map_operations as mop
from aerospike_helpers.operations import operations as op

from conftest import MEM_NS, NS, info, tools, wait_for

REDIS_HOST, REDIS_PORT, REDIS_CONTAINER = "127.0.0.1", 16379, "learn-redis"


def asbench(ns, setname, *extra, seconds=3, threads=8):
    """-k 20000 S100 RU,80 기본. (write_tps, read_tps, read_p50_us, read_p99_us, write_p99_us) — hdr 누적 줄의 마지막 값으로 계산."""
    out = tools("asbench", "-h", "aerospike", "-n", ns, "-s", setname, "-k", "20000", "-o", "S100", "-w", "RU,80", "-z", str(threads), "-t", str(seconds), "--latency", *extra)
    hdr = {}
    for m in re.finditer(r"^hdr: (read|write)\s+\S+ (\d+), (\d+), (\d+), (\d+), (\d+), (\d+), (\d+), (\d+), (\d+)$", out, re.M):
        kind, sec, count, mn, mx, p50, p90, p99, p999, p9999 = m.group(1), *map(int, m.groups()[1:])
        hdr[kind] = (count / max(sec, 1), p50, p99)                                      # 마지막 줄 = 누적
    assert hdr["read"][0] > 0 and hdr["write"][0] > 0, out[-800:]
    return hdr


def test_asbench_thread_scaling_and_server_latency(client, setname):
    s = setname("15")
    low, high = asbench(NS, s, threads=2), asbench(NS, s, threads=16)
    total_low, total_high = low["read"][0] + low["write"][0], high["read"][0] + high["write"][0]
    assert total_low > 20_000 and total_high > 2 * total_low                               # 클라이언트 스레드를 늘리면 서버가 따라온다 (서버는 멀티스레드)
    assert low["read"][1] < 200 and high["read"][2] < 2_000                                # p50 수십 us, 16 스레드 p99 도 ms 아래
    for hist in ("{test}-read", "{test}-write"):                                            # 서버 쪽 확인: 슬라이스는 ticker(10초) 단위라 벤치 뒤 다음 틱까지 기다린다
        line = wait_for(lambda: (lambda v: v if float(v.split(":", 1)[1].split(",")[1]) > 1_000 else None)(info(client, f"latencies:hist={hist}")),
                        timeout=15, what=f"{hist} slice")
        unit, ops, *pcts = line.split(":", 1)[1].split(",")
        assert unit == "msec" and float(pcts[0]) < 5                                        # 서버 쪽도 >1ms 가 거의 없다


def test_memory_vs_device_namespace_and_object_size(client, setname):
    s = setname("15")
    dev, mem = asbench(NS, s), asbench(MEM_NS, s)
    assert 0.5 < dev["read"][1] / mem["read"][1] < 2.0                                      # 로컬 단일 노드에선 device(파일+페이지 캐시) 와 memory 읽기 지연이 같은 자릿수
    big = tools("asbench", "-h", "aerospike", "-n", NS, "-s", s + "_big", "-k", "5000", "-o", "S10000", "-w", "RU,80", "-z", "8", "-t", "3", "--latency")
    p50_big = int(re.findall(r"^hdr: read\s+\S+ \d+, \d+, \d+, \d+, (\d+),", big, re.M)[-1])
    assert dev["read"][1] <= p50_big < 4 * dev["read"][1]                                   # 10KB 오브젝트도 p50 이 100B 의 몇 배 안
    client.truncate(NS, s + "_big", 0)


def test_python_client_patterns(client, setname):
    s = setname("15")
    n = 3000

    def rate(fn):
        t0 = time.perf_counter()
        fn()
        return n / (time.perf_counter() - t0)

    single_put = rate(lambda: [client.put((NS, s, i), {"v": i}) for i in range(n)])
    single_get = rate(lambda: [client.get((NS, s, i)) for i in range(n)])
    batch_get = rate(lambda: [client.batch_read([(NS, s, i) for i in range(b, b + 100)]) for b in range(0, n, 100)])
    batch_put = rate(lambda: [client.batch_write(br.BatchRecords([br.Write((NS, s, i), [op.write("v", i)]) for i in range(b, b + 100)])) for b in range(0, n, 100)])

    def threaded():
        with cf.ThreadPoolExecutor(8) as pool:
            list(pool.map(lambda rng: [client.get((NS, s, i)) for i in rng], [range(j, n, 8) for j in range(8)]))

    threads_get = rate(threaded)
    assert 5_000 < single_put < 100_000 and 5_000 < single_get < 100_000                   # 단건은 왕복 지연(수십 us) 에 묶인다
    assert batch_get > 3 * single_get and batch_put > 3 * single_put                         # 100개 배치 = 왕복 1번 (+서버 병렬)
    assert threads_get > 2 * single_get                                                      # 클라이언트는 스레드 안전, 연결 풀로 병렬


def redis_available():
    try:
        with socket.create_connection((REDIS_HOST, REDIS_PORT), timeout=1):
            return True
    except OSError:
        return False


@pytest.fixture(scope="module")
def rds():
    if not redis_available():
        pytest.skip("redis 주제의 단일 노드(127.0.0.1:16379) 가 없다: cd ../redis && docker compose up -d")
    import redis

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    prefix = "learn:aerospike15:"
    yield r, prefix
    for k in r.scan_iter(prefix + "*", count=1000):
        r.delete(k)
    r.delete("key:__rand_int__")                                                              # redis-benchmark 가 남기는 키


def test_redis_same_workload(client, setname, rds):
    r, prefix = rds
    s = setname("15")
    n = 3000

    def rate(fn):
        t0 = time.perf_counter()
        fn()
        return n / (time.perf_counter() - t0)

    redis_set = rate(lambda: [r.set(f"{prefix}{i}", i) for i in range(n)])
    aero_put = rate(lambda: [client.put((NS, s, i), {"v": i}) for i in range(n)])
    redis_get = rate(lambda: [r.get(f"{prefix}{i}") for i in range(n)])
    aero_get = rate(lambda: [client.get((NS, s, i)) for i in range(n)])
    assert 0.3 < aero_put / redis_set < 3 and 0.3 < aero_get / redis_get < 3                 # 파이썬 단건은 둘 다 왕복 지연 ≈ 같은 자릿수 (수만 ops/s)

    def redis_pipeline():
        for b in range(0, n, 100):
            pipe = r.pipeline(transaction=False)
            for i in range(b, b + 100):
                pipe.get(f"{prefix}{i}")
            pipe.execute()

    redis_pipe = rate(redis_pipeline)
    aero_batch = rate(lambda: [client.batch_read([(NS, s, i) for i in range(b, b + 100)]) for b in range(0, n, 100)])
    assert redis_pipe > 3 * redis_get and aero_batch > 3 * aero_get                          # 파이프라인 ↔ 배치: 둘 다 왕복을 줄이는 수단
    # 서버 용량: redis-benchmark(8 클라이언트) vs asbench(8 스레드). Redis 는 io-threads 1 의 단일 스레드 이벤트 루프
    assert r.config_get("io-threads")["io-threads"] == "1"
    rb = subprocess.run(["docker", "exec", REDIS_CONTAINER, "redis-benchmark", "-p", "6379", "-t", "get", "-n", "100000", "-c", "8", "-d", "100", "-q"], capture_output=True, text=True).stdout
    redis_rps = float(re.findall(r"GET: ([\d.]+) requests per second", rb.replace("\r", "\n"))[-1])
    ab = asbench(NS, s + "_ab")
    aero_tps = ab["read"][0] + ab["write"][0]
    assert redis_rps > 30_000 and aero_tps > 30_000                                           # 둘 다 로컬에서 수십만 수준. 절대값은 머신 의존이라 비교는 노트에 기록
    client.truncate(NS, s + "_ab", 0)


def test_redis_data_structure_equivalents(client, setname, rds):
    r, prefix = rds
    s = setname("15")
    # 리더보드: ZSET ↔ KEY_VALUE_ORDERED 맵
    r.zadd(prefix + "lb", {"a": 10, "b": 30, "c": 20, "d": 25})
    client.operate((NS, s, "lb"), [mop.map_put_items("lb", {"a": 10, "b": 30, "c": 20, "d": 25}, {"map_order": aerospike.MAP_KEY_VALUE_ORDERED})])
    assert r.zrevrange(prefix + "lb", 0, 1, withscores=True) == [("b", 30.0), ("d", 25.0)]
    assert client.operate((NS, s, "lb"), [mop.map_get_by_rank_range("lb", -2, 2, aerospike.MAP_RETURN_KEY_VALUE)])[2]["lb"] == ["d", 25, "b", 30]   # 같은 답, 오름차순 순서
    assert r.zrevrank(prefix + "lb", "c") == 2 == client.operate((NS, s, "lb"), [mop.map_get_by_key("lb", "c", aerospike.MAP_RETURN_REVERSE_RANK)])[2]["lb"]
    # 카운터+TTL: INCR + EXPIRE NX (MULTI 로 묶어야 원자) ↔ increment 한 번 (TTL 은 쓰기 정책/셋 default-ttl)
    pipe = r.pipeline(transaction=True)
    pipe.incr(prefix + "rl")
    pipe.expire(prefix + "rl", 100, nx=True)
    assert pipe.execute() == [1, True] and r.ttl(prefix + "rl") == 100
    _, meta, bins = client.operate((NS, s, "rl"), [op.increment("n", 1), op.read("n")], policy={"ttl": 100})
    assert bins == {"n": 1} and meta["ttl"] == 100
    # TTL 덮어쓰기: Redis SET 은 TTL 을 지운다(KEEPTTL 필요) ↔ Aerospike put 은 정책 ttl 로 다시 쓴다(TTL_DONT_UPDATE 로 유지)
    r.set(prefix + "rl", 5)
    assert r.ttl(prefix + "rl") == -1
    r.set(prefix + "rl", 6, keepttl=True) if r.expire(prefix + "rl", 100) else None
    assert r.ttl(prefix + "rl") == 100
    client.put((NS, s, "rl"), {"n": 5})
    assert client.get((NS, s, "rl"))[1]["ttl"] == aerospike.TTL_NEVER_EXPIRE                 # 네임스페이스 default-ttl 0 으로 되돌아감
    client.put((NS, s, "rl"), {"n": 6}, policy={"ttl": 100})
    client.put((NS, s, "rl"), {"n": 7}, policy={"ttl": aerospike.TTL_DONT_UPDATE})
    assert client.get((NS, s, "rl"))[1]["ttl"] == 100
    # 유니크 카운트: PFADD/PFCOUNT ↔ hll_add/hll_get_count
    r.pfadd(prefix + "hll", *[f"u{i}" for i in range(1000)])
    client.operate((NS, s, "hll"), [hop.hll_add("h", [f"u{i}" for i in range(1000)], 12)])
    assert 970 <= r.pfcount(prefix + "hll") <= 1030 and 950 <= client.operate((NS, s, "hll"), [hop.hll_get_count("h")])[2]["h"] <= 1050
    # 모델 차이: Redis 는 키 공간 하나(DBSIZE)·단일 스레드·메모리 상주·RDB/AOF 선택, Aerospike 는 ns/set/record·멀티스레드·device 영속·RF 복제
    assert r.info("replication")["role"] == "master" and r.config_get("appendonly")["appendonly"] == "no" and r.config_get("maxmemory-policy")["maxmemory-policy"] == "noeviction"
    assert r.dbsize() >= 3
    ns_cfg = info(client, "get-config:context=namespace;id=test")
    assert "replication-factor=1" in ns_cfg and "storage-engine=device" in ns_cfg and "evict-used-pct=" in ns_cfg
    assert "sets" in info(client, "sets/test") or f"set={s}:" in info(client, "sets/test")
