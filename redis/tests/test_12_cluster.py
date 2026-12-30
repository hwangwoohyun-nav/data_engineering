"""12. Cluster: 슬롯/리다이렉션/클라이언트/슬롯 이동/failover.

docker-compose.cluster.yml 의 6 노드(마스터 3 + 복제본 3, 127.0.0.1:17100~17105) 를 쓴다. 컨테이너를 kill 하므로 모듈이 끝나면 전부
되살리고 cluster_state:ok 를 기다린다. 모듈 안 테스트는 순서대로 실행되고 상태를 공유한다 (failover 뒤엔 마스터 배치가 바뀐다).
"""
import collections
import threading
import time

import pytest
import redis
from redis.cluster import LoadBalancingStrategy, RedisCluster
from redis.backoff import NoBackoff
from redis.crc import key_slot
from redis.retry import Retry

from conftest import CLUSTER_CONTAINERS, CLUSTER_PORTS, docker, fresh, wait_for

PREFIX = "learn:12:"
CONTAINER = dict(zip(CLUSTER_PORTS, CLUSTER_CONTAINERS))


def node(port, **kw):
    return fresh(port=port, **kw)


def to_dict(x):
    return x if isinstance(x, dict) else {x[i]: x[i + 1] for i in range(0, len(x), 2)}


def shards(port=None):
    """CLUSTER SHARDS → [{"slots": [(start, end), …], "master": port, "replicas": [port…], "master_id": id}]"""
    ports = [port] if port else CLUSTER_PORTS
    for p in ports:
        try:
            raw = node(p, socket_connect_timeout=1).execute_command("CLUSTER", "SHARDS")
            break
        except (redis.ConnectionError, redis.TimeoutError):
            continue
    else:
        raise AssertionError("살아 있는 노드가 없음")
    out = []
    for sh in raw:
        sh = to_dict(sh)
        nodes = [to_dict(n) for n in sh["nodes"]]
        master = [n for n in nodes if n["role"] == "master" and n["health"] == "online"] or [n for n in nodes if n["role"] == "master"]   # 승격 직후엔 죽은 옛 마스터도 role master(health fail) 로 남아 있다
        out.append({"slots": [(sh["slots"][i], sh["slots"][i + 1]) for i in range(0, len(sh["slots"]), 2)],
                    "master": master[0]["port"] if master else None, "master_id": master[0]["id"] if master else None,
                    "replicas": [n["port"] for n in nodes if n["role"] == "replica"], "health": {n["port"]: n["health"] for n in nodes}})
    return out


def owner(slot, port=None):
    for sh in shards(port):
        if any(a <= slot <= b for a, b in sh["slots"]):
            return sh
    raise AssertionError(f"slot {slot} 의 주인이 없음")


def cluster_info(port):
    return node(port).execute_command("CLUSTER INFO")                         # 한 토큰 → redis-py 가 dict 로 파싱 (값은 문자열)


def healthy():
    try:
        for p in CLUSTER_PORTS:
            if cluster_info(p)["cluster_state"] != "ok":
                return False
        sh = shards()
        if not (len(sh) == 3 and all(s["master"] and s["replicas"] and all(h == "online" for h in s["health"].values()) for s in sh)):
            return False
        for s in sh:                                                           # 복제본이 전체 동기를 끝내고(로딩 포함) offset 을 따라잡아야 WAIT 가 센다
            r = node(s["master"]).info("replication")
            if r["connected_slaves"] != len(s["replicas"]) or any(r[f"slave{i}"]["state"] != "online" for i in range(r["connected_slaves"])):
                return False
            for rp in s["replicas"]:
                x = node(rp).info("replication")
                if x["master_link_status"] != "up" or x["master_sync_in_progress"] != 0 or r["master_repl_offset"] - x["slave_repl_offset"] > 200:
                    return False
        return True
    except (redis.ConnectionError, redis.TimeoutError):
        return False


@pytest.fixture(scope="module")
def rc(cluster):
    c = RedisCluster(host="127.0.0.1", port=CLUSTER_PORTS[0], decode_responses=True, socket_timeout=3)
    yield c
    c.close()


@pytest.fixture(scope="module", autouse=True)
def cluster_sandbox(cluster):
    wait_for(healthy, timeout=60, what="healthy cluster")
    yield
    for c in CLUSTER_CONTAINERS:
        docker("start", c)
    for p in CLUSTER_PORTS:
        wait_for(lambda p=p: node(p, socket_connect_timeout=1).ping(), timeout=30, what="node up")
        node(p).config_set("cluster-require-full-coverage", "yes")
    wait_for(healthy, timeout=90, what="healthy cluster")
    c = RedisCluster(host="127.0.0.1", port=CLUSTER_PORTS[0], decode_responses=True)
    for k in c.keys(PREFIX + "*", target_nodes=RedisCluster.PRIMARIES):
        c.delete(k)
    c.close()


def test_slots_topology_and_hash_tags(cluster, rc):
    info = cluster_info(CLUSTER_PORTS[0])
    assert info["cluster_state"] == "ok" and info["cluster_slots_assigned"] == "16384" and info["cluster_known_nodes"] == "6" and info["cluster_size"] == "3"
    sh = shards()
    assert len(sh) == 3 and all(len(s["replicas"]) == 1 for s in sh)
    ranges = sorted(r for s in sh for r in s["slots"])
    assert sum(b - a + 1 for a, b in ranges) == 16384 and all(ranges[i][1] < ranges[i + 1][0] for i in range(len(ranges) - 1))   # 빠짐/겹침 없음
    nodes_txt = node(CLUSTER_PORTS[0]).execute_command("CLUSTER", "NODES")
    lines = [l.split() for l in nodes_txt.splitlines()]
    assert len(lines) == 6 and sum("master" in l[2] for l in lines) == 3 and sum("slave" in l[2] for l in lines) == 3
    assert all("@" in l[1] and int(l[1].split("@")[1]) == int(l[1].split(":")[1].split("@")[0]) + 10000 for l in lines)   # 버스 포트 = 포트 + 10000
    myid = node(CLUSTER_PORTS[0]).execute_command("CLUSTER", "MYID")
    assert [l for l in lines if "myself" in l[2]][0][0] == myid and len(myid) == 40
    assert node(CLUSTER_PORTS[0]).execute_command("CLUSTER", "MYSHARDID") != myid
    # 슬롯 = CRC16(key) mod 16384, 해시태그 {…} 가 있으면 그 안만 해시한다
    for k in ("user:42:name", "user:{42}:name", "42", "{}x", "{{a}}b", "a{b}c{d}"):
        assert node(CLUSTER_PORTS[0]).execute_command("CLUSTER", "KEYSLOT", k) == key_slot(k.encode()) == rc.keyslot(k)
    assert rc.keyslot("user:{42}:name") == rc.keyslot("42") == rc.keyslot("order:{42}") != rc.keyslot("user:42:name")
    assert rc.keyslot("{}x") == key_slot(b"{}x") and rc.keyslot("{{a}}b") == rc.keyslot("{a") and rc.keyslot("a{b}c{d}") == rc.keyslot("b")   # 빈 태그는 무시, 첫 { 와 그 다음 } 사이("{a")
    with pytest.raises(redis.ResponseError, match="SELECT is not allowed in cluster mode"):
        node(CLUSTER_PORTS[0]).execute_command("SELECT", 1)                   # DB 0 만
    check = docker("exec", CLUSTER_CONTAINERS[0], "redis-cli", "--cluster", "check", f"127.0.0.1:{CLUSTER_PORTS[0]}")
    assert "[OK] All 16384 slots covered." in check and "[OK] All nodes agree about slots configuration." in check


def test_moved_crossslot_and_readonly_replica(cluster):
    k = PREFIX + "{m}"
    slot = key_slot(k.encode())
    own = owner(slot)
    other = [s for s in shards() if s["master"] != own["master"]][0]
    assert node(own["master"]).set(k, "v") is True
    with pytest.raises(redis.exceptions.MovedError) as e:                     # 다른 마스터에 보내면 "거기로 가라" 만 한다 (대신 처리해 주지 않는다)
        node(other["master"]).get(k)
    assert (e.value.slot_id, e.value.host, e.value.port) == (slot, "127.0.0.1", own["master"])
    rep = node(own["replicas"][0])
    with pytest.raises(redis.exceptions.MovedError):
        rep.get(k)                                                             # 복제본도 기본은 MOVED
    assert rep.execute_command("READONLY") is True and rep.get(k) == "v"      # READONLY 연결은 자기 마스터 슬롯의 읽기를 허용
    with pytest.raises(redis.exceptions.MovedError):
        rep.set(k, 1)                                                          # 쓰기는 여전히 마스터로
    assert rep.execute_command("READWRITE") is True
    m = node(own["master"])
    k2 = PREFIX + "{m}:2"
    assert key_slot(k2.encode()) == slot and m.mset({k: 1, k2: 2}) and m.mget(k, k2) == ["1", "2"]   # 같은 해시태그 = 같은 슬롯 → 다중 키 OK
    k3 = PREFIX + "other"
    assert key_slot(k3.encode()) != slot
    with pytest.raises(redis.exceptions.ClusterCrossSlotError, match="Keys in request don't hash to the same slot"):
        m.mget(k, k3)
    with pytest.raises(redis.exceptions.ClusterCrossSlotError):
        m.eval("return 1", 2, k, k3)                                            # Lua/MULTI 도 한 슬롯 안에서만
    own3 = owner(key_slot(k3.encode()))
    p = m.pipeline(transaction=True)
    p.set(k, 1)
    p.set(k3, 1)
    with pytest.raises(redis.exceptions.MovedError if own3["master"] != own["master"] else redis.exceptions.ClusterCrossSlotError):
        p.execute()
    assert m.execute_command("CLUSTER", "COUNTKEYSINSLOT", slot) == 2 and sorted(m.execute_command("CLUSTER", "GETKEYSINSLOT", slot, 10)) == [k, k2]
    assert m.execute_command("CLUSTER", "SLOT-STATS", "SLOTSRANGE", slot, slot) == [[slot, {"key-count": 2}]]   # 8.0+: 슬롯별 키 수(설정하면 CPU/네트워크도)
    m.delete(k, k2)


def test_redis_py_cluster_client_and_sharded_pubsub(cluster, rc):
    nodes = rc.get_nodes()
    assert sorted(n.port for n in nodes) == CLUSTER_PORTS and sum(n.server_type == "primary" for n in nodes) == 3
    assert len(rc.nodes_manager.slots_cache) == 16384                         # 슬롯 → 노드 캐시. MOVED 를 받으면 갱신
    k = PREFIX + "c"
    assert rc.set(k, "v") is True and rc.get(k) == "v"
    assert rc.nodes_manager.slots_cache[rc.keyslot(k)][0].port == owner(rc.keyslot(k))["master"]
    with pytest.raises(redis.exceptions.RedisClusterException, match="MGET - all keys must map to the same key slot"):
        rc.mget(k, PREFIX + "c2")
    assert rc.mget_nonatomic(k, PREFIX + "c2") == ["v", None]                  # 슬롯별로 나눠 보낸다 (원자적이지 않다)
    assert rc.mset({PREFIX + "{t}:1": 1, PREFIX + "{t}:2": 2}) and rc.mget(PREFIX + "{t}:1", PREFIX + "{t}:2") == ["1", "2"]
    pipe = rc.pipeline()                                                       # 클러스터 파이프라인: 노드별로 나눠 보내고 순서대로 합친다. MULTI 가 아니다
    pipe.set(PREFIX + "p1", 1)
    pipe.set(PREFIX + "p2", 2)
    pipe.get(PREFIX + "p1")
    assert pipe.execute() == [True, True, "1"]
    assert rc.dbsize(target_nodes=RedisCluster.ALL_NODES) and set(rc.keys(PREFIX + "*", target_nodes=RedisCluster.PRIMARIES)) >= {k, PREFIX + "p1", PREFIX + "p2"}
    # 복제본 읽기: load_balancing_strategy (read_from_replicas 는 deprecated). READONLY 를 보내고 GET 을 마스터/복제본에 번갈아 보낸다
    own = owner(rc.keyslot(k))
    rr = RedisCluster(host="127.0.0.1", port=CLUSTER_PORTS[0], decode_responses=True, load_balancing_strategy=LoadBalancingStrategy.ROUND_ROBIN_REPLICAS)
    try:
        before = node(own["replicas"][0]).info("commandstats").get("cmdstat_get", {}).get("calls", 0)
        for _ in range(20):
            assert rr.get(k) == "v"
        assert node(own["replicas"][0]).info("commandstats")["cmdstat_get"]["calls"] - before == 20
    finally:
        rr.close()
    # sharded pub/sub: 채널도 슬롯에 매핑되어 그 샤드 안에서만 전달된다. 일반 PUBLISH 는 클러스터 버스로 모든 노드에 퍼진다
    ch = PREFIX + "ch"
    cown = owner(rc.keyslot(ch))
    ps = rc.pubsub()
    ps.ssubscribe(ch)
    assert ps.get_sharded_message(timeout=1)["type"] == "ssubscribe"
    assert rc.spublish(ch, "hi") == 1
    assert ps.get_sharded_message(timeout=1)["data"] == "hi"
    wrong = [s for s in shards() if s["master"] != cown["master"]][0]["master"]
    with pytest.raises(redis.exceptions.MovedError):
        node(wrong).execute_command("SPUBLISH", ch, "x")
    ps.close()
    gp = node(wrong).pubsub()
    gp.subscribe(ch)
    assert gp.get_message(timeout=1)["type"] == "subscribe"
    assert node(cown["master"]).publish(ch, "broadcast") == 0                   # 받은 수는 그 노드 기준 (구독자는 다른 노드에)
    assert wait_for(lambda: gp.get_message(timeout=0.5), timeout=5)["data"] == "broadcast"
    gp.close()
    rc.delete(k, PREFIX + "{t}:1", PREFIX + "{t}:2", PREFIX + "p1", PREFIX + "p2")


def test_slot_migration_legacy_ask_and_atomic(cluster, rc):
    k = PREFIX + "{mig}"
    slot = key_slot(k.encode())
    src = owner(slot)
    dst = [s for s in shards() if s["master"] != src["master"]][0]
    a, b = node(src["master"]), node(dst["master"])
    a.set(k, "v")
    migrated = False
    # (1) 전통 방식: IMPORTING/MIGRATING 상태 → MIGRATE 로 키 이동 → SETSLOT NODE. 그 사이 없는 키는 ASK 로 임시 리다이렉션
    try:
        assert b.execute_command("CLUSTER", "SETSLOT", slot, "IMPORTING", src["master_id"]) == "OK"
        assert a.execute_command("CLUSTER", "SETSLOT", slot, "MIGRATING", dst["master_id"]) == "OK"
        assert f"[{slot}-<-{src['master_id']}]" in b.execute_command("CLUSTER", "NODES") and f"[{slot}->-{dst['master_id']}]" in a.execute_command("CLUSTER", "NODES")
        assert a.get(k) == "v"                                                 # 아직 있는 키는 원래 노드가 처리
        with pytest.raises(redis.exceptions.AskError) as e:                   # 없는 키는 "목적지에 ASKING 하고 물어봐" (일회성, 슬롯 맵은 안 바뀜)
            a.get(PREFIX + "{mig}:absent")
        assert (e.value.slot_id, e.value.port) == (slot, dst["master"])
        with pytest.raises(redis.exceptions.MovedError):
            b.get(PREFIX + "{mig}:absent")                                      # ASKING 없이 가면 목적지는 아직 주인이 아니라 MOVED
        p = b.pipeline(transaction=False)
        p.execute_command("ASKING")
        p.get(PREFIX + "{mig}:absent")
        assert p.execute() == [True, None]
        assert a.execute_command("MIGRATE", "127.0.0.1", dst["master"], "", 0, 5000, "KEYS", k) == "OK"   # 직렬화해 보내고 원본 삭제
        migrated = True
        assert a.execute_command("CLUSTER", "COUNTKEYSINSLOT", slot) == 0
        with pytest.raises(redis.exceptions.AskError):
            a.get(k)
        p = b.pipeline(transaction=False)
        p.execute_command("ASKING")
        p.get(k)
        assert p.execute() == [True, "v"]
    finally:
        for n in (b, a):
            if migrated:
                n.execute_command("CLUSTER", "SETSLOT", slot, "NODE", dst["master_id"])   # 목적지 먼저, 그다음 원본 (epoch 충돌 방지)
            else:
                n.execute_command("CLUSTER", "SETSLOT", slot, "STABLE")
    with pytest.raises(redis.exceptions.MovedError) as e:
        a.get(k)
    assert e.value.port == dst["master"]
    wait_for(lambda: all(owner(slot, p)["master"] == dst["master"] for p in CLUSTER_PORTS if p not in ()), timeout=15, what="gossip")
    assert rc.get(k) == "v"                                                    # MOVED 를 받고 슬롯 캐시를 갱신한다
    assert rc.nodes_manager.slots_cache[slot][0].port == dst["master"]
    # (2) 8.2+ 원자적 슬롯 이동: 목적지에서 CLUSTER MIGRATION IMPORT 하면 서버끼리 스냅샷+증분 복제로 옮기고 마지막에 잠깐 쓰기를 멈춘 뒤 소유권을 넘긴다. ASK 가 없다
    task = a.execute_command("CLUSTER", "MIGRATION", "IMPORT", slot, slot)   # 원래 주인으로 되돌린다
    assert len(task) == 40
    st = wait_for(lambda: [to_dict(t) for t in a.execute_command("CLUSTER", "MIGRATION", "STATUS", "ID", task) if to_dict(t)["state"] == "completed"], timeout=15, what="migration completed")[0]
    assert st["operation"] == "import" and st["slots"] == f"{slot}-{slot}" and st["source"] == dst["master_id"] and st["dest"] == src["master_id"]
    assert st["phase"] == "incremental" and st["snapshot_total_keys"] == 1 and st["last_error"] == ""
    peer = [to_dict(t) for t in b.execute_command("CLUSTER", "MIGRATION", "STATUS", "ID", task)][0]
    assert peer["operation"] == "migrate" and peer["state"] == "completed" and peer["write_pause_ms"] >= 0   # 원본 쪽 작업: 마지막에 쓰기를 멈춘 시간
    wait_for(lambda: all(owner(slot, p)["master"] == src["master"] for p in CLUSTER_PORTS), timeout=15, what="gossip back")
    assert a.get(k) == "v" and b.execute_command("CLUSTER", "COUNTKEYSINSLOT", slot) == 0
    with pytest.raises(redis.exceptions.MovedError):
        b.get(k)
    assert rc.get(k) == "v"
    rc.delete(k)


def test_master_kill_replica_promotion(cluster, rc):
    k = PREFIX + "{fo}"
    victim = owner(rc.keyslot(k))
    others = [s["master"] for s in shards() if s["master"] != victim["master"]]
    raw = RedisCluster(host="127.0.0.1", port=CLUSTER_PORTS[0], decode_responses=True, socket_timeout=3, retry=Retry(NoBackoff(), 0))   # 재시도 없음: 오류를 그대로 본다
    keys = [k] + [PREFIX + f"fo{i}" for i in range(20)]
    clients = {"default": rc, "raw": raw}
    results = {n: collections.Counter() for n in clients}
    errs = {n: collections.defaultdict(collections.Counter) for n in clients}
    stop = threading.Event()

    def writer(name):
        c = clients[name]
        while not stop.is_set():
            for kk in keys:
                try:
                    c.incr(kk)
                except Exception as e:  # noqa: BLE001
                    errs[name][kk][type(e).__name__] += 1
                else:
                    results[name][kk] += 1
            time.sleep(0.005)

    threads = [threading.Thread(target=writer, args=(n,), daemon=True) for n in clients]
    for th in threads:
        th.start()
    try:
        time.sleep(1)
        epoch0 = int(cluster_info(others[0])["cluster_current_epoch"])
        t0 = time.monotonic()
        docker("kill", CONTAINER[victim["master"]])
        wait_for(lambda: owner(rc.keyslot(k), others[0])["master"] == victim["replicas"][0], timeout=30, what="replica promoted")
        t_promoted = time.monotonic() - t0
        wait_for(lambda: all(cluster_info(p)["cluster_state"] == "ok" for p in others), timeout=20, what="state ok")
        time.sleep(1)
    finally:
        stop.set()
        for th in threads:
            th.join()
    raw.close()
    assert 3 < t_promoted < 15                                                 # node-timeout 3초(PFAIL→FAIL) + 선출 지연 (실측 ~5초)
    info = cluster_info(others[0])
    assert int(info["cluster_current_epoch"]) > epoch0 and int(cluster_info(victim["replicas"][0])["cluster_my_epoch"]) == int(info["cluster_current_epoch"])   # 승격 = 새 configEpoch
    new = owner(rc.keyslot(k), others[0])
    assert new["master"] == victim["replicas"][0] and new["replicas"] == [] and new["slots"] == victim["slots"]
    victim_keys = [kk for kk in keys if owner(rc.keyslot(kk), others[0])["master"] == new["master"]]
    other_keys = [kk for kk in keys if kk not in victim_keys]
    assert victim_keys and other_keys
    total = {kk: int(rc.get(kk)) for kk in keys}
    # 재시도 없는 클라이언트: 죽은 샤드의 키는 ConnectionError, FAIL 확정 → 승격 사이(~1초) 엔 다른 샤드의 키도 CLUSTERDOWN (cluster-require-full-coverage yes)
    flat_raw = collections.Counter()
    for kk in keys:
        flat_raw.update(errs["raw"][kk])
    assert set(flat_raw) <= {"ConnectionError", "TimeoutError", "ClusterDownError"} and flat_raw["ConnectionError"] > 0, flat_raw
    assert all(errs["raw"][kk]["ConnectionError"] > 0 for kk in victim_keys) and any(errs["raw"][kk]["ClusterDownError"] > 0 for kk in other_keys), dict(errs["raw"])
    # 기본 클라이언트(retry 10회, 지수 백오프 + 토폴로지 갱신) 는 failover 를 거의 숨긴다: 호출이 몇 초 막힐 뿐 오류는 0~1 건
    assert sum(sum(v.values()) for v in errs["default"].values()) <= 2, dict(errs["default"])
    assert all(set(v) <= {"ConnectionError", "TimeoutError", "ClusterDownError"} for v in errs["default"].values())
    # 카운터 = 두 클라이언트의 성공 수: 다른 샤드는 정확히 같고, 죽은 샤드는 ack 뒤 복제 전 유실(-) 또는 응답 못 받은 재시도의 중복 적용(+) 이 몇 건 있을 수 있다
    assert all(total[kk] == results["default"][kk] + results["raw"][kk] for kk in other_keys)
    assert all(abs(total[kk] - results["default"][kk] - results["raw"][kk]) <= 5 for kk in victim_keys)
    assert rc.nodes_manager.slots_cache[rc.keyslot(k)][0].port == new["master"]   # 클라이언트는 MOVED/오류 뒤 토폴로지를 다시 읽는다
    log = docker("logs", "--since", "60s", CONTAINER[new["master"]])
    assert "Start of election delayed" in log and "Failover election won: I'm the new master" in log and "configEpoch set to" in log
    # 옛 마스터가 돌아오면 새 마스터의 복제본이 된다 (nodes.conf 에 자기 슬롯이 있어도 더 높은 configEpoch 에 진다)
    docker("start", CONTAINER[victim["master"]])
    wait_for(lambda: owner(rc.keyslot(k))["replicas"] == [victim["master"]], timeout=30, what="old master demoted")
    wait_for(healthy, timeout=30)
    assert node(victim["master"]).info("replication")["master_port"] == new["master"]
    assert "Configuration change detected. Reconfiguring myself as a replica of" in docker("logs", "--since", "40s", CONTAINER[victim["master"]])
    rc.delete(*keys)


def test_whole_shard_down_without_full_coverage(cluster, rc):
    k = PREFIX + "{down}"
    victim = owner(rc.keyslot(k))
    alive = [p for p in CLUSTER_PORTS if p not in (victim["master"], *victim["replicas"])]
    other_key = next(PREFIX + f"up{i}" for i in range(100) if owner(rc.keyslot(PREFIX + f"up{i}"))["master"] != victim["master"])
    rc.set(k, 1)
    rc.set(other_key, 1)
    for p in (victim["master"], *victim["replicas"]):
        wait_for(lambda: node(p).info("persistence")["rdb_bgsave_in_progress"] == 0, what="no bgsave")   # save 규칙의 BGSAVE 와 겹치면 "Background save already in progress"
        node(p).save()                                                         # 여기까지는 디스크에 있다 (RDB 만, AOF 없음)
    k2 = k + ":after-save"
    assert rc.set(k2, 1) and node(victim["master"]).wait(1, 5000) == 1         # 복제본까지 갔지만 둘 다 메모리에만
    for p in CLUSTER_PORTS:
        node(p).config_set("cluster-require-full-coverage", "no")             # 일부 슬롯이 죽어도 나머지는 서비스
    try:
        for p in (victim["master"], *victim["replicas"]):
            docker("kill", CONTAINER[p])
        flags = lambda: node(alive[0]).execute_command("CLUSTER", "NODES").split(f"127.0.0.1:{victim['master']}@")[1].split()[1].split(",")   # noqa: E731
        seen = []
        wait_for(lambda: seen.append(flags()) or {"fail?", "fail"} & set(seen[-1]), timeout=10, what="PFAIL/FAIL flag")   # node-timeout 동안 응답 없음 = 주관적(PFAIL, fail?). 다른 마스터의 가십이 먼저 와 있으면 바로 FAIL
        wait_for(lambda: "fail" in flags(), timeout=20, what="FAIL flag")     # 과반 마스터가 동의하면 FAIL (fail? 는 사라진다)
        assert "fail?" not in flags()
        wait_for(lambda: all(cluster_info(p)["cluster_state"] == "ok" for p in alive), timeout=20, what="still ok")
        assert cluster_info(alive[0])["cluster_slots_fail"] == str(sum(b - a + 1 for a, b in victim["slots"]))
        assert rc.get(other_key) == "1"                                        # 살아 있는 샤드는 정상
        with pytest.raises(redis.exceptions.MovedError) as e:                  # 죽은 샤드의 슬롯: 여전히 (죽은) 주인에게 MOVED → 거기 연결이 거부된다 ("Hash slot not served" 는 주인이 아예 없을 때)
            node(alive[0]).get(k)
        assert e.value.port == victim["master"]
        with pytest.raises((redis.exceptions.ConnectionError, redis.exceptions.TimeoutError)):
            node(victim["master"], socket_connect_timeout=1).ping()
        with pytest.raises((redis.exceptions.ClusterDownError, redis.exceptions.ConnectionError, redis.exceptions.RedisClusterException)):
            rc.get(k)
        for p in alive:
            node(p).config_set("cluster-require-full-coverage", "yes")         # 기본값으로 되돌려도 상태는 다음 토폴로지 이벤트 때 다시 계산된다
        time.sleep(3)
        assert all(cluster_info(p)["cluster_state"] == "ok" for p in alive) and rc.get(other_key) == "1"
    finally:
        for p in (victim["master"], *victim["replicas"]):
            docker("start", CONTAINER[p])
        for p in CLUSTER_PORTS:
            wait_for(lambda p=p: node(p, socket_connect_timeout=1).ping(), timeout=30)
            node(p).config_set("cluster-require-full-coverage", "yes")
    wait_for(healthy, timeout=60, what="healthy again")
    assert owner(rc.keyslot(k))["master"] == victim["master"]                  # 아무도 슬롯을 가져가지 않았으니 돌아온 마스터가 그대로 주인
    assert rc.get(k) == "1" and rc.get(k2) is None                            # 샤드가 통째로 죽으면 마지막 스냅샷 뒤의 쓰기는 복제본이 있어도 사라진다
    rc.delete(k, other_key)
