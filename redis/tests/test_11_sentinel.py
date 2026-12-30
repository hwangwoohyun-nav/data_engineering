"""11. Sentinel: 감시/quorum/자동 failover/클라이언트 재발견.

docker-compose.ha.yml 의 마스터 1 + 복제본 2 + Sentinel 3 을 쓴다. 마스터 컨테이너를 kill 하고 Sentinel 을 멈추므로 모듈이 끝나면
모두 되살리고 마스터 하나 + 복제본 둘이 링크된 상태로 돌려놓는다. 모듈 안 테스트는 순서대로 실행되고 상태를 공유한다.
"""
import collections
import re
import threading
import time

import pytest
import redis
from redis.sentinel import MasterNotFoundError, Sentinel

from conftest import HA_CONTAINERS, HA_PORTS, MASTER_NAME, SENTINEL_CONTAINERS, SENTINEL_PORTS, docker, fresh, role_of, wait_for

PREFIX = "learn:11:"
CONTAINER = dict(zip(HA_PORTS, HA_CONTAINERS))
SENTINEL_CONTAINER = dict(zip(SENTINEL_PORTS, SENTINEL_CONTAINERS))
ORIGINAL_MASTER = HA_PORTS[0]                                                 # learn-redis-m: 설정 파일에 replicaof 가 없어 재시작하면 마스터로 뜬다


def sentinel(port=SENTINEL_PORTS[0]):
    return fresh(port=port)


def sentinels():
    return [sentinel(p) for p in SENTINEL_PORTS]


def master_view(s=None):
    return (s or sentinel()).sentinel_masters()[MASTER_NAME]


def master_port(s=None):
    return (s or sentinel()).sentinel_get_master_addr_by_name(MASTER_NAME)[1]


def repl(port):
    return fresh(port=port).info("replication")


def converged(expected_master):
    """마스터 하나 + 나머지는 그 마스터에 링크된 복제본."""
    for p in HA_PORTS:
        try:
            i = repl(p)
        except (redis.ConnectionError, redis.TimeoutError):
            return False
        if p == expected_master:
            if i["role"] != "master":
                return False
        elif not (i["role"] == "slave" and i["master_port"] == expected_master and i["master_link_status"] == "up"):
            return False
    return all(master_port(s) == expected_master for s in sentinels())


def sentinel_conf(port):
    return docker("exec", SENTINEL_CONTAINER[port], "cat", "/data/sentinel.conf")


class Events:
    """세 Sentinel 의 모든 pub/sub 이벤트를 받은 시각과 함께 모은다 (Sentinel 이 재시작되면 다시 구독)."""

    def __init__(self):
        self.t0 = time.monotonic()
        self.items = []
        self.lock = threading.Lock()
        for p in SENTINEL_PORTS:
            threading.Thread(target=self._listen, args=(p,), daemon=True).start()
        time.sleep(0.5)

    def _listen(self, port):
        while True:
            try:
                ps = fresh(port=port, socket_timeout=None).pubsub()
                ps.psubscribe("*")
                for m in ps.listen():
                    if m["type"] == "pmessage":
                        with self.lock:
                            self.items.append((time.monotonic() - self.t0, port, m["channel"], m["data"]))
            except (redis.ConnectionError, redis.TimeoutError):
                time.sleep(0.3)

    def now(self):
        return time.monotonic() - self.t0

    def find(self, channel, since=0.0, contains="", port=None):
        with self.lock:
            return [e for e in self.items if e[2] == channel and e[0] >= since and contains in e[3] and (port is None or e[1] == port)]

    def wait(self, channel, since=0.0, timeout=30, contains="", port=None):
        return wait_for(lambda: self.find(channel, since, contains, port), timeout=timeout, what=f"event {channel} {contains}")[0]

    def channels(self, since=0.0, port=None):
        with self.lock:
            return [e[2] for e in self.items if e[0] >= since and (port is None or e[1] == port)]


@pytest.fixture(scope="module")
def events(ha):
    return Events()


@pytest.fixture(scope="module", autouse=True)
def sentinel_sandbox(ha):
    for s in sentinels():
        s.execute_command("SENTINEL", "DEBUG", "INFO-PERIOD", 1000)          # 기본 10초: 복제본 우선순위/역할 변화를 Sentinel 이 알아채는 주기
    for p in SENTINEL_PORTS:                                                  # 직전 실행의 RESET/재시작 뒤 재발견이 끝났는지
        wait_for(lambda p=p: (lambda v: v["num-slaves"] == 2 and v["num-other-sentinels"] == 2)(master_view(sentinel(p))), timeout=30, what="sentinel view complete")
    yield
    for c in HA_CONTAINERS + SENTINEL_CONTAINERS:
        docker("start", c)
    for p in SENTINEL_PORTS:
        s = wait_for(lambda p=p: fresh(port=p, socket_connect_timeout=1).ping() and fresh(port=p), what="sentinel up")
        s.execute_command("SENTINEL", "DEBUG", "INFO-PERIOD", 10000, "ELECTION-TIMEOUT", 10000)
        s.sentinel_set(MASTER_NAME, "quorum", 2)
    mp = wait_for(lambda: master_port() if any(role_of(p) == "master" for p in HA_PORTS) else None, timeout=60, what="a master")
    wait_for(lambda: converged(mp), timeout=90, what="converged")
    for p in HA_PORTS:
        c = fresh(port=p)
        c.config_set("replica-priority", 100)
        c.config_set("min-replicas-to-write", 0)
    m = fresh(port=mp)
    for k in m.scan_iter(PREFIX + "*"):
        m.delete(k)


def test_sentinel_view_of_topology_and_sentinel_mode(ha):
    s = sentinel()
    mp = master_port(s)
    assert role_of(mp) == "master" and s.role() == ["sentinel", [MASTER_NAME]]
    info = s.info("sentinel")
    assert info["sentinel_masters"] == 1 and info["sentinel_tilt"] == 0
    assert info["master0"] == {"name": MASTER_NAME, "status": "ok", "address": f"127.0.0.1:{mp}", "slaves": 2, "sentinels": 3}
    m = master_view(s)
    assert m["flags"] == "master" and m["is_master"] and not m["is_sdown"] and not m["is_odown"]
    assert m["quorum"] == 2 and m["num-slaves"] == 2 and m["num-other-sentinels"] == 2
    assert m["down-after-milliseconds"] == 2000 and m["failover-timeout"] == 10000 and m["parallel-syncs"] == 1
    reps = s.sentinel_slaves(MASTER_NAME)
    assert sorted(x["port"] for x in reps) == sorted(p for p in HA_PORTS if p != mp)
    assert all(x["is_slave"] and x["master-link-status"] == "ok" and x["slave-priority"] == 100 for x in reps)
    others = s.sentinel_sentinels(MASTER_NAME)
    assert sorted(x["port"] for x in others) == SENTINEL_PORTS[1:] and all(x["flags"] == "sentinel" for x in others)
    assert s.execute_command("SENTINEL", "CKQUORUM", MASTER_NAME) == "OK 3 usable Sentinels. Quorum and failover authorization can be reached"
    myid = s.execute_command("SENTINEL", "MYID")
    assert re.fullmatch(r"[0-9a-f]{40}", myid) and len({x.execute_command("SENTINEL", "MYID") for x in sentinels()}) == 3
    assert s.execute_command("SENTINEL", "IS-MASTER-DOWN-BY-ADDR", "127.0.0.1", mp, 0, "*") == [0, "*", 0]   # 다른 Sentinel 이 "너도 down 으로 보니?" 하고 묻는 명령
    with pytest.raises(redis.ResponseError, match="unknown command 'SET'"):
        s.set(PREFIX + "x", 1)                                                # Sentinel 모드는 데이터 명령이 없다
    conf = sentinel_conf(SENTINEL_PORTS[0])
    assert f"sentinel myid {myid}" in conf and f"sentinel monitor {MASTER_NAME} 127.0.0.1 {mp} 2" in conf   # 알게 된 상태를 설정 파일에 되쓴다
    assert conf.count("sentinel known-replica") == 2 and conf.count("sentinel known-sentinel") == 2 and "sentinel current-epoch" in conf


def test_redis_py_sentinel_client(ha):
    sn = Sentinel([("127.0.0.1", p) for p in SENTINEL_PORTS], socket_timeout=2, decode_responses=True)
    mp = master_port()
    assert sn.discover_master(MASTER_NAME) == ("127.0.0.1", mp)
    assert sorted(p for _, p in sn.discover_slaves(MASTER_NAME)) == sorted(p for p in HA_PORTS if p != mp)
    m = sn.master_for(MASTER_NAME, socket_timeout=2, decode_responses=True)
    s = sn.slave_for(MASTER_NAME, socket_timeout=2, decode_responses=True)
    k = PREFIX + "k"
    assert m.set(k, "v") is True and m.wait(2, 1000) == 2 and s.get(k) == "v"
    assert m.connection_pool.get_master_address() == ("127.0.0.1", mp)      # 연결마다 Sentinel 에 물어 마스터 주소를 얻는다
    with pytest.raises(redis.ReadOnlyError):
        s.set(k, 1)
    with pytest.raises(MasterNotFoundError, match="No master found for 'nope'"):
        sn.master_for("nope").ping()
    with pytest.raises(MasterNotFoundError):                                  # num-other-sentinels(2) 가 min_other_sentinels 보다 작으면 믿지 않는다
        Sentinel([("127.0.0.1", SENTINEL_PORTS[0])], min_other_sentinels=3, socket_timeout=2).discover_master(MASTER_NAME)
    assert sn.sentinels[0].sentinel_master(MASTER_NAME)["is_master"]


def test_sentinel_set_is_per_sentinel_and_reset_rediscovers(ha, events):
    s1, s2 = sentinel(SENTINEL_PORTS[0]), sentinel(SENTINEL_PORTS[1])
    t = events.now()
    assert s1.sentinel_set(MASTER_NAME, "down-after-milliseconds", 3000) is True
    try:
        assert master_view(s1)["down-after-milliseconds"] == 3000 and master_view(s2)["down-after-milliseconds"] == 2000   # 다른 Sentinel 엔 전파되지 않는다
        assert f"sentinel down-after-milliseconds {MASTER_NAME} 3000" in sentinel_conf(SENTINEL_PORTS[0])   # 바로 설정 파일에 되쓴다
        assert events.find("+set", t, port=SENTINEL_PORTS[0])
    finally:
        s1.sentinel_set(MASTER_NAME, "down-after-milliseconds", 2000)
    with pytest.raises(redis.ResponseError, match="Invalid argument '0' for SENTINEL SET 'quorum'"):
        s1.sentinel_set(MASTER_NAME, "quorum", 0)
    with pytest.raises(redis.ResponseError, match="Unknown option or number of arguments"):
        s1.sentinel_set(MASTER_NAME, "no-such-option", 1)
    assert s1.execute_command("SENTINEL", "RESET", MASTER_NAME) == 1          # 패턴에 맞는 마스터 수. 복제본/다른 Sentinel 목록을 비우고 다시 발견한다 (redis-py sentinel_reset 은 OK 로 파싱해 False)
    m = master_view(s1)
    assert m["num-slaves"] == 0 and m["num-other-sentinels"] == 0 and m["is_master"]
    t0 = time.monotonic()
    wait_for(lambda: (lambda v: v["num-slaves"] == 2 and v["num-other-sentinels"] == 2)(master_view(s1)), timeout=30, what="rediscovery")
    assert time.monotonic() - t0 < 15                                         # 복제본은 INFO(1초), Sentinel 은 hello 채널(2초) 로 다시 안다


def test_replica_priority_and_manual_failover(ha, events):
    mp = master_port()
    if mp == ORIGINAL_MASTER:                                                 # 뒤의 kill 실험을 위해 마스터를 다른 노드로 옮겨 둔다 (아래와 같은 방법)
        other = [p for p in HA_PORTS if p != mp]
        fresh(port=other[0]).config_set("replica-priority", 0)
        wait_for(lambda: [x["slave-priority"] for x in sentinel().sentinel_slaves(MASTER_NAME) if x["port"] == other[0]] == [0], timeout=15, what="priority seen")
        assert sentinel().sentinel_failover(MASTER_NAME)
        wait_for(lambda: master_port() == other[1], timeout=30, what="moved away")
        wait_for(lambda: converged(other[1]), timeout=40, what="converged")
        fresh(port=other[0]).config_set("replica-priority", 100)
        mp = other[1]
    skip, target = [p for p in HA_PORTS if p != mp and p != ORIGINAL_MASTER][0], ORIGINAL_MASTER
    s = sentinel(SENTINEL_PORTS[1])
    fresh(port=skip).config_set("replica-priority", 0)                        # 0 = 절대 승격하지 않는다
    wait_for(lambda: [x["slave-priority"] for x in s.sentinel_slaves(MASTER_NAME) if x["port"] == skip] == [0], timeout=15, what="priority seen")
    old = fresh(port=mp)
    old.config_set("min-replicas-to-write", 1)                                # 옛 마스터가 고립됐을 때 쓰기를 거부하게
    epoch0 = master_view(s)["config-epoch"]
    t = events.now()
    assert s.sentinel_failover(MASTER_NAME) is True                           # 다른 Sentinel 의 동의 없이 이 Sentinel 이 바로 리더가 된다
    with pytest.raises(redis.ResponseError, match="INPROG Failover already in progress"):
        s.sentinel_failover(MASTER_NAME)
    sw = events.wait("+switch-master", t, timeout=30)
    assert sw[3] == f"{MASTER_NAME} 127.0.0.1 {mp} 127.0.0.1 {target}"        # 우선순위 0 인 복제본은 건너뛴다
    assert events.find("+selected-slave", t, contains=f"127.0.0.1:{target}") and not events.find("+vote-for-leader", t, port=SENTINEL_PORTS[0])
    assert master_view(s)["config-epoch"] == epoch0 + 1 and role_of(target) == "master"
    # 옛 마스터는 바로 강등되지 않고 (Sentinel 은 역할이 바뀐 노드를 publish-period×4 = 8초 지켜본 뒤 convert-to-slave 한다) 그동안 쓰기를 받을 수 있다.
    # min-replicas-to-write 1 이면 복제본이 떠난 순간부터 NOREPLICAS 라 고립된 옛 마스터에 쓰는 사고를 막는다.
    try:
        wait_for(lambda: repl(mp)["connected_slaves"] == 0, timeout=10, what="replicas left old master")
        assert repl(mp)["role"] == "master"                                   # 아직 마스터인데 복제본이 없다
        with pytest.raises(redis.ResponseError, match="NOREPLICAS"):
            old.set(PREFIX + "orphan", 1)
        wait_for(lambda: converged(target), timeout=40, what="converged")
        assert events.find("+convert-to-slave", t, contains=f"127.0.0.1:{mp}")
        assert fresh(port=target).get(PREFIX + "orphan") is None
    finally:
        old.config_set("min-replicas-to-write", 0)
        fresh(port=skip).config_set("replica-priority", 100)
    assert master_port() == target == ORIGINAL_MASTER


def test_master_kill_automatic_failover_and_client_rediscovery(ha, events):
    mp = master_port()
    assert mp == ORIGINAL_MASTER
    sn = Sentinel([("127.0.0.1", p) for p in SENTINEL_PORTS], socket_timeout=1, decode_responses=True)
    m = sn.master_for(MASTER_NAME, socket_timeout=1, socket_connect_timeout=1, decode_responses=True)
    ctr = PREFIX + "ctr"
    m.delete(ctr)
    ok, errs, stop, first_ok_after = [0], collections.Counter(), threading.Event(), [None]

    def writer():
        while not stop.is_set():
            try:
                m.incr(ctr)
                ok[0] += 1
                if errs and first_ok_after[0] is None:
                    first_ok_after[0] = events.now()
            except Exception as e:  # noqa: BLE001
                errs[type(e).__name__] += 1
            time.sleep(0.005)

    th = threading.Thread(target=writer)
    th.start()
    time.sleep(1)
    t_kill = events.now()
    docker("kill", CONTAINER[mp])
    sw = events.wait("+switch-master", t_kill, timeout=30)
    t_switch = sw[0] - t_kill
    assert 2 < t_switch < 10                                                  # down-after 2초 + 선출/승격 (실측 3.3초)
    new = int(sw[3].split()[-1])
    assert new != mp and role_of(new) == "master"
    wait_for(lambda: first_ok_after[0] is not None, timeout=15, what="writes resumed")
    time.sleep(1)
    stop.set()
    th.join()
    # 이벤트 순서: 각 Sentinel 이 +sdown → quorum 만큼 모이면 +odown → epoch 올리고 투표 → 리더가 복제본 선택/승격/나머지 재설정 → +switch-master
    for ch in ("+sdown", "+odown", "+new-epoch", "+vote-for-leader", "+elected-leader", "+failover-state-select-slave", "+selected-slave",
               "+failover-state-send-slaveof-noone", "+failover-state-wait-promotion", "+promoted-slave", "+failover-state-reconf-slaves",
               "+slave-reconf-sent", "+switch-master"):
        assert events.find(ch, t_kill), ch
    assert len({e[1] for e in events.find("+sdown", t_kill, contains=f"master {MASTER_NAME}")}) == 3   # 주관적 다운은 셋 다
    assert events.find("+odown", t_kill, contains="#quorum 2/2")             # 객관적 다운 = quorum(2) 만큼의 동의
    leaders = {e[1] for e in events.find("+elected-leader", t_kill)}
    assert len(leaders) == 1 and events.find("+selected-slave", t_kill, contains=f"127.0.0.1:{new}", port=leaders.pop())
    events.wait("+failover-end", t_kill, timeout=20)
    # 쓰기 쪽: 마스터가 죽은 뒤 ConnectionError → Sentinel 이 s_down 으로 보면 MasterNotFoundError → 새 마스터로 자동 재발견
    assert set(errs) <= {"ConnectionError", "MasterNotFoundError", "TimeoutError"} and errs["ConnectionError"] > 0 and errs["MasterNotFoundError"] > 0
    assert m.connection_pool.get_master_address() == ("127.0.0.1", new)
    final = int(fresh(port=new).get(ctr))
    lost = ok[0] - final                                                      # OK 를 받았지만 복제되기 전에 마스터가 죽은 쓰기
    assert 0 <= lost <= 20, (ok[0], final)
    assert t_switch < first_ok_after[0] - t_kill < t_switch + 3
    # 설정 되쓰기와 epoch
    for p in SENTINEL_PORTS:
        v = master_view(sentinel(p))
        assert v["config-epoch"] >= 1 and f"sentinel monitor {MASTER_NAME} 127.0.0.1 {new} 2" in sentinel_conf(p)
        assert f"sentinel known-replica {MASTER_NAME} 127.0.0.1 {mp}" in sentinel_conf(p)   # 죽은 옛 마스터는 복제본 목록으로
    other = [p for p in HA_PORTS if p not in (mp, new)][0]
    wait_for(lambda: repl(other)["master_port"] == new and repl(other)["master_link_status"] == "up", timeout=20, what="other replica reconfigured")
    log = docker("logs", "--since", "60s", CONTAINER[new])
    assert "MASTER MODE enabled (user request from" in log and "name=sentinel-" in log   # Sentinel 이 REPLICAOF NO ONE 을 보냈다
    assert "CONFIG REWRITE failed: Permission denied" in log                   # 읽기 전용 설정 파일이라 되쓰기는 실패 (동작엔 영향 없음)


def test_old_master_returns_as_master_then_converted(ha, events):
    mp, new = ORIGINAL_MASTER, master_port()
    assert role_of(new) == "master"
    t = events.now()
    docker("start", CONTAINER[mp])                                            # 설정 파일에 replicaof 가 없으니 마스터로 뜬다 → 잠깐 마스터가 둘
    old = fresh(port=mp, socket_connect_timeout=0.5)
    wait_for(lambda: old.role()[0] == "master", timeout=15, what="old master up as master")
    first = last = None
    while True:
        try:
            old.set(PREFIX + "split", 1)
            last = events.now()
            first = first or last
        except redis.ReadOnlyError:
            break
        except (redis.ConnectionError, redis.TimeoutError):
            pass
        time.sleep(0.05)
    assert first is not None and 5 <= last - first <= 12                    # 8초쯤 쓰기를 받는다 (publish-period×4 만큼 지켜본 뒤 강등)
    assert events.find("-sdown", t, contains=f"slave 127.0.0.1:{mp}") and events.find("+convert-to-slave", t, contains=f"127.0.0.1:{mp}")
    wait_for(lambda: converged(new), timeout=30, what="converged")
    assert fresh(port=mp).get(PREFIX + "split") is None and fresh(port=new).get(PREFIX + "split") is None   # 그 사이 쓴 데이터는 사라진다
    assert fresh(port=mp).get(PREFIX + "ctr") == fresh(port=new).get(PREFIX + "ctr")   # 새 마스터의 데이터로 덮인다
    sn = Sentinel([("127.0.0.1", p) for p in SENTINEL_PORTS], socket_timeout=2, decode_responses=True)
    wait_for(lambda: sorted(p for _, p in sn.discover_slaves(MASTER_NAME)) == sorted(p for p in HA_PORTS if p != new), timeout=15)   # slave_for 후보에 옛 마스터가 들어온다


def test_quorum_vs_majority(ha, events):
    mp = master_port()
    s1 = sentinel(SENTINEL_PORTS[0])
    s1.execute_command("SENTINEL", "DEBUG", "ELECTION-TIMEOUT", 3000)         # 기본 10초
    for p in SENTINEL_PORTS[1:]:
        docker("stop", SENTINEL_CONTAINER[p])
    t = events.now()
    docker("kill", CONTAINER[mp])
    try:
        events.wait("+sdown", t, contains=f"master {MASTER_NAME}", port=SENTINEL_PORTS[0])
        time.sleep(5)
        assert not events.find("+odown", t) and master_view(s1)["flags"] == "s_down,master,disconnected" and master_port(s1) == mp   # quorum 2 를 못 채운다
        with pytest.raises(redis.ResponseError, match="NOQUORUM 1 usable Sentinels. Not enough available Sentinels to reach the specified quorum"):
            s1.execute_command("SENTINEL", "CKQUORUM", MASTER_NAME)
        with pytest.raises(MasterNotFoundError):                              # redis-py 는 s_down 마스터를 돌려주지 않는다
            Sentinel([("127.0.0.1", SENTINEL_PORTS[0])], socket_timeout=1).discover_master(MASTER_NAME)
        t_q = events.now()
        s1.sentinel_set(MASTER_NAME, "quorum", 1)                              # quorum 은 odown 판정에만 쓰인다
        with pytest.raises(redis.ResponseError, match="NOQUORUM 1 usable Sentinels. Not enough available Sentinels to reach the majority and authorize a failover"):
            s1.execute_command("SENTINEL", "CKQUORUM", MASTER_NAME)
        events.wait("+odown", t_q, contains="#quorum 1/1")
        assert events.wait("+try-failover", t_q) and events.wait("+vote-for-leader", t_q)
        ab = events.wait("-failover-abort-not-elected", t_q, timeout=20)      # 리더 선출은 전체 Sentinel 의 과반(2/3) 이 필요하다
        assert 3 <= ab[0] - t_q <= 8 and master_port(s1) == mp
    finally:
        s1.sentinel_set(MASTER_NAME, "quorum", 2)
        s1.execute_command("SENTINEL", "DEBUG", "ELECTION-TIMEOUT", 10000)
        t_s = events.now()
        for p in SENTINEL_PORTS[1:]:
            docker("start", SENTINEL_CONTAINER[p])
    sw = events.wait("+switch-master", t_s, timeout=60)                      # 과반이 돌아오면 (실패한 Sentinel 은 20초 쉬지만 다른 Sentinel 이) failover
    new = int(sw[3].split()[-1])
    assert new != mp and {e[1] for e in events.find("+elected-leader", t_s)} <= set(SENTINEL_PORTS[1:])
    docker("start", CONTAINER[mp])                                            # 복제본 설정 파일(replicaof 16390) 로 뜬다. 새 마스터가 아니면 Sentinel 이 +fix-slave-config 로 고친다
    wait_for(lambda: converged(new), timeout=60, what="converged")
    if new != ORIGINAL_MASTER:
        assert events.find("+fix-slave-config", t_s, contains=f"127.0.0.1:{mp}")
    for p in SENTINEL_PORTS:
        wait_for(lambda p=p: master_view(sentinel(p))["num-slaves"] == 2 and master_view(sentinel(p))["num-other-sentinels"] == 2, timeout=30)
