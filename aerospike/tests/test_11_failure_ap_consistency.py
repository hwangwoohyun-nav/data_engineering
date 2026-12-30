"""notes/11-failure-ap-consistency.md 의 증거: 노드 하나 kill → 읽기는 replica 로 계속, 쓰기는 1.5~2초 실패 뒤 새 master 로, RF2 유지(2 노드), 복귀하면 빈 노드가
migration 으로 채워짐; 네트워크 분리(split brain) → 양쪽 다 쓰기 허용, 합칠 때 conflict-resolution-policy generation(세대 큰 쪽) / last-update-time(늦은 쪽) 이 이김
= AP 의 lost update; 노드 2개 동시 손실 → RF2 로는 1/3 레코드가 사라지고 AP 라 파티션은 그대로 "available"(빈 채), memory 엔진이라 영영 손실."""
import base64
import subprocess
import time

import aerospike
import pytest
from aerospike import exception as ex

from conftest import CLUSTER_CONTAINERS, NS, docker, parse_info, wait_for

NODES = ("A1", "A2", "A3")
NETWORK = "aerospike_default"
TOOLS_IMAGE = "aerospike/aerospike-tools:14.0.0"


def container(node):
    return CLUSTER_CONTAINERS[int(node[1]) - 1]


def exec_info(node, cmd) -> dict:
    """클라이언트가 못 보는 노드(격리/재시작 중) 는 컨테이너 안 asinfo 로 본다."""
    out = subprocess.run(["docker", "exec", container(node), "asinfo", "-v", cmd], capture_output=True, text=True, timeout=10).stdout.strip()
    return parse_info(out) if out else {}


def node_up(node) -> bool:
    try:
        return exec_info(node, "statistics").get("cluster_size") is not None
    except Exception:
        return False


def cluster_sizes() -> dict:
    return {n: exec_info(n, "statistics").get("cluster_size") for n in NODES if node_up(n)}


def migrations_done(nodes=NODES) -> bool:
    return all(exec_info(n, "statistics").get("migrate_partitions_remaining") == "0" for n in nodes)


def bitmap(b64):
    b = base64.b64decode(b64)
    return {pid for pid in range(4096) if b[pid >> 3] & (0x80 >> (pid & 7))}


def owners(c, pid):
    """(master 노드, replica 노드) — 지금 클라이언트가 보는 노드들의 replicas 비트맵으로."""
    m = r = None
    for n in [x["node_name"] for x in c.get_node_names()]:
        parts = c.info_single_node("replicas", n).split("\t", 1)[1].strip().strip(";").split(":", 1)[1].split(",")
        if pid in bitmap(parts[2]):
            m = n
        if pid in bitmap(parts[3]):
            r = n
    return m, r


def aql_on(node, sql) -> str:
    """격리된 노드의 네트워크 네임스페이스를 공유하는 tools 컨테이너로 aql 실행 (호스트 포트는 끊겨도 된다)."""
    p = subprocess.run(["docker", "run", "--rm", "--network", f"container:{container(node)}", TOOLS_IMAGE, "aql", "-h", "127.0.0.1", "-c", sql],
                       capture_output=True, text=True, timeout=60)
    assert p.returncode == 0 and "Error" not in p.stdout, p.stdout + p.stderr
    return p.stdout


@pytest.fixture(autouse=True)
def healthy_cluster(cluster_client):
    """테스트마다 끝나면 3 노드·migration 0·클라이언트 3 노드를 보장한다 (실패해도 다음 테스트/모듈이 깨끗한 클러스터를 본다)."""
    yield
    for n in NODES:
        if not node_up(n):
            docker("start", container(n))
        if NETWORK not in docker("inspect", "-f", "{{json .NetworkSettings.Networks}}", container(n)):
            docker("network", "connect", NETWORK, container(n))
    wait_for(lambda: all(node_up(n) for n in NODES) and set(cluster_sizes().values()) == {"3"}, timeout=120, what="cluster_size 3")
    wait_for(migrations_done, timeout=180, what="migrations")
    wait_for(lambda: len(cluster_client.get_nodes()) == 3, timeout=60, what="client sees 3 nodes")


def set_policy(value):
    for n in NODES:
        assert exec_info(n, f"set-config:context=namespace;id=test;conflict-resolution-policy={value}") == {"ok": ""} or \
            subprocess.run(["docker", "exec", container(n), "asinfo", "-v", f"set-config:context=namespace;id=test;conflict-resolution-policy={value}"],
                           capture_output=True, text=True).stdout.strip() == "ok"


def test_single_node_loss_and_rejoin(cluster_client, setname):
    c = cluster_client
    s = setname("11")
    for i in range(300):
        c.put((NS, s, i), {"i": i})
    pid = c.get_key_partition_id(NS, s, 7)
    master, replica = owners(c, pid)
    assert c.get_policies()["write"]["max_retries"] == 0 and c.get_policies()["read"]["max_retries"] == 2   # 쓰기는 재시도 안 함(비멱등), 읽기는 2회 → replica 로
    t0 = time.time()
    docker("kill", container(master))
    read_ok, write_errors, first_write_ok = 0, [], None
    for _ in range(12):
        v = c.get((NS, s, 7))[2]["i"]                                                  # 읽기는 한 번도 안 깨진다 (SEQUENCE: master 실패 → replica)
        assert v == 7
        read_ok += 1
        try:
            c.put((NS, s, 7), {"i": 7, "w": read_ok})
            first_write_ok = first_write_ok or time.time() - t0
        except ex.AerospikeError as e:
            write_errors.append((type(e).__name__, e.code))
        time.sleep(0.5)
    assert read_ok == 12 and first_write_ok is not None and first_write_ok < 5          # heartbeat 150ms×10 + 클라이언트 tend(1초) 안에 새 master 가 받는다
    assert all(name in ("ConnectionError", "TimeoutError", "ClusterChangeError") for name, _ in write_errors)   # 그 전엔 죽은 master 로 보내 -10/9
    others = [n for n in NODES if n != master]
    assert set(cluster_sizes().values()) == {"2"} and set(cluster_sizes()) == set(others)
    assert len(c.get_nodes()) == 2
    new_master, new_replica = owners(c, pid)
    assert new_master == replica and new_replica == (set(others) - {replica}).pop()     # 옛 replica 가 승격, 남은 노드가 새 replica
    wait_for(lambda: migrations_done(others), timeout=120, what="migrations after loss")
    ns = {n: exec_info(n, "namespace/test") for n in others}
    assert all(ns[n]["effective_replication_factor"] == "2" and ns[n]["unavailable_partitions"] == "0" and ns[n]["dead_partitions"] == "0" for n in others)
    assert sum(1 for i in range(300) if c.exists((NS, s, i))[1]) == 300                 # RF2 라 노드 하나는 잃어도 전부 있다
    assert sum(int(ns[n]["master_objects"]) for n in others) == sum(int(ns[n]["prole_objects"]) for n in others)   # 2 노드가 서로 복제
    c.put((NS, s, "during"), {"d": 1})
    # 복귀: memory 엔진이라 빈 채로 돌아와 migration 으로 채워진다
    t1 = time.time()
    docker("start", container(master))
    wait_for(lambda: set(cluster_sizes().values()) == {"3"}, timeout=120, what="rejoin")
    wait_for(migrations_done, timeout=180, what="rejoin migrations")
    back = exec_info(master, "namespace/test")
    assert int(back["migrate_rx_partitions_initial"]) > 2000 and int(back["migrate_record_receives"]) > 0 and int(back["objects"]) > 0
    assert time.time() - t1 < 120
    wait_for(lambda: len(c.get_nodes()) == 3, timeout=60, what="client sees 3")
    assert c.get((NS, s, 7))[2]["i"] == 7 and c.get((NS, s, "during"))[2] == {"d": 1}
    assert sum(int(exec_info(n, "namespace/test")["master_objects"]) for n in NODES) >= 301


def _split_brain(c, s, isolated, writes_majority, writes_minority, order):
    """isolated 노드를 네트워크에서 떼고 양쪽에 쓴 뒤 다시 붙인다. order 는 'majority_first'|'minority_first'. 돌아온 값(bin v, gen) 을 준다."""
    # 격리될 노드가 복제본을 가진 키를 고른다 (없으면 그쪽은 gen 1 부터 새로 세어 비교가 달라진다)
    key = next(k for k in (f"k{i}" for i in range(200)) if isolated in owners(c, c.get_key_partition_id(NS, s, k)))
    c.put((NS, s, key), {"v": "base"})
    ip = docker("inspect", "-f", '{{(index .NetworkSettings.Networks "%s").IPAddress}}' % NETWORK, container(isolated)).strip()
    docker("network", "disconnect", NETWORK, container(isolated))
    try:
        wait_for(lambda: exec_info(isolated, "statistics").get("cluster_size") == "1" and
                 all(exec_info(n, "statistics").get("cluster_size") == "2" for n in NODES if n != isolated), timeout=30, what="split")
        iso = exec_info(isolated, "namespace/test")
        assert iso["effective_replication_factor"] == "1" and iso["unavailable_partitions"] == "0"            # 혼자서도 모든 파티션의 master 가 되어 쓰기를 받는다 (AP)
        assert int(iso["master_objects"]) > 0
        wait_for(lambda: len(c.get_nodes()) == 2, timeout=30, what="client drops isolated node")

        def majority():
            for i in range(writes_majority):
                c.put((NS, s, key), {"v": f"majority{i}"})

        def minority():
            for i in range(writes_minority):
                aql_on(isolated, f"INSERT INTO test.{s} (PK, v) VALUES ('{key}', 'minority{i}')")

        for step in (majority, minority) if order == "majority_first" else (minority, majority):
            step()
            time.sleep(0.2)
        assert c.get((NS, s, key))[1]["gen"] == 1 + writes_majority
        assert f"minority{writes_minority - 1}" in aql_on(isolated, f"SELECT v FROM test.{s} WHERE PK='{key}'")
    finally:
        docker("network", "connect", NETWORK, container(isolated))
        new_ip = docker("inspect", "-f", '{{(index .NetworkSettings.Networks "%s").IPAddress}}' % NETWORK, container(isolated)).strip()
        if new_ip != ip:                                                                                   # 호스트 포트 DNAT 는 옛 IP 를 보므로 IP 가 바뀌면 재시작
            docker("restart", container(isolated))
    wait_for(lambda: set(cluster_sizes().values()) == {"3"}, timeout=60, what="merge")
    wait_for(migrations_done, timeout=120, what="merge migrations")
    wait_for(lambda: len(c.get_nodes()) == 3, timeout=60, what="client sees 3")
    _, meta, bins = c.get((NS, s, key))
    return bins["v"], meta["gen"]


def test_split_brain_generation_policy(cluster_client, setname):
    """기본 conflict-resolution-policy=generation: 세대가 큰 쪽이 이긴다. 소수(격리) 쪽이 더 많이 썼으면 다수 쪽 쓰기가 사라진다."""
    c = cluster_client
    s = setname("11")
    assert exec_info("A1", "get-config:context=namespace;id=test")["conflict-resolution-policy"] == "generation"
    v, gen = _split_brain(c, s, "A3", writes_majority=1, writes_minority=2, order="majority_first")
    assert (v, gen) == ("minority1", 3)                                                   # 다수 쪽 'majority0'(gen 2) 는 lost update
    v, gen = _split_brain(c, setname("11b"), "A3", writes_majority=2, writes_minority=1, order="minority_first")
    assert (v, gen) == ("majority1", 3)


def test_split_brain_last_update_time_policy(cluster_client, setname):
    """last-update-time: 세대와 무관하게 나중에 쓴 쪽이 이긴다 (같은 호스트라 시계가 같다)."""
    c = cluster_client
    s = setname("11")
    set_policy("last-update-time")
    try:
        v, gen = _split_brain(c, s, "A3", writes_majority=1, writes_minority=2, order="minority_first")
        assert v == "majority0" and gen == 2                                              # 소수 쪽 gen 3 이 져서 gen 도 2 로
    finally:
        set_policy("generation")
    assert exec_info("A2", "get-config:context=namespace;id=test")["conflict-resolution-policy"] == "generation"


def test_losing_more_nodes_than_replication_factor(cluster_client, setname):
    """RF2 에서 노드 2개가 동시에 죽으면 두 복제본이 모두 죽은 노드에 있던 레코드(~1/3) 는 사라진다. AP 라 그 파티션도 빈 채로 "available" 이고 쓰기는 받는다."""
    c = cluster_client
    s = setname("11")
    for i in range(300):
        c.put((NS, s, i), {"i": i})
    docker("kill", container("A2"))
    docker("kill", container("A3"))
    wait_for(lambda: exec_info("A1", "statistics").get("cluster_size") == "1" and len(c.get_nodes()) == 1, timeout=30, what="alone")
    ns = exec_info("A1", "namespace/test")
    assert ns["effective_replication_factor"] == "1" and ns["unavailable_partitions"] == "0" and ns["dead_partitions"] == "0"   # AP 는 '사용 불가' 를 세지 않는다
    alive = [i for i in range(300) if c.exists((NS, s, i))[1]]
    assert 150 < len(alive) < 255                                                          # 기대값 2/3 (A1 에 복제본이 있던 것만)
    lost = [i for i in range(300) if i not in alive]
    assert c.put((NS, s, lost[0]), {"i": lost[0], "rewritten": True}) == 0                  # 비어 있는 파티션에도 바로 쓸 수 있다
    docker("start", container("A2"))
    docker("start", container("A3"))
    wait_for(lambda: set(cluster_sizes().values()) == {"3"}, timeout=120, what="rejoin")
    wait_for(migrations_done, timeout=180, what="migrations")
    wait_for(lambda: len(c.get_nodes()) == 3, timeout=60, what="client sees 3")
    assert c.get((NS, s, lost[0]))[2] == {"i": lost[0], "rewritten": True}
    assert sum(1 for i in lost[1:] if c.exists((NS, s, i))[1]) == 0                          # memory 엔진 노드라 돌아와도 데이터는 없다 → 영구 손실
    assert sum(1 for i in alive if c.exists((NS, s, i))[1]) == len(alive)
