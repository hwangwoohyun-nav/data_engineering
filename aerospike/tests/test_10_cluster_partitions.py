"""notes/10-cluster-partitions.md 의 증거: 3 노드 클러스터(node-id, cluster_key, principal, cluster-stable), 4096 파티션·replication-factor 2 의
master/replica 분포(replicas 비트맵 ↔ partition-info ↔ get_key_partition_id), 스마트 클라이언트(proxy 0, 쓰기는 master 에만 카운트, objects 는 2배),
read replica 정책(MASTER/SEQUENCE 는 master, ANY 는 master+replica), batch 분산, peers-clear-alt 와 alternate address, heartbeat mesh 설정."""
import base64
import collections

import aerospike
import pytest

from conftest import NS, parse_info, unique

NODES = ("A1", "A2", "A3")


def node_info(c, node, cmd) -> str:
    return c.info_single_node(cmd, node).split("\t", 1)[1].strip()


def ns_of(c, node) -> dict:
    return parse_info(node_info(c, node, "namespace/test"))


def bitmap(b64: str) -> set:
    """replicas 의 base64 비트맵(512B = 4096 bit): byte pid>>3 의 0x80>>(pid&7) 비트가 서면 이 노드가 그 복제 순번을 맡는다."""
    b = base64.b64decode(b64)
    assert len(b) == 512
    return {pid for pid in range(4096) if b[pid >> 3] & (0x80 >> (pid & 7))}


@pytest.fixture(scope="module")
def pmap(cluster_client):
    out = {}
    for n in NODES:
        _ns, rest = node_info(cluster_client, n, "replicas").strip(";").split(":", 1)
        regime, n_replicas, *bms = rest.split(",")
        assert (regime, n_replicas) == ("0", "2")                                   # regime 은 SC 전용, CE AP 는 0
        out[n] = {"master": bitmap(bms[0]), "replica": bitmap(bms[1])}
    return out


def test_cluster_membership(cluster_client):
    c = cluster_client
    assert sorted(n["node_name"] for n in c.get_node_names()) == list(NODES)       # node-id a1/a2/a3 설정 → 노드 이름 A1/A2/A3
    stats = {n: parse_info(node_info(c, n, "statistics")) for n in NODES}
    keys = {stats[n]["cluster_key"] for n in NODES}
    assert len(keys) == 1 and all(stats[n]["cluster_size"] == "3" and stats[n]["cluster_integrity"] == "true" for n in NODES)
    assert len({stats[n]["cluster_principal"] for n in NODES}) == 1                 # principal(최대 node id) 이 파티션 맵을 돈다
    assert stats["A1"]["cluster_principal"] == "A3"
    assert node_info(c, "A1", "cluster-stable:size=3;ignore-migrations=false;namespace=test") == keys.pop()   # 안정 여부 확인 → cluster_key
    with pytest.raises(aerospike.exception.AerospikeError, match="cluster not specified size"):
        node_info(c, "A1", "cluster-stable:size=2;namespace=test")
    # 클라이언트는 service/peers 의 alternate 주소로 노드를 찾는다 (컨테이너 IP 는 호스트에서 못 쓴다)
    assert node_info(c, "A1", "service-clear-alt") == "127.0.0.1:13010" and node_info(c, "A1", "service-clear-std").endswith(":3000")
    assert "[A2,,[127.0.0.1:13020]]" in node_info(c, "A1", "peers-clear-alt") and "127.0.0.1" not in node_info(c, "A1", "peers-clear-std")
    hb = {k.split(".", 1)[1]: v for k, v in parse_info(node_info(c, "A1", "get-config:context=network")).items() if k.startswith("heartbeat.")}
    assert hb["mode"] == "mesh" and hb["interval"] == "150" and hb["timeout"] == "10"   # 150ms × 10 = 1.5초 놓치면 노드 이탈
    assert c.info_all("build")["A2"][1].strip() == "8.2.0.2"


def test_partition_map(cluster_client, pmap):
    c = cluster_client
    assert sum(len(pmap[n]["master"]) for n in NODES) == 4096 and sum(len(pmap[n]["replica"]) for n in NODES) == 4096
    assert all(1200 < len(pmap[n]["master"]) < 1550 for n in NODES)                   # 균등 분배 (해시라 정확히 1365 는 아니다)
    assert all(not (pmap[n]["master"] & pmap[n]["replica"]) for n in NODES)           # 같은 파티션의 master 와 replica 는 다른 노드
    # partition-info 의 working_master 가 비트맵과 일치한다
    pi = {int(r.split(":")[1]): r.split(":") for r in node_info(c, "A1", "partition-info").split(";")[1:] if r.startswith("test:")}
    assert node_info(c, "A1", "partition-info").split(";")[0].startswith("namespace:partition:state:n_replicas:replica:succession:n_dupl:working_master")
    assert all((pi[p][7] == "A1") == (p in pmap["A1"]["master"]) for p in pi)
    owned = pmap["A1"]["master"] | pmap["A1"]["replica"]
    assert all(pi[p][2] == ("S" if p in owned else "A") for p in pi)                 # S = sync(내 복제본, migration 없음), A = absent(이 노드엔 없음)
    assert all(pi[p][4] == ("0" if p in pmap["A1"]["master"] else "1" if p in pmap["A1"]["replica"] else "-1") for p in pi)   # replica 순번
    # 키 → 파티션: digest 앞 12비트. 클라이언트도 같은 계산으로 노드를 고른다
    s = unique("10")
    pid = c.get_key_partition_id(NS, s, 7)
    d = aerospike.calc_digest(NS, s, 7)
    assert pid == ((d[0] | d[1] << 8) & 0xFFF)
    assert len([n for n in NODES if pid in pmap[n]["master"]]) == 1 and len([n for n in NODES if pid in pmap[n]["replica"]]) == 1


def test_smart_client_routes_to_master(cluster_client, cluster, setname, pmap):
    """클라이언트가 파티션 맵을 갖고 master 노드로 바로 보낸다(단일 홉). 서버의 proxy 카운터는 0 으로 남는다."""
    c = cluster_client
    s = setname("10")
    master_of = lambda key: next(n for n in NODES if c.get_key_partition_id(NS, s, key) in pmap[n]["master"])
    before = {n: ns_of(c, n) for n in NODES}
    for i in range(200):
        c.put((NS, s, i), {"i": i})
    after = {n: ns_of(c, n) for n in NODES}
    writes = {n: int(after[n]["client_write_success"]) - int(before[n]["client_write_success"]) for n in NODES}
    assert writes == dict(collections.Counter(master_of(i) for i in range(200)))      # 쓰기 카운터는 master 에만
    assert sum(int(after[n]["objects"]) - int(before[n]["objects"]) for n in NODES) == 400   # 복제본 포함 2배 저장
    assert sum(int(after[n]["master_objects"]) - int(before[n]["master_objects"]) for n in NODES) == 200
    assert all(after[n]["client_proxy_complete"] == "0" for n in NODES)
    # 읽기 복제 정책: 기본 SEQUENCE(master 먼저), MASTER 는 항상 master, ANY 는 master/replica 를 번갈아
    assert c.get_policies()["read"]["replica"] == aerospike.POLICY_REPLICA_SEQUENCE
    k = (NS, s, 7)
    m = master_of(7)
    r = next(n for n in NODES if c.get_key_partition_id(NS, s, 7) in pmap[n]["replica"])

    def reads():
        return {n: int(ns_of(c, n)["client_read_success"]) for n in NODES}

    for policy, expect in ((aerospike.POLICY_REPLICA_MASTER, {m}), (aerospike.POLICY_REPLICA_SEQUENCE, {m}), (aerospike.POLICY_REPLICA_ANY, {m, r})):
        b = reads()
        for _ in range(20):
            c.get(k, policy={"replica": policy})
        delta = {n: v - b[n] for n, v in reads().items() if v - b[n]}
        assert set(delta) == expect and sum(delta.values()) == 20, (policy, delta)
    # 배치는 키별 master 노드로 나뉘어 간다
    b = {n: int(ns_of(c, n)["batch_sub_read_success"]) for n in NODES}
    c.batch_read([(NS, s, i) for i in range(60)])
    delta = {n: int(ns_of(c, n)["batch_sub_read_success"]) - b[n] for n in NODES}
    assert delta == dict(collections.Counter(master_of(i) for i in range(60)))
    # partition-info 의 records(master 파티션 합) == master_objects
    pi = {int(r.split(":")[1]): r.split(":") for r in node_info(c, "A1", "partition-info").split(";")[1:] if r.startswith("test:")}
    assert sum(int(pi[p][12]) for p in pi if pi[p][4] == "0") == int(ns_of(c, "A1")["master_objects"])
