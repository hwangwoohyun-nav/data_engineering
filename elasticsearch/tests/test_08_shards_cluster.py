"""notes/08-shards-cluster.md 의 증거 (3 노드 클러스터 필요): 샤드 배치, 샤드 수 불변/복제 수 가변, routing, 노드 장애 시 yellow/승격/복구."""
import pytest
from elasticsearch import ApiError, BadRequestError

from conftest import node, wait_for


@pytest.fixture(scope="module")
def idx(cluster_es):
    name = "learn-cluster08"
    cluster_es.indices.delete(index=name, ignore_unavailable=True)
    cluster_es.indices.create(index=name, settings={"number_of_shards": 3, "number_of_replicas": 1}, wait_for_active_shards="all")
    yield name
    cluster_es.indices.delete(index=name, ignore_unavailable=True)


def shards(es, idx):
    return es.cat.shards(index=idx, format="json", h="shard,prirep,state,node")


def test_three_nodes_and_shard_placement(cluster_es, idx):
    h = cluster_es.cluster.health()
    assert h["number_of_nodes"] == 3 and h["cluster_name"] == "learn-cluster"
    nodes = cluster_es.cat.nodes(format="json", h="name,master")
    assert sum(n["master"] == "*" for n in nodes) == 1                       # 마스터는 하나

    s = shards(cluster_es, idx)
    assert len(s) == 6 and all(x["state"] == "STARTED" for x in s)           # 3 primary + 3 replica
    for n in ("0", "1", "2"):
        p = [x["node"] for x in s if x["shard"] == n and x["prirep"] == "p"]
        r = [x["node"] for x in s if x["shard"] == n and x["prirep"] == "r"]
        assert len(p) == 1 and len(r) == 1 and p[0] != r[0]                   # 같은 샤드의 복제본은 같은 노드에 두지 않는다
    assert cluster_es.cluster.health(index=idx)["status"] == "green"


def test_shards_fixed_replicas_dynamic(cluster_es, idx):
    with pytest.raises(BadRequestError) as e:
        cluster_es.indices.put_settings(index=idx, settings={"number_of_shards": 5})
    assert "Can't update non dynamic setting(s)" in str(e.value)             # 샤드 수 = 라우팅 해시의 분모. 바꾸려면 reindex/split/shrink
    cluster_es.indices.put_settings(index=idx, settings={"number_of_replicas": 2})
    assert cluster_es.cluster.health(index=idx, wait_for_status="green", timeout="30s")["status"] == "green"
    assert len(shards(cluster_es, idx)) == 9
    cluster_es.indices.put_settings(index=idx, settings={"number_of_replicas": 3})
    h = cluster_es.cluster.health(index=idx)
    assert h["status"] == "yellow" and h["unassigned_shards"] == 3            # 노드 3개에 복제본 4벌은 못 둔다
    ex = cluster_es.cluster.allocation_explain(index=idx, shard=0, primary=False)
    assert ex["allocate_explanation"].startswith("Elasticsearch isn't allowed to allocate this shard to any of the nodes")
    assert "same_shard" in {d["decider"] for n in ex["node_allocation_decisions"] for d in n["deciders"]}
    cluster_es.indices.put_settings(index=idx, settings={"number_of_replicas": 1})
    cluster_es.cluster.health(index=idx, wait_for_status="green", timeout="30s")


def test_routing_decides_shard(cluster_es, idx):
    """shard = hash(_routing) % number_of_shards, 기본 _routing = _id."""
    ss = cluster_es.search_shards(index=idx, routing="k1")["shards"]
    assert len(ss) == 1 and len(ss[0]) == 2                                   # routing 을 주면 샤드 하나(primary+replica 중 택일)만 본다
    by_id = cluster_es.search_shards(index=idx, routing="doc1")["shards"][0][0]["shard"]
    other = next(r for r in (f"r{i}" for i in range(50)) if cluster_es.search_shards(index=idx, routing=r)["shards"][0][0]["shard"] != by_id)

    cluster_es.index(index=idx, id="doc1", document={"a": 1}, routing=other, refresh=True)
    assert cluster_es.get(index=idx, id="doc1", routing=other)["found"]
    assert not cluster_es.exists(index=idx, id="doc1")                        # routing 없이 찾으면 _id 해시 샤드로 가서 없다
    assert cluster_es.search(index=idx, query={"ids": {"values": ["doc1"]}})["hits"]["total"]["value"] == 1   # 검색은 모든 샤드를 보니 찾는다
    assert cluster_es.search(index=idx, query={"ids": {"values": ["doc1"]}}, routing=other)["hits"]["total"]["value"] == 1
    assert cluster_es.search(index=idx, query={"ids": {"values": ["doc1"]}}, routing="doc1")["hits"]["total"]["value"] == 0
    # 같은 id 를 다른 routing 으로 넣으면 다른 샤드에 두 번째 문서가 생긴다 (id 유일성은 샤드 안에서만)
    cluster_es.index(index=idx, id="doc1", document={"a": 2}, refresh=True)
    assert cluster_es.search(index=idx, query={"ids": {"values": ["doc1"]}})["hits"]["total"]["value"] == 2


def test_node_failure_promotes_replica_and_recovers(cluster_es, idx):
    cluster_es.delete_by_query(index=idx, query={"match_all": {}}, refresh=True)
    # 마스터가 아닌 노드에 primary 가 있는 샤드를 고른다 (마스터를 죽이면 재선출까지 섞여 관찰이 복잡해진다)
    master = next(n["name"] for n in cluster_es.cat.nodes(format="json", h="name,master") if n["master"] == "*")
    primary_node = {s["shard"]: s["node"] for s in shards(cluster_es, idx) if s["prirep"] == "p"}
    target_shards = {int(k) for k, v in primary_node.items() if v != master}
    assert target_shards, "primary 가 전부 마스터에 있음"
    doc = next(d for d in (f"x{i}" for i in range(100)) if cluster_es.search_shards(index=idx, routing=d)["shards"][0][0]["shard"] in target_shards)
    r = cluster_es.index(index=idx, id=doc, document={"v": 1}, refresh=True)
    assert r["_shards"] == {"total": 2, "successful": 2, "failed": 0} and r["_primary_term"] == 1
    shard_x = cluster_es.search_shards(index=idx, routing=doc)["shards"][0][0]["shard"]
    victim = primary_node[str(shard_x)]

    node(victim, "stop")
    try:
        wait_for(lambda: cluster_es.cluster.health()["number_of_nodes"] == 2, timeout=60, what="노드 2개")
        h = cluster_es.cluster.health(index=idx)
        assert h["status"] == "yellow" and h["active_primary_shards"] == 3   # 복제본이 primary 로 승격, 새 복제본은 (1분 지연 뒤) 재배치 예정
        s = shards(cluster_es, idx)
        assert [x["state"] for x in s if x["shard"] == str(shard_x) and x["prirep"] == "p"] == ["STARTED"]
        assert {x["node"] for x in s if x["state"] == "STARTED"} <= {n["name"] for n in cluster_es.cat.nodes(format="json", h="name")}
        assert any(x["state"] == "UNASSIGNED" for x in s)
        ex = cluster_es.cluster.allocation_explain(index=idx, shard=shard_x, primary=False)
        assert ex["unassigned_info"]["reason"] == "NODE_LEFT"
        assert ex["allocate_explanation"].startswith("The node containing this shard copy recently left the cluster. Elasticsearch is waiting for it to return.")   # index.unassigned.node_left.delayed_timeout 1m

        # 읽기/쓰기는 계속 된다. primary 가 바뀌었으니 _primary_term 이 오른다
        assert cluster_es.get(index=idx, id=doc)["_source"] == {"v": 1}
        r = cluster_es.index(index=idx, id=doc, document={"v": 2}, refresh=True)
        assert r["_primary_term"] == 2
        assert r["_shards"]["total"] == 2 and r["_shards"]["successful"] == 1   # 복제본 하나가 없으니 1/2
        # 활성 복제본 2개를 요구하면 timeout 까지 기다리다 503. 클라이언트는 기본으로 503 을 다른 노드에 재시도(retry_on_status)하므로
        # 죽은 노드를 만나 ConnectionError 로 끝날 수 있다 → 재시도를 끄고 서버 응답을 그대로 본다
        with pytest.raises(ApiError) as e:
            cluster_es.options(max_retries=0).index(index=idx, id=doc, document={"v": 3}, wait_for_active_shards=2, timeout="2s")
        assert e.value.meta.status == 503 and e.value.body["error"]["type"] == "unavailable_shards_exception"
        assert "Not enough active copies to meet shard count of [2] (have 1, needed 2)" in e.value.body["error"]["reason"]
    finally:
        node(victim, "start")
    h = cluster_es.cluster.health(index=idx, wait_for_status="green", timeout="120s")
    assert h["status"] == "green" and h["number_of_nodes"] == 3
    assert cluster_es.get(index=idx, id=doc)["_source"] == {"v": 2}            # 돌아온 노드의 옛 복제본은 새 primary 를 따라잡는다
    assert cluster_es.get(index=idx, id=doc)["_primary_term"] == 2
