"""notes/08-shards-cluster.md 의 증거 (3 노드 클러스터 필요): 샤드/복제 배치, number_of_shards 불변, _id 라우팅/routing, 노드 정지 → yellow → replica 승격 → 복귀 green, allocation explain, segment replication."""
import time

import pytest
from opensearchpy import NotFoundError, RequestError

from conftest import node, wait_for


def shards(osc, index):
    return osc.cat.shards(index=index, format="json", h="index,shard,prirep,state,node,docs")


def test_three_nodes_and_cluster_manager(cluster_osc):
    nodes = cluster_osc.cat.nodes(format="json", h="name,node.role,cluster_manager")
    assert sorted(n["name"] for n in nodes) == ["os1", "os2", "os3"]
    assert [n["cluster_manager"] for n in nodes].count("*") == 1            # 선출된 cluster manager 하나 (ES 의 master 열이 cluster_manager 로)
    assert all(n["node.role"] == "dimr" for n in nodes)                      # data, ingest, cluster_manager(m), remote_cluster_client
    assert cluster_osc.cluster.health()["number_of_nodes"] == 3
    state = cluster_osc.cluster.state(metric="master_node,cluster_manager_node,nodes")
    assert state["master_node"] in state["nodes"] and state["cluster_manager_node"] == state["master_node"]   # 새 이름과 옛 이름 둘 다


def test_shard_placement_and_replica_changes(cluster_osc, cluster_index):
    name = cluster_index(prefix="sh", settings={"number_of_shards": 2, "number_of_replicas": 1})
    cluster_osc.cluster.health(index=name, wait_for_status="green")
    s = shards(cluster_osc, name)
    assert len(s) == 4 and sorted(x["prirep"] for x in s) == ["p", "p", "r", "r"]
    for shard in ("0", "1"):
        p = [x for x in s if x["shard"] == shard and x["prirep"] == "p"][0]
        r = [x for x in s if x["shard"] == shard and x["prirep"] == "r"][0]
        assert p["node"] != r["node"]                                        # 같은 샤드의 primary/replica 는 다른 노드
    with pytest.raises(RequestError) as e:                                   # 샤드 수는 못 바꾼다 (reindex/split/shrink)
        cluster_osc.indices.put_settings(index=name, body={"index.number_of_shards": 3})
    assert "Can't update non dynamic settings [[index.number_of_shards]]" in e.value.info["error"]["reason"]
    cluster_osc.indices.put_settings(index=name, body={"index.number_of_replicas": 2})   # replica 는 동적
    h = cluster_osc.cluster.health(index=name, wait_for_status="green")
    assert h["active_shards"] == 6
    cluster_osc.indices.put_settings(index=name, body={"index.number_of_replicas": 3})   # 노드 3개에 복제본 3 = 4 카피 → 하나는 둘 곳이 없다
    h = cluster_osc.cluster.health(index=name)
    assert h["status"] == "yellow" and h["unassigned_shards"] == 2
    expl = cluster_osc.cluster.allocation_explain(body={"index": name, "shard": 0, "primary": False})
    assert expl["can_allocate"] == "no"
    assert any("same_shard" in d["decider"] for n in expl["node_allocation_decisions"] for d in n.get("deciders", []))   # 같은 샤드 카피는 같은 노드 불가
    cluster_osc.indices.put_settings(index=name, body={"index.number_of_replicas": 1})
    cluster_osc.cluster.health(index=name, wait_for_status="green")


def test_id_routing_and_custom_routing(cluster_osc, cluster_index):
    """문서는 hash(_routing) % 샤드수 로 간다. _routing 기본은 _id. routing 을 주면 같은 값끼리 한 샤드에 모이고, 읽을 때도 같은 routing 이 필요하다."""
    name = cluster_index(prefix="rt", settings={"number_of_shards": 2, "number_of_replicas": 1})
    cluster_osc.cluster.health(index=name, wait_for_status="green")
    for i in range(20):
        cluster_osc.index(index=name, id=str(i), body={"i": i})
    cluster_osc.indices.refresh(index=name)
    docs = {(x["shard"], x["prirep"]): int(x["docs"]) for x in shards(cluster_osc, name)}
    assert docs[("0", "p")] + docs[("1", "p")] == 20 and 0 < docs[("0", "p")] < 20          # 두 샤드에 나뉨
    assert docs[("0", "p")] == docs[("0", "r")] and docs[("1", "p")] == docs[("1", "r")]     # replica 는 같은 수

    target = cluster_osc.search_shards(index=name, routing="user-1")["shards"][0][0]["shard"]   # 이 routing 값이 갈 샤드
    for i in range(5):
        cluster_osc.index(index=name, id=f"u1-{i}", body={"i": i}, routing="user-1")
    cluster_osc.indices.refresh(index=name)
    after = {(x["shard"], x["prirep"]): int(x["docs"]) for x in shards(cluster_osc, name)}
    assert after[(str(target), "p")] == docs[(str(target), "p")] + 5                         # 5 건이 모두 한 샤드로
    with pytest.raises(NotFoundError):
        cluster_osc.get(index=name, id="u1-0")                                               # routing 없이 get 하면 다른 샤드를 봐서 404
    assert cluster_osc.get(index=name, id="u1-0", routing="user-1")["found"]
    r = cluster_osc.search(index=name, body={"query": {"match_all": {}}}, routing="user-1")   # 검색도 그 샤드만 (hits 에 그 샤드 문서 전부)
    assert r["_shards"]["total"] == 1 and r["hits"]["total"]["value"] == after[(str(target), "p")]
    assert cluster_osc.search(index=name, body={"query": {"match_all": {}}})["_shards"]["total"] == 2


def test_node_down_yellow_then_green(cluster_osc, cluster_index):
    """cluster manager 노드를 내리면 새 manager 가 뽑히고, 그 노드의 primary 는 다른 노드의 replica 가 승격돼 읽기/쓰기가 계속된다. 상태는 yellow(복제본 부족). 돌아오면 green."""
    name = cluster_index(prefix="down", settings={"number_of_shards": 2, "number_of_replicas": 1})
    cluster_osc.cluster.health(index=name, wait_for_status="green")
    cluster_osc.index(index=name, id="before", body={"x": 1}, refresh=True)
    manager = [n["name"] for n in cluster_osc.cat.nodes(format="json", h="name,cluster_manager") if n["cluster_manager"] == "*"][0]
    primaries_on_manager = [x["shard"] for x in shards(cluster_osc, name) if x["node"] == manager and x["prirep"] == "p"]

    node(manager, "stop")
    try:
        wait_for(lambda: cluster_osc.cluster.health()["number_of_nodes"] == 2, timeout=60, what="노드 2개")
        h = cluster_osc.cluster.health(index=name)
        assert h["status"] == "yellow" and h["active_primary_shards"] == 2             # primary 는 전부 살아 있다 (승격)
        new_manager = [n["name"] for n in cluster_osc.cat.nodes(format="json", h="name,cluster_manager") if n["cluster_manager"] == "*"][0]
        assert new_manager != manager
        s = shards(cluster_osc, name)
        assert all(x["node"] != manager for x in s if x["state"] == "STARTED")
        for shard in primaries_on_manager:
            assert [x for x in s if x["shard"] == shard and x["prirep"] == "p"][0]["state"] == "STARTED"
        assert [x for x in s if x["state"] == "UNASSIGNED"]                            # 복제본 일부는 미할당
        # 읽기/쓰기 계속 가능
        cluster_osc.index(index=name, id="during", body={"x": 2}, refresh=True)
        assert cluster_osc.search(index=name, body={"query": {"match_all": {}}})["hits"]["total"]["value"] == 2
        assert cluster_osc.get(index=name, id="before")["found"]
        # 기본 1분(index.unassigned.node_left.delayed_timeout) 동안은 재복제하지 않고 노드 복귀를 기다린다
        assert h["delayed_unassigned_shards"] >= 1
    finally:
        node(manager, "start")
    wait_for(lambda: cluster_osc.cluster.health()["number_of_nodes"] == 3, timeout=120, what="노드 3개")
    h = cluster_osc.cluster.health(index=name, wait_for_status="green")
    assert h["status"] == "green"
    assert cluster_osc.search(index=name, body={"query": {"match_all": {}}})["hits"]["total"]["value"] == 2   # 내려가 있던 동안의 쓰기도 복제됨
    assert cluster_osc.indices.stats(index=name)["_all"]["total"]["docs"]["count"] == 4                      # primary 2 + replica 2 카피


def test_segment_replication(cluster_osc, cluster_index):
    """index.replication.type=SEGMENT: replica 가 연산을 다시 실행하지 않고 primary 가 만든 세그먼트 파일을 복사한다. replica 의 CPU 를 아끼지만 replica 가시성이 조금 늦다(_cat/segment_replication 의 lag)."""
    seg = cluster_index(prefix="segrep", settings={"number_of_shards": 1, "number_of_replicas": 1, "replication.type": "SEGMENT"})
    doc = cluster_index(prefix="docrep", settings={"number_of_shards": 1, "number_of_replicas": 1})
    cluster_osc.cluster.health(index=f"{seg},{doc}", wait_for_status="green")
    assert cluster_osc.indices.get_settings(index=seg)[seg]["settings"]["index"]["replication"]["type"] == "SEGMENT"
    assert cluster_osc.indices.get_settings(index=doc)[doc]["settings"]["index"]["replication"]["type"] == "DOCUMENT"
    for i in range(50):
        cluster_osc.index(index=seg, id=str(i), body={"i": i})
    cluster_osc.indices.refresh(index=seg)
    rows = cluster_osc.http.get(f"/_cat/segment_replication/{seg}?format=json")
    assert len(rows) == 1 and rows[0]["shardId"] == f"[{seg}][0]"                 # replica 샤드마다 한 행
    assert {"checkpoints_behind", "bytes_behind", "current_lag", "last_completed_lag"} <= set(rows[0])
    wait_for(lambda: cluster_osc.http.get(f"/_cat/segment_replication/{seg}?format=json")[0]["checkpoints_behind"] == "0", timeout=30, what="replica 따라잡음")
    counts = {x["prirep"]: int(x["docs"]) for x in shards(cluster_osc, seg)}
    assert counts == {"p": 50, "r": 50}
    assert cluster_osc.http.get(f"/_cat/segment_replication/{doc}?format=json") == []   # 문서 복제 인덱스는 항목이 없다
    with pytest.raises(RequestError):                                                 # 복제 방식은 생성 뒤 못 바꾼다
        cluster_osc.indices.put_settings(index=doc, body={"index.replication.type": "SEGMENT"})
