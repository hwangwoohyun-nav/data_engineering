"""notes/14-operations.md 의 증거: fs 스냅샷 저장소/생성/복원(이름 바꿔 복원), 증분 스냅샷, _cat API, 클러스터 설정 우선순위, 인덱스 블록, 통계."""
import uuid

import pytest
from elasticsearch import ApiError, BadRequestError, helpers


@pytest.fixture(scope="module")
def repo(es):
    name = f"learn-repo-{uuid.uuid4().hex[:8]}"
    es.snapshot.create_repository(name=name, repository={"type": "fs", "settings": {"location": name}})   # path.repo 기준 상대 경로
    yield name
    for s in es.snapshot.get(repository=name, snapshot="_all")["snapshots"]:
        es.snapshot.delete(repository=name, snapshot=s["snapshot"])
    es.snapshot.delete_repository(name=name)


def test_snapshot_create_restore_and_incremental(es, repo, index):
    idx = index(prefix="snap", settings={"number_of_replicas": 0, "number_of_shards": 1})
    helpers.bulk(es, ({"_index": idx, "_id": str(i), "_source": {"n": i}} for i in range(100)), refresh=True)
    es.indices.flush(index=idx)
    v = es.snapshot.verify_repository(name=repo)
    assert len(v["nodes"]) == 1

    s0 = es.snapshot.create(repository=repo, snapshot="s0", indices=idx, wait_for_completion=True)["snapshot"]
    assert s0["state"] == "SUCCESS" and set(s0["indices"]) == {idx, ".tasks"}          # 기본 include_global_state=true: 시스템 인덱스(feature state)도 딸려온다
    assert s0["feature_states"][0]["feature_name"] == "tasks"
    snap = lambda name: es.snapshot.create(repository=repo, snapshot=name, indices=idx, include_global_state=False, wait_for_completion=True)["snapshot"]
    s1 = snap("s1")
    assert s1["state"] == "SUCCESS" and s1["indices"] == [idx] and s1["shards"] == {"total": 1, "failed": 0, "successful": 1}

    helpers.bulk(es, ({"_index": idx, "_id": str(i), "_source": {"n": i}} for i in range(100, 150)), refresh=True)
    es.indices.flush(index=idx)
    s2 = snap("s2")
    st = es.snapshot.status(repository=repo, snapshot="s2")["snapshots"][0]["stats"]
    assert 0 < st["incremental"]["file_count"] < st["total"]["file_count"]       # 새 세그먼트 파일만 복사 (세그먼트 불변 덕)

    # 열린 같은 이름 인덱스 위에는 복원 불가
    with pytest.raises(ApiError) as e:
        es.snapshot.restore(repository=repo, snapshot="s1", indices=idx, wait_for_completion=True)
    assert "cannot restore index" in str(e.value) and "already exists in the cluster" in str(e.value)

    # 이름을 바꿔 복원 → 시점(100건) 그대로
    copy = f"{idx}-restored"
    try:
        r = es.snapshot.restore(repository=repo, snapshot="s1", indices=idx, rename_pattern="(.+)", rename_replacement="$1-restored", wait_for_completion=True)
        assert r["snapshot"]["indices"] == [copy] and r["snapshot"]["shards"]["successful"] == 1
        assert es.count(index=copy)["count"] == 100 and es.count(index=idx)["count"] == 150
    finally:
        es.indices.delete(index=copy, ignore_unavailable=True)

    # 인덱스를 지운 뒤 s2 복원 → 150건
    es.indices.delete(index=idx)
    es.snapshot.restore(repository=repo, snapshot="s2", indices=idx, wait_for_completion=True)
    assert es.count(index=idx)["count"] == 150
    names = [s["snapshot"] for s in es.snapshot.get(repository=repo, snapshot="_all")["snapshots"]]
    assert names == ["s0", "s1", "s2"]
    es.snapshot.delete(repository=repo, snapshot="s1")                            # s1 을 지워도 s2 는 완전하다 (공유 파일은 참조가 남는 한 유지)
    es.indices.delete(index=idx)
    es.snapshot.restore(repository=repo, snapshot="s2", indices=idx, wait_for_completion=True)
    assert es.count(index=idx)["count"] == 150


def test_cat_apis(es, index):
    idx = index(prefix="cat", settings={"number_of_replicas": 0})
    es.index(index=idx, document={"a": 1}, refresh=True)
    rows = es.cat.indices(index=idx, format="json", h="index,health,status,pri,rep,docs.count", bytes="b")
    assert rows == [{"index": idx, "health": "green", "status": "open", "pri": "1", "rep": "0", "docs.count": "1"}]   # 값은 전부 문자열
    assert es.cat.health(format="json")[0]["status"] in ("green", "yellow")
    nodes = es.cat.nodes(format="json", h="name,heap.percent,node.role,master")
    assert len(nodes) == 1 and nodes[0]["master"] == "*"
    text = es.cat.shards(index=idx, v=True)                                       # 기본은 사람용 텍스트
    assert text.body.splitlines()[0].split()[:3] == ["index", "shard", "prirep"]
    tp = {r["name"]: r for r in es.cat.thread_pool(thread_pool_patterns="write,search", format="json", h="name,active,queue,rejected")}
    assert {"write", "search"} <= set(tp) and tp["write"]["rejected"] == "0"


def test_cluster_settings_precedence(es):
    key = "cluster.routing.allocation.enable"
    es.cluster.put_settings(persistent={key: "primaries"}, transient={key: "all"})
    try:
        s = es.cluster.get_settings(flat_settings=True)
        assert s["persistent"][key] == "primaries" and s["transient"][key] == "all"
        eff = es.cluster.get_settings(flat_settings=True, include_defaults=True)
        assert "defaults" in eff and eff["defaults"]["cluster.routing.allocation.disk.watermark.low"] == "85%"
        # 적용 순서: transient > persistent > elasticsearch.yml > 기본값. allocation_explain 으로 효과 확인 대신 설정값만 본다
        es.cluster.put_settings(transient={key: None})                            # null = 제거
        assert key not in es.cluster.get_settings(flat_settings=True)["transient"]
    finally:
        es.cluster.put_settings(persistent={key: None}, transient={key: None})
    assert es.cluster.get_settings(flat_settings=True)["persistent"] == {} or key not in es.cluster.get_settings(flat_settings=True)["persistent"]


def test_index_write_block(es, index):
    idx = index(prefix="blk", settings={"number_of_replicas": 0})
    es.index(index=idx, id="1", document={"a": 1}, refresh=True)
    r = es.indices.add_block(index=idx, block="write")
    assert r["acknowledged"] and r["indices"][0]["blocked"]
    with pytest.raises(ApiError) as e:
        es.index(index=idx, id="2", document={"a": 2})
    assert e.value.meta.status == 403 and e.value.body["error"]["type"] == "cluster_block_exception"
    assert "index write (api)" in str(e.value)
    assert es.get(index=idx, id="1")["found"]                                     # 읽기는 된다
    es.indices.put_settings(index=idx, settings={"index.blocks.write": False})    # 해제
    es.index(index=idx, id="2", document={"a": 2})
    with pytest.raises(BadRequestError):                                           # read_only_allow_delete 는 디스크 꽉 찼을 때 ES 가 자동으로 건다
        es.indices.add_block(index=idx, block="nope")


def test_stats_and_tasks(es, index):
    idx = index(prefix="st", settings={"number_of_replicas": 0})
    helpers.bulk(es, ({"_index": idx, "_source": {"n": i}} for i in range(500)), refresh=True)
    for _ in range(3):
        es.search(index=idx, query={"match_all": {}})
    st = es.indices.stats(index=idx, metric="search,docs,store")["indices"][idx]["total"]
    assert st["search"]["query_total"] == 3 and st["docs"]["count"] == 500 and st["store"]["size_in_bytes"] > 0
    ns = next(iter(es.nodes.stats(metric="jvm,os")["nodes"].values()))
    assert 0 < ns["jvm"]["mem"]["heap_used_percent"] < 100 and ns["jvm"]["mem"]["heap_max_in_bytes"] == 1024 ** 3
    cs = es.cluster.stats()
    assert cs["indices"]["count"] >= 1 and cs["nodes"]["count"]["total"] == 1
    tasks = es.tasks.list(actions="indices:data/write/reindex", detailed=True)["nodes"]
    assert all(not n["tasks"] for n in tasks.values())                            # 돌고 있는 reindex 없음 (10장에서 task API)
