"""notes/00-setup.md 의 증거: 서버 접속, 클러스터 상태(green/yellow), 인덱스→문서→검색→삭제 왕복, 응답 객체."""
import uuid

import pytest
from elasticsearch import NotFoundError
from elasticsearch.helpers import bulk  # noqa: F401  (클라이언트에 helpers 가 같이 들어 있음을 확인)
from elastic_transport import ObjectApiResponse


def test_info(es):
    info = es.info()
    assert info["version"]["number"] == "9.6.0"
    assert info["cluster_name"] in ("learn",)
    assert info["version"]["build_type"] in ("tar", "docker")   # 로컬 tar.gz 또는 docker compose
    assert info["tagline"] == "You Know, for Search"


def test_response_object(es):
    """응답은 dict 가 아니라 ObjectApiResponse. dict 처럼 인덱싱되고 .body/.meta 가 따로 있다."""
    resp = es.info()
    assert isinstance(resp, ObjectApiResponse)
    assert resp.meta.status == 200
    assert isinstance(resp.body, dict)
    assert resp["cluster_name"] == resp.body["cluster_name"]
    # 클라이언트가 Accept 로 벤더 미디어 타입을 보내고 서버도 그걸로 답한다 (버전 호환성 협상). 평범한 application/json 이 아니다
    assert resp.meta.headers["content-type"] == "application/vnd.elasticsearch+json;compatible-with=9"


def test_single_node_roles(es):
    nodes = es.nodes.info()["nodes"]
    assert len(nodes) == 1
    (node,) = nodes.values()
    assert {"master", "data", "ingest"} <= set(node["roles"])
    assert "analysis-nori" in {p["name"] for p in node["plugins"]}


def test_health_depends_on_replica_assignment(es, index):
    """빈 클러스터는 green. 기본 설정(replica 1)으로 인덱스를 만들면 단일 노드에선 replica 를 둘 곳이 없어 yellow."""
    name = index(prefix="h")
    settings = es.indices.get_settings(index=name)[name]["settings"]["index"]
    assert settings["number_of_shards"] == "1"       # 7.x 부터 기본 1 (5 가 아님)
    assert settings["number_of_replicas"] == "1"
    h = es.cluster.health(index=name)
    assert h["status"] == "yellow"
    assert h["unassigned_shards"] == 1 and h["active_primary_shards"] == 1

    es.indices.put_settings(index=name, settings={"number_of_replicas": 0})
    h = es.cluster.health(index=name, wait_for_status="green", timeout="10s")
    assert h["status"] == "green" and h["unassigned_shards"] == 0


def test_index_search_delete_roundtrip(es, index):
    name = index(prefix="rt", settings={"number_of_replicas": 0})
    r = es.index(index=name, id="1", document={"title": "hello elasticsearch", "views": 3}, refresh="wait_for")
    assert r["result"] == "created" and r["_version"] == 1

    hits = es.search(index=name, query={"match": {"title": "hello"}})["hits"]
    assert hits["total"]["value"] == 1
    assert hits["hits"][0]["_source"] == {"title": "hello elasticsearch", "views": 3}
    assert hits["hits"][0]["_score"] > 0

    assert es.get(index=name, id="1")["_source"]["views"] == 3
    assert not es.exists(index=name, id="missing")          # HEAD 응답: 404 면 falsy
    with pytest.raises(NotFoundError):
        es.get(index=name, id="missing")                    # GET 은 예외

    assert es.delete(index=name, id="1")["result"] == "deleted"
    es.indices.delete(index=name)
    assert not es.indices.exists(index=name)
    with pytest.raises(NotFoundError):
        es.search(index=name, query={"match_all": {}})


def test_index_into_missing_index_auto_creates(es):
    """존재하지 않는 인덱스에 문서를 넣으면 자동 생성된다 (action.auto_create_index 기본 true). 매핑은 동적으로 추정."""
    name = f"learn-auto-{uuid.uuid4().hex[:8]}"
    try:
        assert not es.indices.exists(index=name)
        es.index(index=name, document={"msg": "auto"})
        assert es.indices.exists(index=name)
        props = es.indices.get_mapping(index=name)[name]["mappings"]["properties"]
        assert props["msg"]["type"] == "text"
    finally:
        es.indices.delete(index=name, ignore_unavailable=True)


def test_search_without_refresh_is_not_visible(es, index):
    """refresh 없이 index 한 직후엔 검색에 안 보인다 (근실시간). get 은 보인다. 이 성질은 01장에서 자세히."""
    name = index(prefix="nrt", settings={"number_of_replicas": 0, "refresh_interval": "30s"})
    es.index(index=name, id="1", document={"a": 1})
    assert es.search(index=name, query={"match_all": {}})["hits"]["total"]["value"] == 0
    assert es.get(index=name, id="1")["_source"] == {"a": 1}
    es.indices.refresh(index=name)
    assert es.search(index=name, query={"match_all": {}})["hits"]["total"]["value"] == 1
