"""notes/00-setup.md 의 증거: 보안 플러그인(TLS + basic auth) 접속, 번들 플러그인, 클러스터 상태(green/yellow), 인덱스→문서→검색→삭제 왕복, 응답 타입."""
import uuid

import pytest
import requests
from opensearchpy import AuthenticationException, NotFoundError
from opensearchpy import ConnectionError as OSConnectionError
from opensearchpy.helpers import bulk  # noqa: F401  (클라이언트에 helpers 가 같이 들어 있음을 확인)

from conftest import PASSWORD, URL, make_client


def test_info(osc):
    info = osc.info()
    assert info["version"]["distribution"] == "opensearch"      # ES 에는 없는 필드. 클라이언트/도구가 ES 와 구분하는 근거
    assert info["version"]["number"] == "3.10.1"
    assert info["version"]["minimum_index_compatibility_version"] == "2.0.0"   # 2.x 에서 만든 인덱스는 그대로 읽는다
    assert info["version"]["minimum_wire_compatibility_version"] == "2.19.0"   # 2.19 노드와 같은 클러스터에 섞일 수 있다 (롤링 업그레이드)
    assert info["version"]["build_type"] == "tar"               # docker 이미지도 tar 배포본을 그대로 담는다
    assert info["cluster_name"] == "learn"
    assert info["tagline"] == "The OpenSearch Project: https://opensearch.org/"


def test_response_is_plain_dict(osc):
    """opensearch-py 의 응답은 그냥 dict 다 (elasticsearch-py 9 의 ObjectApiResponse 같은 래퍼가 없다). 헤더/상태 코드는 응답에 없다."""
    info = osc.info()
    assert type(info) is dict
    assert type(osc.indices.exists(index="learn-nope")) is bool
    # 헤더는 클라이언트가 안 주므로 requests 로 직접 본다: 평범한 application/json (ES 9 의 벤더 미디어 타입이 아님)
    r = requests.get(URL, auth=("admin", PASSWORD), verify=False)
    assert r.status_code == 200 and r.headers["content-type"] == "application/json; charset=UTF-8"


def test_security_plugin_requires_auth():
    """보안 플러그인이 켜져 있으면 인증 없는 요청은 401 (Basic realm). 비밀번호가 틀려도 401."""
    with pytest.raises(AuthenticationException) as e:
        make_client(user=None).info()
    assert e.value.status_code == 401
    with pytest.raises(AuthenticationException):
        make_client(password="wrong").info()
    r = requests.get(URL, verify=False)
    assert r.status_code == 401 and r.headers["www-authenticate"] == 'Basic realm="OpenSearch Security"'
    # 평문 http 로는 아예 못 붙는다 (TLS 전용)
    with pytest.raises(requests.exceptions.ConnectionError):
        requests.get(URL.replace("https://", "http://"), timeout=5)


def test_authinfo_and_bundled_plugins(osc):
    """`_plugins/...` 경로가 플러그인 REST 다. admin 은 all_access 역할. 공식 이미지엔 보안/k-NN/ISM/SQL/alerting/ML 등이 번들로 들어 있다."""
    me = osc.http.get("/_plugins/_security/authinfo")
    assert me["user_name"] == "admin" and me["roles"] == ["all_access"] and me["backend_roles"] == ["admin"]

    plugins = {p["component"] for p in osc.cat.plugins(format="json")}
    assert {"opensearch-security", "opensearch-knn", "opensearch-index-management", "opensearch-sql",
            "opensearch-alerting", "opensearch-notifications", "opensearch-ml", "opensearch-neural-search",
            "opensearch-job-scheduler", "analysis-nori"} <= plugins     # nori 만 Dockerfile 로 추가 설치
    assert len(plugins) >= 25


def test_single_node_roles(osc):
    nodes = osc.nodes.info()["nodes"]
    assert len(nodes) == 1
    (node,) = nodes.values()
    assert set(node["roles"]) == {"cluster_manager", "data", "ingest", "remote_cluster_client"}   # master → cluster_manager (2.x 에서 이름 변경)
    assert "ml" not in node["roles"]      # ES 와 달리 ml/transform 역할이 없다. ML 은 플러그인(ml-commons) 의 노드 설정


def test_fresh_cluster_already_has_system_indices(osc):
    """빈 클러스터처럼 보여도 플러그인들이 시스템 인덱스를 만들어 둔다 (보안 설정 `.opendistro_security`, ML 설정, 감사 로그 등). 처음 뜬 직후의 것들은 replica 0 이라 green.
    ISM/alerting 을 한 번 쓰면 `.opendistro-ism-config`/`.opendistro-alerting-*` 가 replica 1 로 생겨 단일 노드는 그 뒤로 yellow 다 (11/15장 뒤)."""
    h = osc.cluster.health()
    assert h["status"] in ("green", "yellow") and h["number_of_nodes"] == 1
    if h["status"] == "yellow":
        yellow = {r["index"] for r in osc.cat.indices(format="json", health="yellow", expand_wildcards="all", h="index")}
        assert yellow and all(i.startswith(".opendistro-") for i in yellow), yellow                # 학습 인덱스가 아니라 플러그인 인덱스만
    assert h["discovered_cluster_manager"] is True and h["discovered_master"] is True   # 둘 다 준다 (하위 호환)
    assert h["active_primary_shards"] >= 2
    names = {i["index"] for i in osc.cat.indices(format="json", expand_wildcards="all")}
    assert ".opendistro_security" in names and ".plugins-ml-config" in names
    sec = osc.cat.indices(index=".opendistro_security", format="json", expand_wildcards="all")[0]
    assert sec["rep"] == "0" and sec["health"] == "green"
    assert any(n.startswith("security-auditlog-") for n in names)   # 데모 설정은 감사 로그 on: 인증 실패 같은 이벤트가 날짜 인덱스에 쌓인다


def test_health_depends_on_replica_assignment(osc, index):
    """기본 설정(replica 1)으로 인덱스를 만들면 단일 노드에선 replica 를 둘 곳이 없어 그 인덱스는 yellow."""
    name = index(prefix="h")
    settings = osc.indices.get_settings(index=name)[name]["settings"]["index"]
    assert settings["number_of_shards"] == "1"
    assert settings["number_of_replicas"] == "1"
    assert settings["replication"]["type"] == "DOCUMENT"   # 기본은 문서 복제. SEGMENT 는 08장
    h = osc.cluster.health(index=name)
    assert h["status"] == "yellow"
    assert h["unassigned_shards"] == 1 and h["active_primary_shards"] == 1
    assert osc.cluster.health()["status"] == "yellow"      # 클러스터 상태는 가장 나쁜 인덱스를 따른다

    osc.indices.put_settings(index=name, body={"index": {"number_of_replicas": 0}})
    # 주의: opensearch-py 는 `timeout`(키워드든 params 든) 을 항상 HTTP 요청 타임아웃(초) 으로 가로챈다. "10s" 는 urllib3 에서 터진다
    with pytest.raises(OSConnectionError, match="Timeout value connect was 10s"):
        osc.cluster.health(index=name, wait_for_status="green", timeout="10s")
    with pytest.raises(OSConnectionError, match="Timeout value connect was 10s"):
        osc.cluster.health(index=name, wait_for_status="green", params={"timeout": "10s"})
    # API 의 timeout 쿼리 파라미터를 꼭 주려면 URL 에 직접 쓴다. 기본값(30s) 이면 생략해도 된다
    h = osc.http.get(f"/_cluster/health/{name}?wait_for_status=green&timeout=10s")
    assert h["status"] == "green" and h["unassigned_shards"] == 0


def test_index_search_delete_roundtrip(osc, index):
    name = index(prefix="rt", settings={"number_of_replicas": 0})
    r = osc.index(index=name, id="1", body={"title": "hello opensearch", "views": 3}, refresh="wait_for")
    assert r["result"] == "created" and r["_version"] == 1
    assert "_type" not in r                                  # 7.x 의 _type 은 사라졌다 (URL 에도 _doc 를 쓰지 않는다)

    hits = osc.search(index=name, body={"query": {"match": {"title": "hello"}}})["hits"]
    assert hits["total"] == {"value": 1, "relation": "eq"}
    assert hits["hits"][0]["_source"] == {"title": "hello opensearch", "views": 3}
    assert hits["hits"][0]["_score"] > 0

    assert osc.get(index=name, id="1")["_source"]["views"] == 3
    assert not osc.exists(index=name, id="missing")          # HEAD 404 → False
    with pytest.raises(NotFoundError):
        osc.get(index=name, id="missing")                    # GET 404 → 예외

    assert osc.delete(index=name, id="1")["result"] == "deleted"
    osc.indices.delete(index=name)
    assert not osc.indices.exists(index=name)
    with pytest.raises(NotFoundError):
        osc.search(index=name, body={"query": {"match_all": {}}})


def test_index_into_missing_index_auto_creates(osc):
    """존재하지 않는 인덱스에 문서를 넣으면 자동 생성된다 (action.auto_create_index 기본 true). 매핑은 동적으로 추정."""
    name = f"learn-auto-{uuid.uuid4().hex[:8]}"
    try:
        assert osc.cluster.get_settings(include_defaults=True)["defaults"]["action"]["auto_create_index"] == "true"
        assert not osc.indices.exists(index=name)
        osc.index(index=name, body={"msg": "auto"})
        assert osc.indices.exists(index=name)
        props = osc.indices.get_mapping(index=name)[name]["mappings"]["properties"]
        assert props["msg"]["type"] == "text"
    finally:
        osc.indices.delete(index=name, ignore_unavailable=True)


def test_search_without_refresh_is_not_visible(osc, index):
    """refresh 없이 index 한 직후엔 검색에 안 보인다 (근실시간). get 은 보인다. 01장에서 자세히."""
    name = index(prefix="nrt", settings={"number_of_replicas": 0, "refresh_interval": "30s"})
    osc.index(index=name, id="1", body={"a": 1})
    assert osc.search(index=name, body={"query": {"match_all": {}}})["hits"]["total"]["value"] == 0
    assert osc.get(index=name, id="1")["_source"] == {"a": 1}
    osc.indices.refresh(index=name)
    assert osc.search(index=name, body={"query": {"match_all": {}}})["hits"]["total"]["value"] == 1
