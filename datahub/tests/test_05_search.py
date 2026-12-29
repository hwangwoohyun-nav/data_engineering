"""notes/05-search.md 의 증거: searchAcrossEntities(query/필터/facet/정렬), 쿼리 문법, autocomplete, scroll, aggregate, browse, 인덱스 문서, 그래프 인덱스."""
import pytest
import requests

from conftest import SEARCH, dataset_urn, gql, unique, wait_for, wait_indexed
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.metadata.schema_classes import (DatasetPropertiesClass, GlobalTagsClass, OwnerClass, OwnershipClass,
                                             OwnershipTypeClass, TagAssociationClass)

SEARCH_Q = """query($q: String!, $f: [AndFilterInput!], $count: Int, $sort: SearchSortInput) {
  searchAcrossEntities(input: {query: $q, types: [DATASET], orFilters: $f, start: 0, count: $count, sortInput: $sort}) {
    total searchResults { entity { urn ... on Dataset { name } } matchedFields { name value } }
    facets { field aggregations { value count } } } }"""


@pytest.fixture(scope="module")
def data(graph, emitter, urns):
    """이름/설명/태그/소유자가 다른 dataset 4개. 접두사 learn_<모듈 uuid>_ 로 다른 모듈과 섞이지 않게 한다."""
    prefix = unique("05")
    tag = f"urn:li:tag:{prefix}_tag"
    rows = {"exact": ("payments ledger for finance", True), "exact_copy": ("copy of ledger", True),
            "other": ("customer addresses zip", False), "dim_customer": ("dimension table of customers", True)}
    urn_of = {}
    for suffix, (desc, tagged) in rows.items():
        u = dataset_urn(f"{prefix}_{suffix}")
        urn_of[suffix] = u
        urns.append(u)
        emitter.emit_mcps([
            MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description=desc, name="customer" if suffix == "dim_customer" else None)),
            MetadataChangeProposalWrapper(entityUrn=u, aspect=GlobalTagsClass(tags=[TagAssociationClass(tag=tag)] if tagged else [])),
            MetadataChangeProposalWrapper(entityUrn=u, aspect=OwnershipClass(owners=[OwnerClass(owner="urn:li:corpuser:datahub", type=OwnershipTypeClass.DATAOWNER)]))])
    for u in urn_of.values():
        wait_indexed(graph, u)
    return prefix, tag, urn_of


def names(result):
    return [r["entity"]["urn"].split(",")[1] for r in result["searchResults"]]


def search(graph, q, f=None, count=10, sort=None):
    return gql(graph, SEARCH_Q, {"q": q, "f": f, "count": count, "sort": sort})["searchAcrossEntities"]


def test_query_tokenizes_name_and_ranks_exact_first(graph, data):
    prefix, tag, urn_of = data
    mine = [{"and": [{"field": "id", "values": [f"{prefix}_{x}" for x in urn_of]}]}]                 # 다른 모듈의 잔여 엔터티(learn 토큰) 가 섞이지 않게 이 모듈의 4개로 한정
    r = search(graph, f"{prefix}_exact", mine)
    assert r["total"] == 4                      # learn / <uuid> / exact 토큰이 하나라도 맞으면 걸린다
    assert names(r)[0] == f"{prefix}_exact" and names(r)[1] == f"{prefix}_exact_copy"   # 정확/접두 일치가 앞
    assert {m["name"] for m in r["searchResults"][0]["matchedFields"]} >= {"urn", "id"}
    assert search(graph, f'"{prefix}_exact"')["total"] == 2        # 구문 검색은 exact, exact_copy 만
    assert names(search(graph, f"{prefix}_ex*")) == [f"{prefix}_exact", f"{prefix}_exact_copy"]   # 와일드카드
    assert names(search(graph, f"{prefix}_exct~1")) == [f"{prefix}_exact"]                         # 퍼지


def test_description_words_are_searchable(graph, data):
    prefix, tag, urn_of = data
    assert sorted(names(search(graph, "ledger"))) == sorted([f"{prefix}_exact", f"{prefix}_exact_copy"])
    assert names(search(graph, "zip")) == [f"{prefix}_other"]


def test_fielded_query_syntax(graph, data):
    prefix, tag, urn_of = data
    assert search(graph, f"tags:{tag.split(':')[-1]}")["total"] == 3     # tags: 는 된다
    assert search(graph, f"name:{prefix}_other")["total"] == 0           # name:/description: 은 쿼리 문법이 아니다 → 필터로
    assert search(graph, "description:ledger")["total"] == 0


def test_filters_and_facets(graph, data):
    prefix, tag, urn_of = data
    learn = {"field": "platform", "values": ["urn:li:dataPlatform:learn"]}
    r = search(graph, "*", [{"and": [{"field": "tags", "values": [tag], "condition": "EQUAL"}]}])
    assert r["total"] == 3
    facets = {f["field"]: {a["value"]: a["count"] for a in f["aggregations"]} for f in r["facets"]}
    assert facets["tags"][tag] == 3 and facets["owners"]["urn:li:corpuser:datahub"] == 3 and facets["platform"]["urn:li:dataPlatform:learn"] == 3
    r = search(graph, "*", [{"and": [{"field": "tags", "values": [tag], "negated": True}, learn, {"field": "id", "values": [f"{prefix}_other", f"{prefix}_exact"]}]}])
    assert names(r) == [f"{prefix}_other"]                               # negated + and 조합, values 는 OR
    r = search(graph, "*", [{"and": [{"field": "id", "values": [f"{prefix}_exact"]}]}, {"and": [{"field": "id", "values": [f"{prefix}_other"]}]}])
    assert sorted(names(r)) == sorted([f"{prefix}_exact", f"{prefix}_other"])   # orFilters 바깥은 OR
    # name 인덱스 필드는 datasetProperties.name 에서 온다. 안 준 dataset 은 name 이 없어 안 걸린다
    assert names(search(graph, "*", [{"and": [{"field": "name", "values": ["customer"], "condition": "EQUAL"}, learn]}])) == [f"{prefix}_dim_customer"]
    assert search(graph, "*", [{"and": [{"field": "name", "values": ["exact"], "condition": "CONTAIN"}, learn]}])["total"] == 0
    assert search(graph, "*", [{"and": [{"field": "description", "values": ["ledger"], "condition": "CONTAIN"}, learn]}])["total"] == 2
    assert search(graph, "*", [{"and": [{"field": "hasOwners", "values": ["true"]}, learn]}])["total"] >= 4


def test_sort_and_scroll(graph, data):
    prefix, tag, urn_of = data
    mine = [{"and": [{"field": "id", "values": [f"{prefix}_{x}" for x in urn_of]}]}]
    r = search(graph, prefix, mine, sort={"sortCriterion": {"field": "name", "sortOrder": "DESCENDING"}})
    assert r["total"] == 4
    S = """query($q: String!, $f: [AndFilterInput!], $sid: String, $count: Int) { scrollAcrossEntities(input: {query: $q, types: [DATASET], orFilters: $f, scrollId: $sid, count: $count, keepAlive: "1m"}) {
            nextScrollId count searchResults { entity { urn } } } }"""
    p1 = gql(graph, S, {"q": prefix, "f": mine, "count": 3})["scrollAcrossEntities"]
    assert len(p1["searchResults"]) == 3 and p1["nextScrollId"]
    p2 = gql(graph, S, {"q": prefix, "f": mine, "sid": p1["nextScrollId"], "count": 3})["scrollAcrossEntities"]
    assert len(p2["searchResults"]) == 1 and p2["nextScrollId"] is None
    assert p2["count"] == 3      # count 는 "요청한 페이지 크기" 의 메아리지 결과 건수가 아니다
    seen = {r["entity"]["urn"] for r in p1["searchResults"] + p2["searchResults"]}
    assert seen == set(urn_of.values())


def test_autocomplete_and_aggregate(graph, data):
    prefix, tag, urn_of = data
    r = gql(graph, "query($q: String!) { autoComplete(input: {type: DATASET, query: $q, limit: 5}) { suggestions entities { urn } } }",
            {"q": f"{prefix}_ex"})["autoComplete"]
    assert r["suggestions"][:2] == [f"{prefix}_exact", f"{prefix}_exact_copy"]
    r = gql(graph, """query($f: [AndFilterInput!]) { aggregateAcrossEntities(input: {query: "*", types: [DATASET], facets: ["tags", "hasOwners"], orFilters: $f}) {
                        facets { field aggregations { value count } } } }""",
            {"f": [{"and": [{"field": "id", "values": list(f"{prefix}_{s}" for s in ("exact", "exact_copy", "other", "dim_customer"))}]}]})["aggregateAcrossEntities"]
    facets = {f["field"]: {a["value"]: a["count"] for a in f["aggregations"]} for f in r["facets"]}
    assert facets["tags"] == {tag: 3} and facets["hasOwners"] == {"true": 4}


def test_browse_groups_only_containers(graph, data):
    r = gql(graph, 'query { browseV2(input: {type: DATASET, path: [], start: 0, count: 50}) { groups { name count entity { urn } } } }')["browseV2"]
    groups = {x["name"]: x for x in r["groups"]}
    assert groups["Default"]["count"] >= 4 and groups["Default"]["entity"] is None   # 컨테이너 없는 dataset 들의 가상 폴더
    r = gql(graph, 'query { browseV2(input: {type: DATASET, path: ["Default"], start: 0, count: 50}) { groups { name } } }')["browseV2"]
    assert r["groups"] == []     # 잎(dataset) 은 browse 결과에 안 나온다 → 검색에 browsePathV2 필터로 가져온다


def test_search_index_document_and_mapping(data):
    prefix, tag, urn_of = data
    u = urn_of["dim_customer"]
    doc = requests.get(f"{SEARCH}/datasetindex_v2/_search", params={"q": f'urn:"{u}"'}, timeout=10).json()["hits"]["hits"][0]["_source"]
    assert doc["id"] == f"{prefix}_dim_customer" and doc["name"] == "customer" and doc["platform"] == "urn:li:dataPlatform:learn"
    assert doc["tags"] == [tag] and doc["hasTags"] is True and doc["owners"] == ["urn:li:corpuser:datahub"] and doc["hasOwners"] is True
    assert doc["browsePathV2"] == "␟Default" and doc["description"] == "dimension table of customers"
    props = requests.get(f"{SEARCH}/datasetindex_v2/_mapping", timeout=10).json()["datasetindex_v2"]["mappings"]["properties"]
    assert props["name"]["type"] == "keyword" and set(props["name"]["fields"]) >= {"delimited", "keyword", "ngram"}
    assert props["name"]["fields"]["delimited"]["analyzer"] == "word_delimited"       # 이름을 _ 등으로 쪼개 토큰화
    assert props["name"]["fields"]["ngram"]["type"] == "search_as_you_type"            # autocomplete 용
    assert props["tags"]["analyzer"] == "urn_component"


def test_graph_index_edges(graph, data):
    prefix, tag, urn_of = data
    u = urn_of["exact"]
    def edges():
        hits = requests.post(f"{SEARCH}/graph_service_v1/_search", json={"query": {"term": {"source.urn": u}}}, timeout=10).json()["hits"]["hits"]
        return sorted((h["_source"]["relationshipType"], h["_source"]["destination"]["urn"]) for h in hits)
    # 그래프 인덱스는 검색 인덱스와 따로 갱신된다 (wait_indexed 가 참이어도 엣지는 아직 없을 수 있다)
    wait_for(lambda: len(edges()) == 2, what="graph edges indexed")
    assert edges() == [("OwnedBy", "urn:li:corpuser:datahub"), ("TaggedWith", tag)]
    assert [(r.relationship_type, r.urn) for r in graph.get_related_entities(u, ["OwnedBy"], graph.RelationshipDirection.OUTGOING)] == [("OwnedBy", "urn:li:corpuser:datahub")]
    r = gql(graph, 'query($u: String!) { dataset(urn: $u) { relationships(input: {types: ["TaggedWith"], direction: OUTGOING}) { total relationships { entity { urn } } } } }', {"u": u})
    assert r["dataset"]["relationships"]["relationships"][0]["entity"]["urn"] == tag
