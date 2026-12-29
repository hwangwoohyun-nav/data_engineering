"""notes/03-search.md 의 증거: 검색 인덱스 구조, /search/query 문법·필터·정렬·facet, 색인 반영 시점, 삭제 표시, ES 유실과 reindex 앱."""
import json
import time

import pytest
import requests

from conftest import ES_URL, wait_for


@pytest.fixture(scope="module")
def svc(shop_service):
    return shop_service["name"]


def search(api, q, svc, index="table_search_index", **kw):
    """이 모듈의 서비스로 한정한 검색. 응답은 Elasticsearch 와 같은 hits 구조."""
    params = {"q": q, "index": index,
              "query_filter": json.dumps({"query": {"term": {"service.name.keyword": svc}}})}
    params.update(kw)
    return api.get("/search/query", **params)


def names(resp):
    return [h["_source"]["name"] for h in resp["hits"]["hits"]]


def test_entities_are_indexed_right_after_write(api, svc):
    t0 = time.monotonic()
    r = wait_for(lambda: (lambda x: x if x["hits"]["total"]["value"] == 6 else None)(search(api, "*", svc)),
                 timeout=20, what="6 tables indexed")
    assert time.monotonic() - t0 < 5  # 서버가 쓰기 직후 색인한다 (별도 배치 없음)
    hit = r["hits"]["hits"][0]
    # _index 는 물리 인덱스 이름. reindex 앱이 한 번 돌면 table_search_index 는 alias 가 되고 물리 이름은 *_rebuild_<ts>
    assert set(hit) >= {"_index", "_id", "_score", "_source"} and hit["_index"].startswith("table_search_index")
    # 인덱스 문서는 엔티티 + 검색용 비정규화 필드(columnNames, fqnParts, tags, owners, service/database 참조 ...)
    src = hit["_source"]
    assert {"name", "fullyQualifiedName", "entityType", "columnNames", "fqnParts", "tags", "owners",
            "service", "database", "databaseSchema", "deleted", "version"} <= set(src)
    assert src["entityType"] == "table" and hit["_id"] == src["id"]
    # Elasticsearch 에 직접 물어봐도 같은 문서 수
    es = requests.get(f"{ES_URL}/table_search_index/_count", json={"query": {"term": {"service.name.keyword": svc}}},
                      timeout=10).json()
    assert es["count"] == 6


def test_query_string_syntax(api, svc):
    assert names(search(api, "주문 헤더", svc)) == ["orders"]                    # 테이블 description
    assert set(names(search(api, "주문", svc))) == {"orders", "order_items"}     # 두 설명 모두 '주문' 포함
    assert names(search(api, "description:주문", svc)) and names(search(api, "고객", svc)) == ["customers"]
    assert names(search(api, "prod*", svc))[0] == "products"                    # 와일드카드
    assert names(search(api, "ordr~", svc))[0] == "orders"                      # 퍼지
    assert names(search(api, "sku", svc)) == ["products"]                       # 열 이름은 검색된다
    assert names(search(api, "이메일", svc)) == []                              # 열 description 은 기본 검색 대상이 아니다
    # 열 이름만 정확히 찾는 전용 API
    r = api.get("/search/fieldQuery", fieldName="columns.name", fieldValue="email", index="table_search_index")
    assert [h["_source"]["name"] for h in r["hits"]["hits"] if h["_source"]["service"]["name"] == svc] == ["customers"]
    # 매칭 위치 하이라이트가 같이 온다
    hit = search(api, "customers", svc)["hits"]["hits"][0]
    assert hit["_source"]["name"] == "customers" and 'class="text-highlighter"' in hit["highlight"]["name"][0]


def test_filter_sort_paging_and_facets(api, svc):
    r = search(api, "*", svc, size=2, sort_field="name.keyword", sort_order="asc")
    assert names(r) == ["customers", "order_items"] and r["hits"]["total"]["value"] == 6
    assert names(search(api, "*", svc, size=2, sort_field="name.keyword", sort_order="asc", **{"from": 2})) == ["orders", "products"]
    # post_filter 는 facet 집계 뒤에 적용되는 필터 (UI 의 체크박스)
    r = search(api, "*", svc, post_filter=json.dumps({"query": {"term": {"tableType": "View"}}}))
    assert names(r) == ["v_order_totals"]
    # size=0 이라도 facet 집계는 온다 (serviceType, tags, tier, owner, database ...)
    r = search(api, "*", svc, size=0)
    assert r["hits"]["hits"] == [] and "sterms#serviceType" in r["aggregations"]
    assert {b["key"]: b["doc_count"] for b in r["aggregations"]["sterms#serviceType"]["buckets"]} == {"postgres": 6}  # 소문자 keyword
    assert {"sterms#tags.tagFQN", "sterms#tier.tagFQN", "sterms#ownerDisplayName",
            "sterms#database.name.keyword"} <= set(r["aggregations"])
    # _source 고르기: include_source_fields 는 반복 파라미터(쉼표 목록이 아니다)
    r = search(api, "customers", svc, include_source_fields=["name", "description"])
    assert set(r["hits"]["hits"][0]["_source"]) == {"name", "description"}
    r = search(api, "customers", svc, exclude_source_fields=["columns"])
    assert "columns" not in r["hits"]["hits"][0]["_source"]
    assert set(search(api, "customers", svc, fetch_source="false")["hits"]["hits"][0]) == {
        "_index", "_id", "_score", "highlight", "matched_queries", "sort"}


def test_index_scopes_and_entity_type_counts(api, svc):
    one = api.get("/search/query", q=svc, index="table_search_index")
    assert one["hits"]["total"]["value"] == 6
    # dataAsset = 데이터 자산 인덱스 묶음(열 인덱스 포함), all = 서비스 인덱스까지
    data_asset = api.get("/search/query", q=svc, index="dataAsset", size=100)
    assert any(h["_index"].startswith("column_search_index") for h in data_asset["hits"]["hits"])
    everything = api.get("/search/query", q=svc, index="all", size=100)
    assert any(h["_index"].startswith("database_service_search_index") for h in everything["hits"]["hits"])
    counts = api.get("/search/entityTypeCounts", q=svc, index="all")
    by_type = {b["key"]: b["doc_count"] for b in counts["aggregations"]["entityType"]["buckets"]}
    assert by_type["table"] == 6 and by_type["databaseSchema"] == 2 and by_type["databaseService"] == 1
    assert by_type["tableColumn"] == sum(len(t["columns"]) for t in api.get("/tables", database=f"{svc}.shop", limit=50)["data"])


def test_updates_and_soft_delete_in_index(api, svc):
    t = api.get(f"/tables/name/{svc}.shop.sales.customers")
    api.patch(f"/tables/{t['id']}", [{"op": "add", "path": "/description", "value": "Registered customer accounts"}])
    wait_for(lambda: names(search(api, "accounts", svc)) == ["customers"] or None, timeout=20, what="description indexed")
    api.delete(f"/tables/{t['id']}")
    # soft delete 는 문서를 지우지 않고 deleted=true 로 둔다. deleted 파라미터를 안 주면 삭제된 것도 나온다
    hit = wait_for(lambda: next((h for h in search(api, "customers", svc)["hits"]["hits"]
                                 if h["_source"]["name"] == "customers" and h["_source"]["deleted"]), None),
                   timeout=20, what="deleted flag indexed")
    assert hit["_source"]["deleted"] is True
    assert "customers" not in names(search(api, "customers", svc, deleted="false"))
    assert names(search(api, "customers", svc, deleted="true")) == ["customers"]
    api.put("/tables/restore", {"id": t["id"]})
    wait_for(lambda: "customers" in names(search(api, "customers", svc, deleted="false")) or None, timeout=20, what="restored")
    api.patch(f"/tables/{t['id']}", [{"op": "remove", "path": "/description"}])


def test_es_document_loss_and_reindex_app(api, svc):
    t = api.get(f"/tables/name/{svc}.shop.sales.customers")
    # 인덱스 문서는 REST 로도 볼 수 있다
    assert api.get(f"/search/get/table_search_index/doc/{t['id']}")["fullyQualifiedName"] == t["fullyQualifiedName"]
    # ES 문서를 직접 지우면 검색에서만 사라지고 진실(DB) 은 멀쩡하다
    requests.delete(f"{ES_URL}/table_search_index/_doc/{t['id']}?refresh=true", timeout=10)
    assert "customers" not in names(search(api, "customers", svc))
    assert api.get(f"/tables/{t['id']}")["name"] == "customers"
    # Search Indexing 앱: 기본은 매주(cron) entities=all, 필요할 때 특정 엔티티만 트리거
    app = api.get("/apps/name/SearchIndexingApplication")
    assert app["appConfiguration"]["entities"] == ["all"] and app["appSchedule"]["cronExpression"] == "30 0 * * 0"
    assert app["appType"] == "internal"  # 서버 안에서 돈다 (Airflow 불필요)
    before = api.get("/apps/name/SearchIndexingApplication/status", limit=1)["data"]
    api.post("/apps/trigger/SearchIndexingApplication", {"entities": ["table"], "recreateIndex": False})
    run = wait_for(lambda: (lambda d: d[0] if d and d != before and d[0]["status"] not in ("running", "started") else None)(
        api.get("/apps/name/SearchIndexingApplication/status", limit=1)["data"]), timeout=300, what="reindex run")
    assert run["status"] == "success" and run["runType"] == "OnDemandJob" and run["triggeredBy"] == "admin"
    stats = run["successContext"]["stats"]["jobStats"]
    assert stats["failedRecords"] == 0 and stats["successRecords"] >= 6
    wait_for(lambda: "customers" in names(search(api, "customers", svc)) or None, timeout=30, what="reindexed")
    assert api.get("/apps/name/SearchIndexingApplication/runs/latest")["status"] == "success"
    stats = api.get("/search/stats")
    assert stats["clusterHealth"] in ("GREEN", "YELLOW") and stats["totalIndexes"] > 50
