"""notes/04-tags-glossary.md 의 증거: Classification/Tag(상호 배타, usageCount, 비활성화, 삭제 전파), Glossary/GlossaryTerm(계층, 동의어, 관계, 리뷰어, 이름 변경 전파, 자산 일괄 연결)."""
import json

import pytest

from conftest import OMError, unique, wait_for


def label(fqn, source="Classification"):
    return {"tagFQN": fqn, "source": source, "labelType": "Manual", "state": "Confirmed"}


def tag_fqns(api, table_id):
    return [t["tagFQN"] for t in api.get(f"/tables/{table_id}", fields="tags")["tags"]]


@pytest.fixture(scope="module")
def table(api, shop_service):
    return api.get(f"/tables/name/{shop_service['name']}.shop.sales.customers")


@pytest.fixture(scope="module")
def cls(api, registry):
    c = api.post("/classifications", {"name": unique("cls"), "description": "등급", "mutuallyExclusive": True})
    registry.add("/classifications", c)
    gold = api.post("/tags", {"name": "Gold", "classification": c["name"], "description": "금"})
    silver = api.post("/tags", {"name": "Silver", "classification": c["name"], "description": "은"})
    return {"cls": c, "gold": gold, "silver": silver}


@pytest.fixture(scope="module")
def glossary(api, registry):
    g = api.post("/glossaries", {"name": unique("gl"), "description": "용어집"})
    registry.add("/glossaries", g)
    return g


def test_system_classifications(api):
    pii = api.get("/classifications/name/PII", fields="termCount,usageCount")
    assert pii["provider"] == "system" and pii["mutuallyExclusive"] is True and pii["termCount"] == 3
    assert {t["fullyQualifiedName"] for t in api.get("/tags", parent="PII")["data"]} == {"PII.None", "PII.NonSensitive", "PII.Sensitive"}
    assert [t["name"] for t in api.get("/tags", parent="Tier")["data"]] == ["Tier1", "Tier2", "Tier3", "Tier4", "Tier5"]
    with pytest.raises(OMError) as e:  # system 분류는 못 지운다
        api.delete(f"/classifications/{pii['id']}")
    assert e.value.status == 400


def test_tag_on_table_and_column(api, table, cls):
    gold = cls["gold"]
    assert gold["fullyQualifiedName"] == f"{cls['cls']['name']}.Gold" and gold["provider"] == "user"
    t = api.patch(f"/tables/{table['id']}", [{"op": "add", "path": "/tags/0", "value": label(gold["fullyQualifiedName"])}])
    applied = t["tags"][0]
    assert applied["tagFQN"] == gold["fullyQualifiedName"] and applied["appliedBy"] == "admin"
    assert applied["labelType"] == "Manual" and applied["state"] == "Confirmed" and applied["description"] == "금"
    # 열(email) 에 PII.Sensitive
    col_idx = [c["name"] for c in table["columns"]].index("email")
    t = api.patch(f"/tables/{table['id']}", [{"op": "add", "path": f"/columns/{col_idx}/tags/0", "value": label("PII.Sensitive")}])
    assert t["columns"][col_idx]["tags"][0]["tagFQN"] == "PII.Sensitive"
    # 사용 수는 fields=usageCount 로
    assert api.get(f"/tags/name/{gold['fullyQualifiedName']}", fields="usageCount")["usageCount"] == 1
    assert api.get("/classifications/name/PII", fields="usageCount")["usageCount"] >= 1
    assert [a["name"] for a in api.get(f"/tags/name/{gold['fullyQualifiedName']}/assets")["data"]] == ["customers"]
    # 검색 facet/필터
    r = api.get("/search/query", q="*", index="table_search_index",
                query_filter=json.dumps({"query": {"term": {"tags.tagFQN": gold["fullyQualifiedName"]}}}))
    assert [h["_source"]["name"] for h in r["hits"]["hits"]] == ["customers"]


def test_mutually_exclusive_tags(api, table, cls):
    with pytest.raises(OMError) as e:
        api.patch(f"/tables/{table['id']}", [{"op": "add", "path": "/tags/1", "value": label(cls["silver"]["fullyQualifiedName"])}])
    assert e.value.status == 400 and "are mutually exclusive and can't be assigned together" in e.value.message
    col_idx = [c["name"] for c in table["columns"]].index("email")
    with pytest.raises(OMError) as e:
        api.patch(f"/tables/{table['id']}", [{"op": "add", "path": f"/columns/{col_idx}/tags/1", "value": label("PII.NonSensitive")}])
    assert "PII.Sensitive and PII.NonSensitive are mutually exclusive" in e.value.message


def test_glossary_terms_hierarchy_synonyms_relations(api, glossary):
    g = glossary["fullyQualifiedName"]
    term = api.post("/glossaryTerms", {"name": "Customer", "glossary": g, "description": "고객", "synonyms": ["Client", "Buyer"]})
    assert term["fullyQualifiedName"] == f"{g}.Customer" and term["entityStatus"] == "Approved"  # 리뷰어가 없으면 바로 승인
    child = api.post("/glossaryTerms", {"name": "VIP Customer", "glossary": g, "parent": term["fullyQualifiedName"], "description": "vip"})
    assert child["fullyQualifiedName"] == f"{g}.Customer.VIP Customer" and child["parent"]["id"] == term["id"]
    parent = api.get(f"/glossaryTerms/{term['id']}", fields="children,childrenCount")
    assert [c["name"] for c in parent["children"]] == ["VIP Customer"] and parent["childrenCount"] == 1
    # relatedTerms 는 FQN 문자열 목록으로 만들고, 응답은 양방향 "relation" 객체(relationType relatedTo)
    order = api.post("/glossaryTerms", {"name": "Order", "glossary": g, "description": "주문", "relatedTerms": [term["fullyQualifiedName"]]})
    rel = api.get(f"/glossaryTerms/{order['id']}", fields="relatedTerms")["relatedTerms"][0]
    assert rel["relationType"] == "relatedTo" and rel["term"]["name"] == "Customer"
    assert api.get(f"/glossaryTerms/{term['id']}", fields="relatedTerms")["relatedTerms"][0]["term"]["name"] == "Order"
    # 동의어로도 검색된다
    r = api.get("/search/query", q="Buyer", index="glossary_term_search_index")
    assert "Customer" in [h["_source"]["name"] for h in r["hits"]["hits"]]
    # 자식이 있는 용어/용어집은 recursive 없이 못 지운다
    with pytest.raises(OMError) as e:
        api.delete(f"/glossaryTerms/{term['id']}")
    assert e.value.message == "glossaryTerm is not empty"
    with pytest.raises(OMError) as e:
        api.delete(f"/glossaries/{glossary['id']}")
    assert e.value.message == "glossary is not empty"


def test_reviewer_who_is_not_creator_puts_term_in_review(api, glossary, registry):
    user = registry.add("/users", api.post("/users", {"name": unique("rev"), "email": f"{unique('rev')}@example.com"}))
    term = api.post("/glossaryTerms", {"name": "Reviewed", "glossary": glossary["fullyQualifiedName"], "description": "r",
                                       "reviewers": [{"id": user["id"], "type": "user"}]})
    # 응답 시점엔 Approved 지만, 이벤트 기반 거버넌스 워크플로(GlossaryTermApprovalWorkflow) 가 몇 초 뒤 In Review 로 바꾸고
    # 리뷰어에게 RequestApproval 태스크를 만든다 (10장에서 resolve)
    assert term["entityStatus"] == "Approved"
    wf = api.get("/governance/workflowDefinitions/name/GlossaryTermApprovalWorkflow")
    assert wf["deployed"] is True and wf["trigger"]["config"]["entityTypes"] == ["glossaryTerm"]
    wait_for(lambda: api.get(f"/glossaryTerms/{term['id']}")["entityStatus"] == "In Review" or None, timeout=30, what="In Review")
    tasks = api.get("/tasks", entityLink=f"<#E::glossaryTerm::{term['fullyQualifiedName']}>")["data"]
    assert [(t["type"], t["status"], t["category"]) for t in tasks] == [("RequestApproval", "Open", "Approval")]
    # 리뷰어가 만든 사람 자신이면 워크플로가 바로 승인한다
    mine = api.post("/glossaryTerms", {"name": "SelfReviewed", "glossary": glossary["fullyQualifiedName"], "description": "r",
                                       "reviewers": [{"id": api.get("/users/name/admin")["id"], "type": "user"}]})
    assert mine["entityStatus"] == "Approved"


def test_glossary_term_as_tag_rename_and_bulk_assets(api, table, glossary):
    g = glossary["fullyQualifiedName"]
    term = api.get(f"/glossaryTerms/name/{g}.Customer")
    t = api.patch(f"/tables/{table['id']}", [{"op": "add", "path": "/tags/1", "value": label(term["fullyQualifiedName"], "Glossary")}])
    assert {(x["tagFQN"], x["source"]) for x in t["tags"]} >= {(term["fullyQualifiedName"], "Glossary")}
    assert api.get(f"/glossaryTerms/{term['id']}", fields="usageCount")["usageCount"] == 1
    assets = api.get(f"/glossaryTerms/name/{term['fullyQualifiedName']}/assets")["data"]
    # 테이블에 붙인 용어는 열마다 labelType=Derived 로 내려간다 → 자산 목록에도 열(tableColumn) 이 같이 나온다
    assert [a["name"] for a in assets if a["type"] == "table"] == ["customers"]
    assert {a["type"] for a in assets} == {"table", "tableColumn"}
    col_tags = api.get(f"/tables/{table['id']}", fields="tags,columns")["columns"][0]["tags"]
    derived = [x for x in col_tags if x["tagFQN"] == term["fullyQualifiedName"]]
    assert derived and derived[0]["labelType"] == "Derived" and derived[0]["source"] == "Glossary"
    # 용어 이름을 바꾸면 자식 FQN 과 자산에 붙은 tagFQN 이 모두 따라 바뀐다
    renamed = api.patch(f"/glossaryTerms/{term['id']}", [{"op": "replace", "path": "/name", "value": "Customer2"}])
    assert renamed["fullyQualifiedName"] == f"{g}.Customer2"
    wait_for(lambda: f"{g}.Customer2" in tag_fqns(api, table["id"]) or None, timeout=30, what="renamed tag on asset")
    assert f"{g}.Customer" not in tag_fqns(api, table["id"])
    assert api.get(f"/glossaryTerms/name/{g}.Customer2.VIP Customer")["fullyQualifiedName"].startswith(f"{g}.Customer2.")
    # 자산을 용어에 일괄 연결
    order = api.get(f"/glossaryTerms/name/{g}.Order")
    r = api.put(f"/glossaryTerms/{order['id']}/assets/add", {"assets": [{"id": table["id"], "type": "table"}], "dryRun": False})
    assert r["status"] == "success" and r["numberOfRowsPassed"] == 1
    assert f"{g}.Order" in tag_fqns(api, table["id"])


def test_tag_delete_and_disabled_classification(api, table, cls):
    assert cls["gold"]["fullyQualifiedName"] in tag_fqns(api, table["id"])
    api.delete(f"/tags/{cls['gold']['id']}", recursive="true", hardDelete="true")
    assert cls["gold"]["fullyQualifiedName"] not in tag_fqns(api, table["id"])  # 자산에서도 빠진다
    api.patch(f"/classifications/{cls['cls']['id']}", [{"op": "replace", "path": "/disabled", "value": True}])
    with pytest.raises(OMError) as e:
        api.patch(f"/tables/{table['id']}", [{"op": "add", "path": "/tags/0", "value": label(cls["silver"]["fullyQualifiedName"])}])
    assert "is disabled and can't be assigned to a data asset" in e.value.message
