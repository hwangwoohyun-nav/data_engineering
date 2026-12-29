"""notes/05-ownership.md 의 증거: 사용자/팀 계층 규칙, 소유권 규칙(Group 만, 사용자 여럿 또는 팀 하나), 상속, follower, 도메인/데이터 프로덕트."""
import json

import pytest

from conftest import OMError, unique, wait_for


def owners(api, path):
    return [(o["name"], o["type"], o.get("inherited", False)) for o in api.get(path, fields="owners")["owners"]]


def ref(entity, type_):
    return {"id": entity["id"], "type": type_}


@pytest.fixture(scope="module")
def teams(api, registry):
    org = api.get("/teams/name/Organization")
    bu = api.post("/teams", {"name": unique("bu"), "teamType": "BusinessUnit", "parents": [org["id"]]})
    dept = api.post("/teams", {"name": unique("dept"), "teamType": "Department", "parents": [bu["id"]]})
    grp = api.post("/teams", {"name": unique("grp"), "teamType": "Group", "parents": [dept["id"]]})
    grp2 = api.post("/teams", {"name": unique("grp2"), "teamType": "Group"})
    for t in (grp2, grp, dept, bu):
        registry.add("/teams", t)
    return {"org": org, "bu": bu, "dept": dept, "grp": grp, "grp2": grp2}


@pytest.fixture(scope="module")
def users(api, registry, teams):
    u1 = api.post("/users", {"name": unique("u1"), "email": f"{unique('u1')}@example.com", "teams": [teams["grp"]["id"]]})
    u2 = api.post("/users", {"name": unique("u2"), "email": f"{unique('u2')}@example.com"})
    registry.add("/users", u1)
    registry.add("/users", u2)
    return {"u1": u1, "u2": u2}


def test_team_hierarchy_rules(api, teams):
    assert teams["org"]["teamType"] == "Organization"
    assert [p["name"] for p in teams["bu"]["parents"]] == ["Organization"]
    assert [p["name"] for p in teams["grp2"]["parents"]] == ["Organization"]  # 부모를 안 주면 Organization
    # Organization > BusinessUnit > Division > Department > Group. Group 아래엔 아무것도 못 둔다
    for child_type in ("Group", "Department"):
        with pytest.raises(OMError) as e:
            api.post("/teams", {"name": unique("x"), "teamType": child_type, "parents": [teams["grp"]["id"]]})
        assert "of type Group can't be of parent of team" in e.value.message
    hierarchy = {t["name"]: t for t in api.get("/teams/hierarchy", isJoinable="false")["data"]}
    assert [c["name"] for c in hierarchy[teams["bu"]["name"]]["children"]] == [teams["dept"]["name"]]


def test_users_and_team_membership(api, teams, users):
    u1, u2 = users["u1"], users["u2"]
    assert u1["isAdmin"] is False and [t["name"] for t in u1["teams"]] == [teams["grp"]["name"]]
    assert [t["name"] for t in api.get(f"/users/{u2['id']}", fields="teams")["teams"]] == ["Organization"]  # 기본 소속
    # 팀에 사용자 추가는 EntityReference 목록 (id 문자열 목록은 400 Invalid request format)
    with pytest.raises(OMError) as e:
        api.put(f"/teams/{teams['grp']['id']}/users", [u2["id"]])
    assert e.value.status == 400
    api.put(f"/teams/{teams['grp']['id']}/users", [ref(u1, "user"), ref(u2, "user")])
    members = api.get(f"/teams/{teams['grp']['id']}", fields="users,userCount")
    assert {u["name"] for u in members["users"]} == {u1["name"], u2["name"]} and members["userCount"] == 2
    api.delete(f"/teams/{teams['grp']['id']}/users/{u2['id']}")
    assert [t["name"] for t in api.get(f"/users/{u2['id']}", fields="teams")["teams"]] == ["Organization"]


def test_ownership_rules(api, shop_service, teams, users):
    tbl = api.get(f"/tables/name/{shop_service['name']}.shop.sales.orders", fields="owners")
    assert tbl["owners"] == []
    # Group 이 아닌 팀은 소유자가 될 수 없다
    with pytest.raises(OMError) as e:
        api.patch(f"/tables/{tbl['id']}", [{"op": "add", "path": "/owners", "value": [ref(teams["dept"], "team")]}])
    assert e.value.message == "Team of type Department can't own entities. Only Team of type Group can own entities."
    # 사용자 여럿은 되지만, 팀은 하나만 + 사용자와 섞을 수 없다 (엔티티 규칙 "Multiple Users or Single Team Ownership")
    t = api.patch(f"/tables/{tbl['id']}", [{"op": "add", "path": "/owners", "value": [ref(users["u1"], "user"), ref(users["u2"], "user")]}])
    assert [o["type"] for o in t["owners"]] == ["user", "user"]
    for bad in ([ref(teams["grp"], "team"), ref(teams["grp2"], "team")], [ref(users["u1"], "user"), ref(teams["grp"], "team")]):
        with pytest.raises(OMError) as e:
            api.patch(f"/tables/{tbl['id']}", [{"op": "replace", "path": "/owners", "value": bad}])
        assert e.value.body["errorType"] == "RULE_VIOLATION" and "Multiple Users or Single Team Ownership" in e.value.message
    t = api.patch(f"/tables/{tbl['id']}", [{"op": "replace", "path": "/owners", "value": [ref(teams["grp"], "team")]}])
    assert [(o["name"], o["type"]) for o in t["owners"]] == [(teams["grp"]["name"], "team")]
    # 검색: owners 는 nested 필드라 nested 쿼리, 또는 비정규화된 ownerDisplayName. facet 도 있다
    grp = teams["grp"]["name"]
    nested = {"query": {"nested": {"path": "owners", "query": {"term": {"owners.name.keyword": grp}}}}}
    wait_for(lambda: [h["_source"]["name"] for h in api.get("/search/query", q="*", index="table_search_index",
                                                            query_filter=json.dumps(nested))["hits"]["hits"]] == ["orders"] or None,
             timeout=20, what="owner indexed")
    flat = api.get("/search/query", q="*", index="table_search_index", query_filter=json.dumps({"query": {"match": {"ownerDisplayName": grp}}}))
    assert [h["_source"]["name"] for h in flat["hits"]["hits"]] == ["orders"]
    not_nested = {"query": {"term": {"owners.name.keyword": grp}}}  # nested 로 감싸지 않으면 0건
    assert api.get("/search/query", q="*", index="table_search_index", query_filter=json.dumps(not_nested))["hits"]["total"]["value"] == 0


def test_owner_inheritance_from_database(api, shop_service, teams, users):
    svc = shop_service["name"]
    db = api.get(f"/databases/name/{svc}.shop")
    api.patch(f"/databases/{db['id']}", [{"op": "add", "path": "/owners", "value": [ref(teams["grp2"], "team")]}])
    # 자기 소유자가 없는 스키마/테이블은 상위의 소유자를 inherited=true 로 보여 준다
    assert owners(api, f"/databaseSchemas/name/{svc}.shop.inventory") == [(teams["grp2"]["name"], "team", True)]
    assert owners(api, f"/tables/name/{svc}.shop.inventory.products") == [(teams["grp2"]["name"], "team", True)]
    # 자기 소유자가 있으면 그대로
    assert owners(api, f"/tables/name/{svc}.shop.sales.orders") == [(teams["grp"]["name"], "team", False)]
    # 팀/사용자의 자산 목록 (소유 기준, 열까지 포함)
    team_assets = {(a["type"], a["name"]) for a in api.get(f"/teams/{teams['grp2']['id']}/assets")["data"]}
    assert ("database", "shop") in team_assets
    assert {a["type"] for a in api.get(f"/teams/{teams['grp']['id']}/assets")["data"]} >= {"table", "tableColumn"}
    # 상속된 소유자도 검색 인덱스에 들어간다 (inherited=true)
    hit = wait_for(lambda: next((h for h in api.get("/search/query", q="products", index="table_search_index",
                                                     query_filter=json.dumps({"query": {"term": {"service.name.keyword": svc}}}))["hits"]["hits"]
                                 if h["_source"]["name"] == "products" and h["_source"]["owners"]), None), timeout=20, what="inherited owner indexed")
    assert hit["_source"]["owners"][0]["inherited"] is True
    # 소유 팀을 지우면(soft) 상위에서 상속된 소유자로 떨어진다
    api.delete(f"/teams/{teams['grp']['id']}")
    assert owners(api, f"/tables/name/{svc}.shop.sales.orders") == [(teams["grp2"]["name"], "team", True)]
    assert [t["name"] for t in api.get(f"/users/{users['u1']['id']}", fields="teams")["teams"]] == ["Organization"]
    api.put("/teams/restore", {"id": teams["grp"]["id"]})


def test_followers(api, shop_service, users):
    tbl = api.get(f"/tables/name/{shop_service['name']}.shop.sales.orders")
    ev = api.put(f"/tables/{tbl['id']}/followers", users["u2"]["id"])  # 본문은 userId 문자열, 응답은 change event
    assert ev["eventType"] == "entityUpdated" and ev["entityType"] == "table"
    assert [f["name"] for f in api.get(f"/tables/{tbl['id']}", fields="followers")["followers"]] == [users["u2"]["name"]]
    api.delete(f"/tables/{tbl['id']}/followers/{users['u2']['id']}")
    assert api.get(f"/tables/{tbl['id']}", fields="followers")["followers"] == []


def test_domains_and_data_products(api, shop_service, registry):
    svc = shop_service["name"]
    dom = registry.add("/domains", api.post("/domains", {"name": unique("dom"), "domainType": "Aggregate", "description": "d"}))
    sub = api.post("/domains", {"name": "sub", "domainType": "Source-aligned", "description": "s", "parent": dom["fullyQualifiedName"]})
    assert sub["fullyQualifiedName"] == f"{dom['name']}.sub"
    orders = api.get(f"/tables/name/{svc}.shop.sales.orders")
    products = api.get(f"/tables/name/{svc}.shop.inventory.products")
    t = api.patch(f"/tables/{orders['id']}", [{"op": "add", "path": "/domains", "value": [ref(sub, "domain")]}])
    assert [d["fullyQualifiedName"] for d in t["domains"]] == [sub["fullyQualifiedName"]]
    # 도메인도 상위(database) 에서 상속된다
    db = api.get(f"/databases/name/{svc}.shop")
    api.patch(f"/databases/{db['id']}", [{"op": "add", "path": "/domains", "value": [ref(dom, "domain")]}])
    inherited = api.get(f"/tables/{products['id']}", fields="domains")["domains"]
    assert inherited[0]["name"] == dom["name"] and inherited[0].get("inherited") is True
    assert api.get("/domains/assets/counts")[sub["fullyQualifiedName"]] == 1
    # 데이터 프로덕트는 도메인에 속하고, 그 도메인(또는 하위) 의 자산만 담을 수 있다
    dp = registry.add("/dataProducts", api.post("/dataProducts", {"name": unique("dp"), "description": "p",
                                                                 "domains": [sub["fullyQualifiedName"]]}))
    r = api.put(f"/dataProducts/{dp['name']}/assets/add", {"assets": [ref(orders, "table")], "dryRun": False})
    assert r["status"] == "success" and r["numberOfRowsPassed"] == 1
    with pytest.raises(OMError) as e:
        api.put(f"/dataProducts/{dp['name']}/assets/add", {"assets": [ref(products, "table")], "dryRun": False})
    assert e.value.body["numberOfRowsFailed"] == 1 and "Data Product Domain Validation" in e.value.body["failedRequest"][0]["message"]
    assert [a["name"] for a in api.get(f"/dataProducts/{dp['id']}/assets")["data"]] == ["orders"]
    assert [d["name"] for d in api.get(f"/tables/{orders['id']}", fields="dataProducts")["dataProducts"]] == [dp["name"]]
    assert [a["name"] for a in api.get(f"/domains/{sub['id']}/assets")["data"]] == ["orders"]
    assert [c["name"] for c in api.get(f"/domains/{dom['id']}", fields="children")["children"]] == ["sub"]
    assert dom["name"] in {d["name"] for d in api.get("/domains/hierarchy")["data"]}  # hierarchy 응답의 children 은 비어 온다
