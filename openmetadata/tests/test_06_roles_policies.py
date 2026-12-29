"""notes/06-roles-policies.md 의 증거: 기본 역할/정책, 사용자 로그인과 403, 소유자 조건(noOwner/isOwner), deny 우선 조건 규칙, 권한 조회/디버그, bot 과 토큰."""
import json

import jwt
import pytest

from conftest import Api, OMError, login, unique

PW = "Learn-user-pw1!"
LABEL = {"tagFQN": "PII.Sensitive", "source": "Classification", "labelType": "Manual", "state": "Confirmed"}


def patch_desc(a, table_id, text):
    return a.patch(f"/tables/{table_id}", [{"op": "add", "path": "/description", "value": text}])


def make_user(api, registry, prefix):
    u = api.post("/users", {"name": unique(prefix), "email": f"{unique(prefix)}@example.com",
                            "createPasswordType": "ADMIN_CREATE", "password": PW, "confirmPassword": PW})
    registry.add("/users", u)
    return u


@pytest.fixture(scope="module")
def tables(api, shop_service):
    svc = shop_service["name"]
    return {"orders": api.get(f"/tables/name/{svc}.shop.sales.orders"),
            "customers": api.get(f"/tables/name/{svc}.shop.sales.customers")}


@pytest.fixture(scope="module")
def consumer(api, registry):
    return make_user(api, registry, "cons")


@pytest.fixture(scope="module")
def other(api, registry):
    return make_user(api, registry, "cons2")


def test_default_roles_and_policies(api):
    org = api.get("/teams/name/Organization", fields="defaultRoles,policies")
    assert [r["name"] for r in org["defaultRoles"]] == ["DataConsumer"] and [p["name"] for p in org["policies"]] == ["OrganizationPolicy"]
    rules = {r["name"]: r for r in api.get("/policies/name/OrganizationPolicy")["rules"]}
    assert rules["OrganizationPolicy-Owner-Rule"]["condition"] == "isOwner()" and rules["OrganizationPolicy-Owner-Rule"]["operations"] == ["All"]
    assert rules["OrganizationPolicy-NoOwner-Rule"]["condition"] == "noOwner()" and rules["OrganizationPolicy-NoOwner-Rule"]["operations"] == ["EditOwners"]
    assert rules["OrganizationPolicy-ViewAll-Rule"]["operations"] == ["ViewAll"]
    consumer_edit = next(r for r in api.get("/policies/name/DataConsumerPolicy")["rules"] if r["name"] == "DataConsumerPolicy-EditRule")
    assert set(consumer_edit["operations"]) == {"EditCertification", "EditDescription", "EditGlossaryTerms", "EditTags", "EditTier", "ViewAll"}
    steward_edit = next(r for r in api.get("/policies/name/DataStewardPolicy")["rules"] if r["name"] == "DataStewardPolicy-EditRule")
    assert {"EditOwners", "EditLineage", "EditDisplayName"} <= set(steward_edit["operations"])
    assert [p["name"] for p in api.get("/roles/name/DataConsumer", fields="policies")["policies"]] == ["DataConsumerPolicy", "TaskAuthorPolicy"]
    functions = {f["name"] for f in api.get("/policies/functions")["data"]}
    assert {"isOwner", "noOwner", "matchAnyTag", "matchAllTags", "matchTeam", "inAnyTeam", "hasAnyRole", "hasDomain"} <= functions
    resources = {r["name"]: r["operations"] for r in api.get("/policies/resources")["data"]}
    assert "table" in resources and {"EditDescription", "EditOwners", "Delete", "ViewSampleData"} <= set(resources["table"])


def test_new_user_inherits_data_consumer(api, consumer, tables):
    me = api.get(f"/users/{consumer['id']}", fields="roles,inheritedRoles")
    assert me.get("roles") in (None, []) and [r["name"] for r in me["inheritedRoles"]] == ["DataConsumer"]  # Organization 의 기본 역할
    token = login(consumer["email"], PW)
    assert jwt.decode(token, options={"verify_signature": False})["roles"] == []  # 상속 역할은 JWT 에 안 실린다
    ua = Api(token)
    t = tables["orders"]
    assert ua.get(f"/tables/{t['id']}")["name"] == "orders"                 # ViewAll
    assert patch_desc(ua, t["id"], "by consumer")["description"] == "by consumer"  # EditDescription 허용
    with pytest.raises(OMError) as e:
        ua.delete(f"/tables/{t['id']}")
    assert e.value.status == 403 and e.value.message == f"Principal: CatalogPrincipal{{name='{consumer['name']}'}} operations [Delete] not allowed"


def test_owner_conditions(api, consumer, other, tables):
    t = tables["orders"]
    ua, oa = Api(login(consumer["email"], PW)), Api(login(other["email"], PW))
    # 소유자가 없으면 noOwner() 규칙으로 누구나 소유자를 정할 수 있다
    assert api.get(f"/tables/{t['id']}", fields="owners")["owners"] == []
    ua.patch(f"/tables/{t['id']}", [{"op": "add", "path": "/owners", "value": [{"id": consumer["id"], "type": "user"}]}])
    # 소유자가 되면 isOwner() 규칙으로 All (삭제까지)
    ua.delete(f"/tables/{t['id']}")
    api.put("/tables/restore", {"id": t["id"]})
    # 남의 소유 자산의 소유자는 못 바꾼다
    with pytest.raises(OMError) as e:
        oa.patch(f"/tables/{t['id']}", [{"op": "replace", "path": "/owners", "value": [{"id": other["id"], "type": "user"}]}])
    assert e.value.status == 403 and "operations [EditOwners] not allowed" in e.value.message
    # 내 권한 조회와 관리자용 평가 디버그
    perms = {p["operation"]: p for p in oa.get(f"/permissions/table/name/{t['fullyQualifiedName']}")["permissions"]}
    assert perms["Delete"]["access"] == "notAllow" and perms["EditOwners"]["access"] == "notAllow"
    assert perms["EditDescription"]["access"] == "allow" and perms["EditDescription"]["rule"]["name"] == "DataConsumerPolicy-EditRule"
    ev = api.get("/permissions/debug/evaluate", user=other["name"], resource="table", resourceId=t["id"], operation="EditOwners")
    assert ev["allowed"] is False and ev["finalDecision"] == "DENIED"
    assert ev["evaluationSteps"][0]["source"] == "TEAM_ROLE" and ev["evaluationSteps"][0]["sourceEntity"]["name"] == "Organization"
    api.patch(f"/tables/{t['id']}", [{"op": "remove", "path": "/owners"}])


def test_custom_deny_rule_with_condition_wins(api, registry, other, tables):
    pol = registry.add("/policies", api.post("/policies", {"name": unique("pol"), "rules": [
        {"name": "deny-pii-desc", "resources": ["table"], "operations": ["EditDescription", "EditTags"], "effect": "deny",
         "condition": "matchAnyTag('PII.Sensitive')"}]}))
    role = registry.add("/roles", api.post("/roles", {"name": unique("role"), "policies": [pol["name"]]}))
    api.patch(f"/users/{other['id']}", [{"op": "add", "path": "/roles", "value": [{"id": role["id"], "type": "role"}]}])
    cust, orders = tables["customers"], tables["orders"]
    api.patch(f"/tables/{cust['id']}", [{"op": "add", "path": "/tags", "value": [LABEL]}])
    oa = Api(login(other["email"], PW))  # 역할은 토큰 발급 시점에 실린다 → 다시 로그인
    assert jwt.decode(oa.s.headers["Authorization"].split()[1], options={"verify_signature": False})["roles"] == [role["name"]]
    with pytest.raises(OMError) as e:  # DataConsumerPolicy 의 allow 보다 deny 가 이긴다
        patch_desc(oa, cust["id"], "x")
    assert e.value.status == 403
    assert e.value.message == (f"Principal: CatalogPrincipal{{name='{other['name']}'}} operation EditDescription denied by role "
                               f"{role['name']}, policy {pol['name']}, rule deny-pii-desc")
    assert patch_desc(oa, orders["id"], "ok")["description"] == "ok"  # 태그 없는 테이블은 그대로 허용
    # 조건식은 등록된 함수만 쓸 수 있다
    with pytest.raises(OMError) as e:
        api.post("/policies", {"name": unique("bad"), "rules": [
            {"name": "r", "resources": ["table"], "operations": ["ViewAll"], "effect": "allow", "condition": "nope()"}]})
    assert e.value.status == 400 and "Function 'nope' is not allowed in policy expressions" in e.value.message
    api.patch(f"/tables/{cust['id']}", [{"op": "remove", "path": "/tags"}])


def test_admin_promotion(api, other, tables):
    api.patch(f"/users/{other['id']}", [{"op": "replace", "path": "/isAdmin", "value": True}])
    oa = Api(login(other["email"], PW))
    assert "Admin" in jwt.decode(oa.s.headers["Authorization"].split()[1], options={"verify_signature": False})["roles"]
    oa.delete(f"/tables/{tables['customers']['id']}")  # 관리자는 정책과 무관하게 전부
    api.put("/tables/restore", {"id": tables["customers"]["id"]})


def test_bot_user_bot_and_token_lifecycle(api, registry, tables):
    # bot = (isBot 사용자 + JWT 인증 메커니즘) 를 Bot 엔티티로 감싼 것
    bu = registry.add("/users", api.post("/users", {
        "name": unique("botu"), "email": f"{unique('botu')}@example.com", "isBot": True, "botName": "learn",
        "authenticationMechanism": {"authType": "JWT", "config": {"JWTTokenExpiry": "Unlimited"}}}))
    assert bu["isBot"] is True and bu["authenticationMechanism"]["config"]["JWTToken"]
    bot = registry.add("/bots", api.post("/bots", {"name": unique("bot"), "botUser": bu["name"], "description": "d"}))
    assert bot["botUser"]["name"] == bu["name"] and bot["provider"] == "user"
    # 토큰 재발급(만료 지정) → 옛 토큰은 즉시 무효
    old = Api(bu["authenticationMechanism"]["config"]["JWTToken"])
    new = api.put(f"/users/generateToken/{bu['id']}", {"JWTTokenExpiry": "7"})
    claims = jwt.decode(new["JWTToken"], options={"verify_signature": False})
    assert claims["isBot"] is True and claims["roles"] == ["DefaultBotRole"] and 0 < claims["exp"] - claims["iat"] <= 7 * 86400
    with pytest.raises(OMError) as e:
        old.get(f"/tables/{tables['orders']['id']}")
    assert e.value.status == 401 and "does not match the current bot's token" in e.value.message
    ba = Api(new["JWTToken"])
    assert ba.get(f"/tables/{tables['orders']['id']}")["name"] == "orders"
    # 기본 bot 역할: Organization 기본 역할(DataConsumer) 도 상속하므로 설명 편집은 되고, bot/webhook 생성·DisplayName 편집은 deny
    assert patch_desc(ba, tables["orders"]["id"], "by bot")["updatedBy"] == bu["name"]
    deny = [r for r in api.get("/policies/name/DefaultBotPolicy")["rules"] if r["effect"] == "deny"]
    assert {tuple(r["resources"]) for r in deny} == {("bot", "webhook"), ("All",)}
    with pytest.raises(OMError) as e:
        ba.patch(f"/tables/{tables['orders']['id']}", [{"op": "add", "path": "/displayName", "value": "x"}])
    assert e.value.status == 403 and "rule DefaultBotPolicy-DisplayName-Rule" in e.value.message or "EditDisplayName" in e.value.message
    api.put("/users/revokeToken", {"id": bu["id"]})
    with pytest.raises(OMError) as e:
        ba.get(f"/tables/{tables['orders']['id']}")
    assert e.value.status == 401
