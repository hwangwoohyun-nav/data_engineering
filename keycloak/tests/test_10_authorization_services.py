"""10. Authorization Services (Keycloak 의 중앙 집중 인가, UMA 2.0 기반).

- 클라이언트의 `authorizationServicesEnabled=true` → 그 클라이언트가 resource server 가 된다 (`/clients/{id}/authz/resource-server`).
  모델: resource(이름/URI/type/scopes/owner) + scope + policy(role/user/group/client/time/regex/aggregate…; 조건) + permission(resource/scope 기반; 어떤 policy 들이 어떤 resource/scope 를 지키는지).
- 평가 결과는 RPT(requesting party token): 토큰 엔드포인트 `grant_type=urn:ietf:params:oauth:grant-type:uma-ticket` + `audience=<rs>` (bearer 는 사용자 access token).
  `response_mode=permissions|decision`, `permission=resource#scope` 로 범위를 좁힌다. 거부는 403 `access_denied/not_authorized`.
- decision strategy 가 두 층이다: permission 안의 policy 들(UNANIMOUS/AFFIRMATIVE/CONSENSUS) 과 resource server 전체(같은 resource/scope 에 적용되는 permission 들).
  **resource server 가 UNANIMOUS(기본) 면 resource type 권한 하나가 모든 doc 를 지키므로, 다른 permission 이 허용해도 그 권한이 거부하면 전부 거부된다.**
- UMA: PAT(resource server 의 client_credentials, 역할 `uma_protection`) 로 protection API(resource_set/permission ticket) 를 쓰고, 사용자가 소유한 리소스는 realm `userManagedAccessAllowed` 를 켜면 account API 로 공유/승인한다.
"""
import json

import jwt
import pytest
import requests

from conftest import BASE, create_client, create_user, token_url

UMA = "urn:ietf:params:oauth:grant-type:uma-ticket"


def dec(token):
    return jwt.decode(token, options={"verify_signature": False})


@pytest.fixture(scope="module")
def rs(kc, admin, realm):
    """resource server(api) + public 앱(app) + 역할/사용자. 반환 dict."""
    admin.update_realm(realm, {"userManagedAccessAllowed": True})
    cid, iid, secret = create_client(kc, "api", authorizationServicesEnabled=True, serviceAccountsEnabled=True)
    app = create_client(kc, "app", public=True)[0]
    kc.create_realm_role({"name": "editor"})
    kc.create_realm_role({"name": "viewer"})
    users = {u: create_user(kc, u, password="pw", email=f"{u}@learn.local") for u in ("alice", "bob", "carol")}
    kc.assign_realm_roles(users["alice"], [kc.get_realm_role("editor")])
    kc.assign_realm_roles(users["bob"], [kc.get_realm_role("viewer")])
    return {"cid": cid, "iid": iid, "secret": secret, "app": app, "users": users, "authz": f"admin/realms/{realm}/clients/{iid}/authz/resource-server"}


def post(kc, rs, path, body):
    r = kc.connection.raw_post(f"{rs['authz']}/{path}", data=json.dumps(body))
    assert r.status_code == 201, (path, r.status_code, r.text)
    return r.json()


def tok(realm, rs, user):
    return requests.post(token_url(realm), data={"grant_type": "password", "client_id": rs["app"], "username": user, "password": "pw"}, timeout=10).json()["access_token"]


def rpt(realm, rs, user, **kw):
    return requests.post(token_url(realm), data={"grant_type": UMA, "audience": rs["cid"]} | kw, headers={"Authorization": f"Bearer {tok(realm, rs, user)}"}, timeout=10)


def perms(r):
    """permissions 응답 → {rsname: scopes 집합}"""
    assert r.status_code == 200, r.text
    return {p["rsname"]: set(p["scopes"]) for p in r.json()}


def denied(r):
    return r.status_code == 403 and r.json() == {"error": "access_denied", "error_description": "not_authorized"}


def pat(realm, rs):
    return requests.post(token_url(realm), data={"grant_type": "client_credentials"}, auth=(rs["cid"], rs["secret"]), timeout=10).json()["access_token"]


def test_resource_server_model(kc, realm, rs):
    server = kc.connection.raw_get(rs["authz"]).json()
    assert {k: server[k] for k in ("allowRemoteResourceManagement", "policyEnforcementMode", "decisionStrategy")} == {"allowRemoteResourceManagement": True, "policyEnforcementMode": "ENFORCING", "decisionStrategy": "UNANIMOUS"}
    assert kc.connection.raw_get(f"{rs['authz']}/resource").json() == [] and kc.connection.raw_get(f"{rs['authz']}/policy").json() == []  # 26.8: 기본 리소스/정책 없음
    assert sorted(p["type"] for p in kc.connection.raw_get(f"{rs['authz']}/policy/providers").json()) == ["aggregate", "client", "client-scope", "group", "regex", "resource", "role", "scope", "time", "user"]
    assert kc.connection.raw_post(f"{rs['authz']}/policy/js", data=json.dumps({"name": "js", "code": "$evaluation.grant();"})).status_code == 404  # JS 정책은 scripts 기능(preview) 없이는 없다
    for n in ("read", "write", "delete"):
        post(kc, rs, "scope", {"name": n})
    doc1 = post(kc, rs, "resource", {"name": "doc:1", "type": "urn:api:doc", "uris": ["/docs/1", "/docs/1/*"], "scopes": [{"name": "read"}, {"name": "write"}, {"name": "delete"}], "attributes": {"tier": ["gold"]}})
    assert doc1["owner"] == {"id": rs["iid"], "name": "api"} and doc1["ownerManagedAccess"] is False  # 기본 소유자는 resource server
    doc2 = post(kc, rs, "resource", {"name": "doc:2", "type": "urn:api:userdoc", "uris": ["/docs/2"], "scopes": [{"name": "read"}, {"name": "write"}], "owner": {"id": rs["users"]["carol"]}, "ownerManagedAccess": True})
    assert doc2["owner"]["name"] == "carol"
    rs["doc1"], rs["doc2"] = doc1["_id"], doc2["_id"]
    assert kc.connection.raw_get(f"{rs['authz']}/resource?uri=/docs/1").json()[0]["name"] == "doc:1"


def test_policies_permissions_and_rpt(kc, realm, rs):
    role = lambda n: kc.get_realm_role(n)["id"]  # noqa: E731
    scope = {s["name"]: s["id"] for s in kc.connection.raw_get(f"{rs['authz']}/scope").json()}
    p_editor = post(kc, rs, "policy/role", {"name": "only-editors", "roles": [{"id": role("editor"), "required": False}], "logic": "POSITIVE"})
    p_any = post(kc, rs, "policy/role", {"name": "viewers-or-editors", "roles": [{"id": role("viewer")}, {"id": role("editor")}], "logic": "POSITIVE"})  # required=false: 하나면 된다
    p_never = post(kc, rs, "policy/time", {"name": "from-2099", "notBefore": "2099-01-01 00:00:00", "logic": "POSITIVE"})
    p_carol = post(kc, rs, "policy/user", {"name": "only-carol", "users": [rs["users"]["carol"]], "logic": "POSITIVE"})
    rs["policies"] = {"editor": p_editor["id"], "any": p_any["id"], "never": p_never["id"], "carol": p_carol["id"]}
    post(kc, rs, "permission/scope", {"name": "doc:1 read", "resources": [rs["doc1"]], "scopes": [scope["read"]], "policies": [p_any["id"]]})
    post(kc, rs, "permission/scope", {"name": "doc:1 write", "resources": [rs["doc1"]], "scopes": [scope["write"]], "policies": [p_editor["id"]]})
    post(kc, rs, "permission/scope", {"name": "doc:1 delete", "resources": [rs["doc1"]], "scopes": [scope["delete"]], "policies": [p_editor["id"], p_never["id"]], "decisionStrategy": "UNANIMOUS"})
    assert perms(rpt(realm, rs, "alice", response_mode="permissions")) == {"doc:1": {"read", "write"}}  # delete 는 time policy 가 거부 (UNANIMOUS)
    assert perms(rpt(realm, rs, "bob", response_mode="permissions")) == {"doc:1": {"read"}}
    assert denied(rpt(realm, rs, "carol", response_mode="permissions"))  # 소유자라고 자동으로 허용되지 않는다 (정책이나 UMA 공유가 필요)
    assert rpt(realm, rs, "bob", response_mode="decision", permission="doc:1#read").json() == {"result": True}
    assert denied(rpt(realm, rs, "bob", response_mode="decision", permission="doc:1#write"))
    assert denied(rpt(realm, rs, "alice", response_mode="decision", permission="doc:1#delete"))
    assert perms(rpt(realm, rs, "alice", response_mode="permissions", permission="doc:1")) == {"doc:1": {"read", "write"}}  # 리소스 전체
    assert perms(rpt(realm, rs, "alice", response_mode="permissions", permission="#read")) == {"doc:1": {"read"}}  # 스코프만: 모든 리소스에서
    r = requests.post(token_url(realm), data=[("grant_type", UMA), ("audience", rs["cid"]), ("response_mode", "permissions"), ("permission", "doc:1#read"), ("permission", "doc:1#delete")], headers={"Authorization": f"Bearer {tok(realm, rs, 'alice')}"}, timeout=10)
    assert perms(r) == {"doc:1": {"read"}}  # 여러 permission 중 되는 것만 (부분 허용)
    r = rpt(realm, rs, "alice")
    t = dec(r.json()["access_token"])
    assert (t["aud"], t["azp"], t["typ"]) == ("api", "app", "Bearer") and t["authorization"]["permissions"][0]["rsname"] == "doc:1" and set(t["authorization"]["permissions"][0]["scopes"]) == {"read", "write"}
    assert r.json()["upgraded"] is False
    i = requests.post(f"{BASE}/realms/{realm}/protocol/openid-connect/token/introspect", data={"token_type_hint": "requesting_party_token", "token": r.json()["access_token"]}, auth=(rs["cid"], rs["secret"]), timeout=10).json()
    assert i["active"] and i["permissions"][0]["resource_id"] == rs["doc1"] and set(i["permissions"][0]["resource_scopes"]) == {"read", "write"}
    r = requests.post(token_url(realm), data={"grant_type": UMA, "response_mode": "permissions"}, headers={"Authorization": f"Bearer {tok(realm, rs, 'alice')}"}, timeout=10)
    assert r.json()["error_description"] == "You must provide the issuedFor"  # audience 도 ticket 도 없으면


def test_evaluate_api(kc, realm, rs):
    ev = lambda user, resources, ent=False: kc.connection.raw_post(f"{rs['authz']}/policy/evaluate", data=json.dumps({"userId": rs["users"][user], "clientId": rs["iid"], "resources": resources, "entitlements": ent, "context": {"attributes": {}}, "roleIds": []})).json()  # noqa: E731
    r = ev("bob", [{"name": "doc:1", "scopes": [{"name": "write"}]}])
    assert r["status"] == "DENY"
    assert {p["policy"]["name"]: p["status"] for p in r["results"][0]["policies"]} == {"doc:1 read": "PERMIT", "doc:1 write": "DENY", "doc:1 delete": "DENY"}  # 리소스에 걸린 모든 permission 을 평가해 보여준다
    r = ev("bob", [], ent=True)
    assert r["status"] == "PERMIT" and [(x["resource"]["name"], sorted(s["name"] for s in x["scopes"])) for x in r["results"]] == [("doc:1 with scopes [read]", ["read"])]
    r = ev("alice", [{"name": "doc:1", "scopes": [{"name": "delete"}]}])
    d = next(p for p in r["results"][0]["policies"] if p["policy"]["name"] == "doc:1 delete")
    assert {a["policy"]["name"]: a["status"] for a in d["associatedPolicies"]} == {"only-editors": "PERMIT", "from-2099": "DENY"} and d["status"] == "DENY"


def test_decision_strategy_and_enforcement_mode(kc, realm, rs):
    server = kc.connection.raw_get(rs["authz"]).json()
    p_type = post(kc, rs, "permission/resource", {"name": "any doc for carol", "resourceType": "urn:api:doc", "policies": [rs["policies"]["carol"]]})  # type 권한: 그 type 의 모든 리소스
    try:
        assert denied(rpt(realm, rs, "alice", response_mode="permissions"))  # UNANIMOUS: doc:1 에 걸린 permission 중 'any doc for carol' 이 alice 를 거부 → 전부 거부
        assert denied(rpt(realm, rs, "carol", response_mode="permissions"))  # carol 도 doc:1 은 못 받는다 (read/write/delete permission 이 거부)
        kc.connection.raw_put(rs["authz"], data=json.dumps(server | {"decisionStrategy": "AFFIRMATIVE"}))
        assert perms(rpt(realm, rs, "alice", response_mode="permissions")) == {"doc:1": {"read", "write"}}
        assert perms(rpt(realm, rs, "carol", response_mode="permissions")) == {"doc:1": {"read", "write", "delete"}}  # 하나만 허용하면 된다
        assert denied(rpt(realm, rs, "alice", response_mode="decision", permission="doc:1#delete"))  # permission 안의 UNANIMOUS 는 그대로
        kc.connection.raw_put(rs["authz"], data=json.dumps(server | {"policyEnforcementMode": "DISABLED"}))
        assert perms(rpt(realm, rs, "bob", response_mode="permissions")) == {"doc:1": {"read", "write", "delete"}}  # DISABLED: 전부 허용 (UMA realm 에서 사용자 소유 doc:2 는 제외)
    finally:
        kc.connection.raw_put(rs["authz"], data=json.dumps(server))
        kc.connection.raw_delete(f"{rs['authz']}/permission/{p_type['id']}")
    assert perms(rpt(realm, rs, "bob", response_mode="permissions")) == {"doc:1": {"read"}}


def test_typed_resource_permission_inheritance(kc, realm, rs):
    """resource server 소유 리소스(doc:1, type urn:api:doc) 의 permission 은 같은 type 의 사용자 소유 리소스에 상속된다."""
    doc7 = post(kc, rs, "resource", {"name": "doc:7", "type": "urn:api:doc", "scopes": [{"name": "read"}, {"name": "write"}], "owner": {"id": rs["users"]["carol"]}, "ownerManagedAccess": True})
    try:
        assert perms(rpt(realm, rs, "alice", response_mode="permissions")) == {"doc:1": {"read", "write"}}  # 전체 목록엔 안 나오지만
        assert perms(rpt(realm, rs, "alice", response_mode="permissions", permission="#read")) == {"doc:1": {"read"}, "doc:7": {"read"}}  # 스코프로 물으면 doc:7 도 (doc:1 read 의 viewers-or-editors 상속)
        assert denied(rpt(realm, rs, "bob", response_mode="permissions", permission="#write"))  # 하나도 없으면 빈 목록이 아니라 403
    finally:
        kc.connection.raw_delete(f"{rs['authz']}/resource/{doc7['_id']}")


def test_uma_protection_api_and_tickets(kc, realm, rs):
    t = pat(realm, rs)
    assert dec(t)["resource_access"]["api"]["roles"] == ["uma_protection"]  # PAT = resource server 의 service account 토큰
    H = {"Authorization": f"Bearer {t}"}
    cfg = requests.get(f"{BASE}/realms/{realm}/.well-known/uma2-configuration", timeout=10).json()
    assert cfg["resource_registration_endpoint"] == f"{BASE}/realms/{realm}/authz/protection/resource_set" and cfg["permission_endpoint"] == f"{BASE}/realms/{realm}/authz/protection/permission"
    r = requests.post(cfg["resource_registration_endpoint"], json={"name": "doc:3", "type": "urn:api:doc", "scopes": ["read", "write"], "owner": {"id": rs["users"]["carol"]}, "ownerManagedAccess": True}, headers=H, timeout=10)
    assert r.status_code == 201 and r.json()["owner"]["name"] == "api"  # protection API 로 만들면 owner 지정은 무시된다 (admin API 와 다름)
    assert requests.get(f"{cfg['resource_registration_endpoint']}?uri=/docs/1", headers=H, timeout=10).json() == [rs["doc1"]]
    assert requests.get(f"{cfg['resource_registration_endpoint']}?matchingUri=true&uri=/docs/1/comments", headers=H, timeout=10).json() == [rs["doc1"]]  # PEP: URI 패턴(/docs/1/*) 매칭
    assert requests.get(f"{cfg['resource_registration_endpoint']}?matchingUri=true&uri=/docs/9", headers=H, timeout=10).json() == []
    ticket = requests.post(cfg["permission_endpoint"], json=[{"resource_id": rs["doc2"], "resource_scopes": ["read"]}], headers=H, timeout=10).json()["ticket"]
    assert dec(ticket)["permissions"] == [{"scopes": ["read"], "rsid": rs["doc2"]}] and dec(ticket)["aud"] == f"{BASE}/realms/{realm}" and dec(ticket)["exp"] - dec(ticket)["iat"] == 300
    r = requests.post(token_url(realm), data={"grant_type": UMA, "ticket": ticket}, headers={"Authorization": f"Bearer {tok(realm, rs, 'bob')}"}, timeout=10)
    assert (r.status_code, r.json()["error_description"]) == (403, "request_submitted")  # 소유자 관리 리소스: 거부 대신 요청이 남는다
    pending = requests.get(f"{cfg['permission_endpoint']}/ticket?resourceId={rs['doc2']}&granted=false", headers=H, timeout=10).json()
    assert [(x["requester"], x["owner"], x["granted"]) for x in pending] == [(rs["users"]["bob"], rs["users"]["carol"], False)]
    # 소유자 carol 이 account API 로 승인 (realm userManagedAccessAllowed 필요)
    ch = {"Authorization": f"Bearer {tok(realm, rs, 'carol')}", "Accept": "application/json"}  # Accept 가 없으면 account 콘솔 HTML 이 온다
    req = requests.get(f"{BASE}/realms/{realm}/account/resources/{rs['doc2']}/permissions/requests", headers=ch, timeout=10).json()
    assert [(x["username"], x["scopes"]) for x in req] == [("bob", ["read"])]  # (resources/pending-requests 는 여기선 빈 목록)
    assert [x["name"] for x in requests.get(f"{BASE}/realms/{realm}/account/resources", headers=ch, timeout=10).json()] == ["doc:2"]
    assert requests.put(f"{BASE}/realms/{realm}/account/resources/{rs['doc2']}/permissions", json=[{"username": "bob", "scopes": ["read"]}], headers=ch, timeout=10).status_code == 204
    assert requests.get(f"{cfg['permission_endpoint']}/ticket?resourceId={rs['doc2']}", headers=H, timeout=10).json()[0]["granted"] is True
    r = requests.post(token_url(realm), data={"grant_type": UMA, "ticket": requests.post(cfg["permission_endpoint"], json=[{"resource_id": rs["doc2"], "resource_scopes": ["read"]}], headers=H, timeout=10).json()["ticket"]}, headers={"Authorization": f"Bearer {tok(realm, rs, 'bob')}"}, timeout=10)
    assert dec(r.json()["access_token"])["authorization"]["permissions"] == [{"scopes": ["read"], "rsid": rs["doc2"], "rsname": "doc:2"}]
    assert perms(rpt(realm, rs, "bob", response_mode="permissions")) == {"doc:1": {"read"}, "doc:2": {"read"}}
    shared = requests.get(f"{BASE}/realms/{realm}/account/resources/shared-with-me", headers={"Authorization": f"Bearer {tok(realm, rs, 'bob')}", "Accept": "application/json"}, timeout=10).json()
    assert [(x["name"], x["scopes"][0]["name"]) for x in shared] == [("doc:2", "read")]
    assert requests.put(f"{BASE}/realms/{realm}/account/resources/{rs['doc2']}/permissions", json=[{"username": "bob", "scopes": []}], headers=ch, timeout=10).status_code == 204  # 빈 scopes = 회수
    assert perms(rpt(realm, rs, "bob", response_mode="permissions")) == {"doc:1": {"read"}}
    # resource server 가 PAT 로 직접 ticket 을 승인할 수도 있다
    requests.post(token_url(realm), data={"grant_type": UMA, "ticket": requests.post(cfg["permission_endpoint"], json=[{"resource_id": rs["doc2"], "resource_scopes": ["write"]}], headers=H, timeout=10).json()["ticket"], "submit_request": "true"}, headers={"Authorization": f"Bearer {tok(realm, rs, 'bob')}"}, timeout=10)
    pending = requests.get(f"{cfg['permission_endpoint']}/ticket?resourceId={rs['doc2']}&granted=false", headers=H, timeout=10).json()
    assert requests.put(f"{cfg['permission_endpoint']}/ticket", json=pending[0] | {"granted": True}, headers=H, timeout=10).status_code == 204
    assert perms(rpt(realm, rs, "bob", response_mode="permissions")) == {"doc:1": {"read"}, "doc:2": {"write"}}
    assert rpt(realm, rs, "alice", response_mode="permissions", permission="doc:3").status_code == 403  # RS 소유 + 정책 없음 = 거부


def test_other_policy_types_and_export(kc, realm, rs):
    g = kc.create_group({"name": "ops"})
    kc.group_user_add(rs["users"]["bob"], g)
    scope = {s["name"]: s["id"] for s in kc.connection.raw_get(f"{rs['authz']}/scope").json()}
    p_group = post(kc, rs, "policy/group", {"name": "ops-group", "groups": [{"id": g, "extendChildren": False}]})
    p_regex = post(kc, rs, "policy/regex", {"name": "corp-mail", "targetClaim": "email", "pattern": "carol@.*"})
    p_client = post(kc, rs, "policy/client", {"name": "only-api-client", "clients": [rs["iid"]]})
    p_not_viewer = post(kc, rs, "policy/role", {"name": "not-viewers", "roles": [{"id": kc.get_realm_role("viewer")["id"]}], "logic": "NEGATIVE"})
    p_agg = post(kc, rs, "policy/aggregate", {"name": "ops-or-carol", "policies": [p_group["id"], p_regex["id"]], "decisionStrategy": "AFFIRMATIVE"})
    perm = post(kc, rs, "permission/scope", {"name": "doc:1 delete (agg)", "resources": [rs["doc1"]], "scopes": [scope["delete"]], "policies": [p_agg["id"]]})
    perm2 = post(kc, rs, "permission/scope", {"name": "doc:1 write (not viewer, via api)", "resources": [rs["doc1"]], "scopes": [scope["write"]], "policies": [p_not_viewer["id"], p_client["id"]]})
    try:
        assert perms(rpt(realm, rs, "bob", response_mode="permissions")) == {"doc:1": {"read"}, "doc:2": {"write"}}  # delete: 기존 'doc:1 delete'(editor) 가 거부 (UNANIMOUS); doc:2 write 는 앞 테스트의 UMA 승인
        assert denied(rpt(realm, rs, "carol", response_mode="permissions", permission="doc:1"))  # doc:1 delete: 'doc:1 delete'(editor+time) 가 거부 (regex 매치는 되지만 UNANIMOUS)
        ev = kc.connection.raw_post(f"{rs['authz']}/policy/evaluate", data=json.dumps({"userId": rs["users"]["bob"], "clientId": rs["iid"], "resources": [{"name": "doc:1", "scopes": [{"name": "delete"}, {"name": "write"}]}], "entitlements": False, "context": {"attributes": {}}, "roleIds": []})).json()
        st = {p["policy"]["name"]: p["status"] for p in ev["results"][0]["policies"]}
        assert st["doc:1 delete (agg)"] == "PERMIT" and st["doc:1 delete"] == "DENY" and st["doc:1 write (not viewer, via api)"] == "DENY"  # bob: ops 그룹 PERMIT, viewer 라 NEGATIVE 거부
        ev = kc.connection.raw_post(f"{rs['authz']}/policy/evaluate", data=json.dumps({"userId": rs["users"]["alice"], "clientId": rs["iid"], "resources": [{"name": "doc:1", "scopes": [{"name": "write"}]}], "entitlements": False, "context": {"attributes": {}}, "roleIds": []})).json()
        w = next(p for p in ev["results"][0]["policies"] if p["policy"]["name"].startswith("doc:1 write (not"))
        assert {a["policy"]["name"]: a["status"] for a in w["associatedPolicies"]} == {"not-viewers": "PERMIT", "only-api-client": "PERMIT"}  # evaluate 는 clientId 기준이라 client policy 통과
        assert perms(rpt(realm, rs, "alice", response_mode="permissions")) == {"doc:1": {"read"}}  # 실제 RPT 는 app 클라이언트 토큰 → client policy 거부 → write 전체 거부
    finally:
        kc.connection.raw_delete(f"{rs['authz']}/permission/{perm['id']}")
        kc.connection.raw_delete(f"{rs['authz']}/permission/{perm2['id']}")
    export = kc.connection.raw_get(f"{rs['authz']}/settings").json()
    assert {"resources", "policies", "scopes", "decisionStrategy", "policyEnforcementMode"} <= set(export) and {p["name"] for p in export["policies"]} >= {"only-editors", "doc:1 read", "ops-or-carol"}  # permission 도 policies 에 들어간다
