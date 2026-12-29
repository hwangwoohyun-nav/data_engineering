"""notes/12-security.md 의 증거: 데모 설정의 내부 사용자/역할/매핑, _plugins/_security/api 로 사용자·역할·매핑 생성, 인덱스 패턴 권한과 403, DLS/FLS/field masking, authinfo/account, 핫리로드."""
import json
import uuid

import pytest
from opensearchpy import AuthenticationException, AuthorizationException

from conftest import make_client

USER_PW = "Learn-User!2026pw"


@pytest.fixture(scope="module")
def sec(osc):
    """사용자 learn-<u>(backend_role learners) + 역할(learn-sec-<u>-* 읽기, DLS team=data, FLS ~secret, email 마스킹) + 매핑. 끝나면 전부 삭제."""
    u = uuid.uuid4().hex[:6]
    user, role, pattern = f"learn-{u}", f"learn-role-{u}", f"learn-sec-{u}-*"
    api = "/_plugins/_security/api"
    assert osc.http.put(f"{api}/internalusers/{user}", body={"password": USER_PW, "backend_roles": [f"learners-{u}"], "attributes": {"team": "data"}})["status"] == "CREATED"
    assert osc.http.put(f"{api}/roles/{role}", body={
        "cluster_permissions": ["cluster_composite_ops_ro", "cluster:monitor/health"],
        "index_permissions": [{"index_patterns": [pattern], "allowed_actions": ["read", "search"],
                               "dls": json.dumps({"term": {"team": "data"}}), "fls": ["~secret"], "masked_fields": ["email"]}]})["status"] == "CREATED"
    assert osc.http.put(f"{api}/rolesmapping/{role}", body={"backend_roles": [f"learners-{u}"]})["status"] == "CREATED"   # 사용자가 아니라 backend role 로 매핑
    idx = f"learn-sec-{u}-a"
    osc.indices.create(index=idx, body={"settings": {"number_of_replicas": 0}})
    osc.index(index=idx, id="1", body={"team": "data", "email": "a@x.com", "secret": "s1", "v": 1})
    osc.index(index=idx, id="2", body={"team": "ops", "email": "b@x.com", "secret": "s2", "v": 2}, refresh=True)
    yield {"u": u, "user": user, "role": role, "idx": idx, "client": make_client(user=user, password=USER_PW)}
    osc.indices.delete(index=idx, ignore_unavailable=True)
    for path in (f"rolesmapping/{role}", f"roles/{role}", f"internalusers/{user}"):
        try:
            osc.http.delete(f"{api}/{path}")
        except Exception:
            pass


def test_demo_configuration(osc):
    """데모 설정: 내부 사용자 몇 명, reserved 역할, admin 은 backend_role 'admin' → all_access 매핑으로 권한을 받는다 (사용자 이름 자체가 아니라)."""
    users = osc.http.get("/_plugins/_security/api/internalusers")
    assert {"admin", "kibanaserver", "kibanaro", "readall", "logstash", "snapshotrestore"} <= set(users)
    assert users["admin"]["backend_roles"] == ["admin"] and users["admin"]["reserved"] is True and users["admin"]["hash"] == ""   # 해시는 안 보여 준다
    mapping = osc.http.get("/_plugins/_security/api/rolesmapping/all_access")["all_access"]
    assert mapping["backend_roles"] == ["admin"] and mapping["users"] == []
    readall = osc.http.get("/_plugins/_security/api/roles/readall")["readall"]
    assert readall["index_permissions"][0] == {"index_patterns": ["*"], "allowed_actions": ["read"], "fls": [], "masked_fields": []}
    assert readall["static"] is True and readall["reserved"] is True                                   # static: 코드에 박힌 역할, 수정 불가
    groups = osc.http.get("/_plugins/_security/api/actiongroups")
    assert {"read", "search", "crud", "write", "manage_aliases", "manage_snapshots"} <= set(groups)        # 액션 그룹 = 권한 묶음
    assert "indices:data/read/search*" in groups["search"]["allowed_actions"]
    health = osc.http.get("/_plugins/_security/health")
    assert health["status"] == "UP" and health["mode"] == "strict"
    authc = osc.http.get("/_plugins/_security/api/securityconfig")["config"]["dynamic"]["authc"]
    assert authc["basic_internal_auth_domain"]["http_enabled"] is True and authc["basic_internal_auth_domain"]["authentication_backend"]["type"] == "intern"
    assert {"ldap", "jwt_auth_domain", "proxy_auth_domain", "clientcert_auth_domain"} <= set(authc)       # 다른 인증 도메인은 준비만 돼 있고 꺼져 있다


def test_user_identity_and_cluster_permissions(osc, sec):
    cl = sec["client"]
    me = cl.http.get("/_plugins/_security/authinfo")
    assert me["user_name"] == sec["user"] and me["backend_roles"] == [f"learners-{sec['u']}"] and me["roles"] == [sec["role"]]
    assert me["custom_attribute_names"] == ["attr.internal.team"]                                         # 사용자 속성은 DLS 의 ${attr.internal.team} 치환에 쓸 수 있다
    assert cl.http.get("/_plugins/_security/api/account")["roles"] == [sec["role"]]
    assert cl.cluster.health()["status"] in ("green", "yellow")                                            # cluster:monitor/health 를 줬다
    with pytest.raises(AuthorizationException) as e:                                                     # 루트(info) 조차 cluster:monitor/main 권한이 필요
        cl.info()
    assert "no permissions for [cluster:monitor/main]" in e.value.info["error"]["reason"]
    with pytest.raises(AuthorizationException) as e:
        cl.cluster.put_settings(body={"persistent": {"cluster.routing.allocation.enable": "all"}})
    assert e.value.status_code == 403 and e.value.error == "security_exception"
    with pytest.raises(AuthorizationException):                                                          # 보안 API 자체도 권한 밖
        cl.http.get("/_plugins/_security/api/internalusers")
    with pytest.raises(AuthenticationException):
        make_client(user=sec["user"], password="wrong").info()


def test_index_permissions_read_only_and_pattern(osc, sec):
    cl, idx = sec["client"], sec["idx"]
    assert cl.search(index=idx, body={"query": {"match_all": {}}})["hits"]["total"]["value"] >= 1
    with pytest.raises(AuthorizationException) as e:                                                     # 쓰기 없음 → 403 + 어떤 액션이 막혔는지
        cl.index(index=idx, id="3", body={"team": "data", "v": 3})
    assert "no permissions for [indices:data/write/index]" in e.value.info["error"]["reason"]
    with pytest.raises(AuthorizationException):
        cl.delete(index=idx, id="1")
    with pytest.raises(AuthorizationException):
        cl.indices.delete(index=idx)
    other = f"learn-secother-{sec['u']}"
    osc.indices.create(index=other, body={"settings": {"number_of_replicas": 0}})
    try:
        with pytest.raises(AuthorizationException):                                                      # 패턴 밖 인덱스는 읽기도 불가
            cl.search(index=other, body={"query": {"match_all": {}}})
        # 와일드카드/alias 로 넓게 검색해도 허용된 인덱스만 (기본 do_not_fail_on_forbidden=false 면 403)
        with pytest.raises(AuthorizationException):
            cl.search(index="learn-sec*", body={"query": {"match_all": {}}})
    finally:
        osc.indices.delete(index=other)


def test_dls_fls_masking(osc, sec):
    """DLS: 문서 수준 필터(team=data 만), FLS: 필드 제외(~secret), masking: 값 해시. 검색/get/집계 모두 적용되고 사용자는 그 사실을 모른다."""
    cl, idx = sec["client"], sec["idx"]
    assert osc.search(index=idx, body={"query": {"match_all": {}}})["hits"]["total"]["value"] == 2         # admin 은 전부
    r = cl.search(index=idx, body={"query": {"match_all": {}}})
    assert r["hits"]["total"]["value"] == 1 and r["hits"]["hits"][0]["_id"] == "1"                        # DLS
    src = r["hits"]["hits"][0]["_source"]
    assert "secret" not in src and set(src) == {"team", "email", "v"}                                    # FLS
    assert src["email"] != "a@x.com" and len(src["email"]) == 64                                         # masking: SHA-256 hex (기본)
    assert cl.get(index=idx, id="1")["_source"]["email"] == src["email"]                                 # 같은 값은 같은 해시 (조인/그룹은 가능)
    assert cl.exists(index=idx, id="2") is False                                                         # DLS 밖 문서는 get 도 없음
    assert cl.count(index=idx)["count"] == 1
    buckets = cl.search(index=idx, body={"size": 0, "aggs": {"t": {"terms": {"field": "team.keyword"}}}})["aggregations"]["t"]["buckets"]
    assert buckets == [{"key": "data", "doc_count": 1}]                                                  # 집계도 DLS 안에서
    assert cl.search(index=idx, body={"query": {"term": {"secret": "s1"}}})["hits"]["total"]["value"] == 0   # FLS 로 뺀 필드는 검색 조건으로도 안 보인다
    assert cl.search(index=idx, body={"query": {"term": {"email.keyword": "a@x.com"}}})["hits"]["total"]["value"] == 0   # 마스킹 필드도 원값으로 검색 불가


def test_role_change_hot_reload_and_password(osc, sec):
    """역할을 고치면 즉시 반영된다 (캐시 무효화). 사용자는 자기 비밀번호를 account API 로 바꾼다."""
    cl, role, idx = sec["client"], sec["role"], sec["idx"]
    current = osc.http.get(f"/_plugins/_security/api/roles/{role}")[role]
    perms = current["index_permissions"][0]
    perms["allowed_actions"] = ["read", "search", "write"]
    osc.http.put(f"/_plugins/_security/api/roles/{role}", body={"cluster_permissions": current["cluster_permissions"], "index_permissions": [perms]})
    with pytest.raises(AuthorizationException) as e:                                                     # 인덱스 write 만으론 부족: 단건 index 도 내부적으로 bulk 라 클러스터 수준 bulk 권한이 필요
        cl.index(index=idx, id="3", body={"team": "data", "v": 3}, refresh=True)
    assert "no permissions for [indices:data/write/bulk]" in e.value.info["error"]["reason"]
    osc.http.put(f"/_plugins/_security/api/roles/{role}", body={"cluster_permissions": current["cluster_permissions"] + ["cluster_composite_ops"], "index_permissions": [perms]})
    assert cl.index(index=idx, id="3", body={"team": "data", "v": 3}, refresh=True)["result"] == "created"   # 새 세션 없이 바로 (핫리로드)
    assert cl.search(index=idx, body={"query": {"match_all": {}}})["hits"]["total"]["value"] == 2
    osc.transport.perform_request("PATCH", f"/_plugins/_security/api/roles/{role}",                      # JSON patch (http 헬퍼엔 patch 가 없다)
                                  body=[{"op": "replace", "path": "/index_permissions/0/allowed_actions", "value": ["read"]}])
    with pytest.raises(AuthorizationException):
        cl.index(index=idx, id="4", body={"team": "data", "v": 4})
    osc.delete(index=idx, id="3", refresh=True)

    new_pw = USER_PW + "2"
    assert cl.http.put("/_plugins/_security/api/account", body={"current_password": USER_PW, "password": new_pw})["status"] == "OK"
    with pytest.raises(AuthenticationException):
        make_client(user=sec["user"], password=USER_PW).cluster.health()
    assert make_client(user=sec["user"], password=new_pw).cluster.health()["cluster_name"] == "learn"
    sec["client"] = make_client(user=sec["user"], password=new_pw)
    # reserved 사용자는 못 지운다
    with pytest.raises(Exception) as e:
        osc.http.delete("/_plugins/_security/api/internalusers/admin")
    assert getattr(e.value, "status_code", None) == 403
