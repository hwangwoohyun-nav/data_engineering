"""notes/12-auth.md 의 증거: PAT(createAccessToken/list/revoke), GMS 인증 off 면 토큰은 무시(actor __datahub_system), native 사용자 초대/가입/비밀번호 재설정/삭제,
역할(Reader 는 뮤테이션 403), 메타데이터 정책(actor/resource 필터, 5초 캐시, 소유자 조건), 그룹, METADATA_SERVICE_AUTH_ENABLED=true 토글(401, CLI 는 DATAHUB_GMS_TOKEN)."""
import json
import os
import subprocess
import time

import pymysql
import pytest
import requests

from conftest import FRONTEND, GMS, MYSQL, ROOT, cli, dataset_urn, ui_gql, ui_login, unique, wait_for
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.client import DataHubGraph, DatahubClientConfig
from datahub.metadata.schema_classes import (CorpUserCredentialsClass, DataHubPolicyInfoClass, DatasetPropertiesClass, NativeGroupMembershipClass,
                                             OwnerClass, OwnershipClass, RoleMembershipClass, TagPropertiesClass)

ADD_TAG = 'mutation($i: TagAssociationInput!){ addTag(input:$i) }'
PASSWORD = "learn-pw-0123"


def created_by(urn, aspect="datasetProperties"):
    with pymysql.connect(**MYSQL) as c, c.cursor() as cur:
        cur.execute("select createdby from metadata_aspect_v2 where urn=%s and aspect=%s and version=0", (urn, aspect))
        return cur.fetchone()[0]


def is_unauthorized(resp):
    return bool(resp.get("errors")) and resp["errors"][0]["extensions"].get("code") == 403


def create_pat(ui, name, actor="urn:li:corpuser:datahub"):
    r = ui_gql(ui, 'mutation($i: CreateAccessTokenInput!){ createAccessToken(input:$i){ accessToken metadata{ id name actorUrn ownerUrn expiresAt } } }',
               {"i": {"type": "PERSONAL", "actorUrn": actor, "duration": "ONE_HOUR", "name": name}})
    return r["data"]["createAccessToken"]


@pytest.fixture(scope="module")
def native_user(ui, graph):
    """초대 토큰으로 가입한 native 사용자 (이메일 형식 username). 끝나면 삭제."""
    inv = ui_gql(ui, 'mutation{ createInviteToken(input:{}){ inviteToken } }')["data"]["createInviteToken"]["inviteToken"]
    name = f"{unique('12user')}@learn.local"
    r = requests.post(f"{FRONTEND}/signUp", json={"fullName": "Learn User", "email": name, "password": PASSWORD, "title": "tester", "inviteToken": inv}, timeout=30)
    assert r.status_code == 200, r.text
    s = requests.Session()
    assert s.post(f"{FRONTEND}/logIn", json={"username": name, "password": PASSWORD}, timeout=30).status_code == 200
    yield {"name": name, "urn": f"urn:li:corpuser:{name}", "session": s, "invite": inv}
    if graph.exists(f"urn:li:corpuser:{name}"):
        graph.delete_entity(f"urn:li:corpuser:{name}", hard=True)


def test_pat_is_ignored_while_gms_auth_disabled(ui, urns):
    pat = create_pat(ui, "learn-12-pat")
    assert pat["metadata"]["actorUrn"] == pat["metadata"]["ownerUrn"] == "urn:li:corpuser:datahub" and pat["accessToken"].startswith("eyJ")   # JWT
    def listed():
        tokens = ui_gql(ui, '{ listAccessTokens(input:{start:0,count:20, filters:[{field:"ownerUrn", values:["urn:li:corpuser:datahub"]}]}){ tokens{ id name } } }')["data"]["listAccessTokens"]["tokens"]
        return pat["metadata"]["id"] in {t["id"] for t in tokens}
    wait_for(listed, what="token listed")                                     # 목록은 검색 인덱스(비동기) + ownerUrn 필터가 있어야 나온다
    u = dataset_urn(unique("12pat"))
    urns.append(u)
    DataHubGraph(DatahubClientConfig(server=GMS, token=pat["accessToken"])).emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description="d")))
    assert created_by(u) == "urn:li:corpuser:__datahub_system"               # 인증이 꺼져 있으면 토큰을 보내도 actor 는 시스템 사용자
    for headers in ({}, {"Authorization": f"Bearer {pat['accessToken']}"}, {"Authorization": "Bearer nope"}):
        r = requests.post(f"{GMS}/api/graphql", json={"query": "{ me { corpUser { urn } } }"}, headers=headers, timeout=30)
        assert r.status_code == 200 and r.json()["data"]["me"]["corpUser"]["urn"] == "urn:li:corpuser:__datahub_system", headers   # 잘못된 토큰도 통과
    assert ui_gql(ui, 'mutation($id:String!){ revokeAccessToken(tokenId:$id) }', {"id": pat["metadata"]["id"]})["data"]["revokeAccessToken"] is True


def test_native_user_signup_privileges_and_reset(ui, graph, native_user):
    name, urn, s = native_user["name"], native_user["urn"], native_user["session"]
    me = ui_gql(s, '{ me { corpUser { urn isNativeUser info { email displayName title } } platformPrivileges { managePolicies manageIdentities generatePersonalAccessTokens } } }')["data"]["me"]
    assert me["corpUser"]["urn"] == urn and me["corpUser"]["isNativeUser"] and me["corpUser"]["info"]["displayName"] == "Learn User"
    assert me["platformPrivileges"] == {"managePolicies": False, "manageIdentities": False, "generatePersonalAccessTokens": True}   # "All Users - Base Platform Privileges"
    cred = graph.get_aspect(urn, CorpUserCredentialsClass)
    assert cred.salt.startswith("v2:") and cred.hashedPassword and PASSWORD not in cred.hashedPassword
    r = requests.post(f"{FRONTEND}/signUp", json={"fullName": "x", "email": name, "password": PASSWORD, "title": "t", "inviteToken": native_user["invite"]}, timeout=30)
    assert r.status_code == 500                                               # 같은 사용자 재가입/잘못된 초대 토큰은 500
    assert requests.post(f"{FRONTEND}/signUp", json={"fullName": "x", "email": f"other-{name}", "password": PASSWORD, "title": "t", "inviteToken": "bad"}, timeout=30).status_code == 500
    assert requests.post(f"{FRONTEND}/signUp", json={"fullName": "x", "email": unique("12noat"), "password": PASSWORD, "title": "t", "inviteToken": native_user["invite"]}, timeout=30).json()["message"] == "Email must not be empty."   # @ 없는 이름
    reset = ui_gql(ui, 'mutation($i: CreateNativeUserResetTokenInput!){ createNativeUserResetToken(input:$i){ resetToken } }', {"i": {"userUrn": urn}})["data"]["createNativeUserResetToken"]["resetToken"]
    assert requests.post(f"{FRONTEND}/resetNativeUserCredentials", json={"email": name, "password": "learn-pw-4567", "resetToken": reset}, timeout=30).status_code == 200
    assert requests.post(f"{FRONTEND}/logIn", json={"username": name, "password": "learn-pw-4567"}, timeout=30).status_code == 200
    assert requests.post(f"{FRONTEND}/logIn", json={"username": name, "password": PASSWORD}, timeout=30).status_code == 400
    assert requests.post(f"{FRONTEND}/resetNativeUserCredentials", json={"email": name, "password": PASSWORD, "resetToken": reset}, timeout=30).status_code == 200   # 되돌린다


def test_roles_and_metadata_policies(ui, graph, emitter, native_user, urns):
    urn, s = native_user["urn"], native_user["session"]
    u, u2, tag = dataset_urn(unique("12pol")), dataset_urn(unique("12pol2")), "urn:li:tag:learn_12"
    urns.extend([u, u2, tag])
    for d in (u, u2):
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=d, aspect=DatasetPropertiesClass(description="d")))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=tag, aspect=TagPropertiesClass(name="learn_12")))
    add = lambda sess, d: ui_gql(sess, ADD_TAG, {"i": {"tagUrn": tag, "resourceUrn": d}})
    assert is_unauthorized(add(s, u))                                           # 역할/정책 없는 새 사용자: 읽기만
    assert ui_gql(s, 'query($u:String!){ dataset(urn:$u){ properties{ description } } }', {"u": u})["data"]["dataset"]["properties"]["description"] == "d"
    roles = ui_gql(ui, '{ listRoles(input:{start:0,count:10}){ roles{ urn } } }')["data"]["listRoles"]["roles"]
    assert {r["urn"] for r in roles} == {"urn:li:dataHubRole:Admin", "urn:li:dataHubRole:Editor", "urn:li:dataHubRole:Reader"}
    assert ui_gql(ui, 'mutation($i: BatchAssignRoleInput!){ batchAssignRole(input:$i) }', {"i": {"roleUrn": "urn:li:dataHubRole:Reader", "actors": [urn]}})["data"]["batchAssignRole"]
    assert graph.get_aspect(urn, RoleMembershipClass).roles == ["urn:li:dataHubRole:Reader"]
    time.sleep(6)
    assert is_unauthorized(add(s, u))                                           # Reader 는 여전히 403
    policy = {"type": "METADATA", "name": unique("12policy"), "state": "ACTIVE", "description": "learn", "privileges": ["EDIT_ENTITY_TAGS"],
              "actors": {"users": [urn], "allUsers": False, "allGroups": False, "resourceOwners": False},
              "resources": {"filter": {"criteria": [{"field": "TYPE", "values": ["dataset"], "condition": "EQUALS"}, {"field": "URN", "values": [u], "condition": "EQUALS"}]}}}
    purn = ui_gql(ui, 'mutation($i: PolicyUpdateInput!){ createPolicy(input:$i) }', {"i": policy})["data"]["createPolicy"]
    urns.append(purn)
    t0 = time.time()
    wait_for(lambda: not is_unauthorized(add(s, u)), timeout=30, what="policy cache refresh")
    assert time.time() - t0 < 15                                                # authorization.defaultAuthorizer.cacheRefreshIntervalSecs=5 (바로 되지 않고 캐시 주기 안에 된다)
    info = graph.get_aspect(purn, DataHubPolicyInfoClass)
    assert info.editable and info.actors.users == [urn] and info.resources.filter.criteria[1].values == [u]
    assert is_unauthorized(add(s, u2))                                          # URN 조건 밖의 dataset 은 안 된다
    assert ui_gql(s, 'mutation($i: TagAssociationInput!){ removeTag(input:$i) }', {"i": {"tagUrn": tag, "resourceUrn": u}})["data"]["removeTag"]    # EDIT_ENTITY_TAGS 는 추가/제거 둘 다
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u2, aspect=OwnershipClass(owners=[OwnerClass(owner=urn, type="DATAOWNER")])))
    assert add(s, u2)["data"]["addTag"] is True                                 # 기본 "Asset Owners - Metadata Policy": 소유자 조건은 즉시 평가
    r = ui_gql(ui, 'mutation($urn:String!,$i: PolicyUpdateInput!){ updatePolicy(urn:$urn, input:$i) }', {"urn": purn, "i": {**policy, "state": "INACTIVE"}})
    assert r["data"]["updatePolicy"] == purn
    wait_for(lambda: is_unauthorized(add(s, u)), timeout=30, what="inactive policy")


def test_groups_and_remove_user(ui, graph, native_user, urns):
    urn, name = native_user["urn"], native_user["name"]
    gurn = ui_gql(ui, 'mutation($i: CreateGroupInput!){ createGroup(input:$i) }', {"i": {"id": unique("12grp"), "name": "Learn Group"}})["data"]["createGroup"]
    urns.append(gurn)
    assert ui_gql(ui, 'mutation($i: AddGroupMembersInput!){ addGroupMembers(input:$i) }', {"i": {"groupUrn": gurn, "userUrns": [urn]}})["data"]["addGroupMembers"]
    assert graph.get_aspect(urn, NativeGroupMembershipClass).nativeGroups == [gurn]     # UI 에서 만든 그룹은 nativeGroupMembership (인제스천 그룹은 groupMembership)
    assert ui_gql(ui, 'mutation($urn:String!){ removeUser(urn:$urn) }', {"urn": urn})["data"]["removeUser"]
    assert not graph.exists(urn)                                                # removeUser 는 hard delete
    assert requests.post(f"{FRONTEND}/logIn", json={"username": name, "password": PASSWORD}, timeout=30).status_code == 400


def compose_gms(auth: bool):
    env = {**os.environ, "LEARN_DATAHUB_GMS_AUTH": "true" if auth else "false"}
    subprocess.run(["docker", "compose", "up", "-d", "--no-deps", "--wait", "datahub-gms"], cwd=ROOT, env=env, check=True, capture_output=True, timeout=300)
    status = lambda: requests.get(f"{GMS}/openapi/v1/system-info", timeout=10).status_code
    wait_for(lambda: status() == (401 if auth else 200), timeout=120, what="gms auth mode")


def test_gms_auth_required_toggle(ui, urns):
    """METADATA_SERVICE_AUTH_ENABLED=true 로 GMS 를 다시 띄운다 (약 1분). 끝나면 반드시 되돌린다."""
    meta = create_pat(ui, "learn-12-toggle")
    pat = meta["accessToken"]
    u = dataset_urn(unique("12auth"))
    urns.append(u)
    H = {"Authorization": f"Bearer {pat}"}
    compose_gms(True)
    try:
        t0 = time.time()
        wait_for(lambda: requests.get(f"{GMS}/openapi/v3/entity/dataset?count=1", headers=H, timeout=20).status_code == 200, timeout=60, what="policy cache warm-up")
        warmup = time.time() - t0                                              # 재시작 직후엔 정책 캐시가 비어 유효한 토큰도 403
        for path, kw in (("/health", {}), ("/config", {}), ("/openapi/v3/entity/dataset?count=1", {}), ("/openapi/v1/system-info", {}),
                         ("/entities?action=search", {"method": "POST", "json": {"entity": "dataset", "input": "*", "start": 0, "count": 1}}),
                         ("/api/graphql", {"method": "POST", "json": {"query": "{ me { corpUser { urn } } }"}})):
            m = kw.pop("method", "GET")
            codes = [requests.request(m, GMS + path, timeout=20, headers=h, **kw).status_code for h in ({}, H, {"Authorization": "Bearer nope"})]
            assert codes == ([200, 200, 200] if path in ("/health", "/config") else [401, 200, 401]), (path, codes)   # health/config 만 열려 있다
        r = requests.post(f"{GMS}/api/graphql", json={"query": "{ me { corpUser { urn } } }"}, headers=H, timeout=20).json()
        assert r["data"]["me"]["corpUser"]["urn"] == "urn:li:corpuser:datahub"
        DataHubGraph(DatahubClientConfig(server=GMS, token=pat)).emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description="d")))
        assert created_by(u) == "urn:li:corpuser:datahub"                      # 이제 actor 는 토큰의 주인
        with pytest.raises(Exception, match="401"):
            DataHubGraph(DatahubClientConfig(server=GMS)).emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description="x")))
        assert cli("get", "--urn", u, "-a", "datasetProperties", check=False).returncode == 1
        assert cli("--token", pat, "get", "--urn", u, check=False).returncode == 2                     # 1.9 CLI 엔 전역 --token 이 없다
        assert '"description": "d"' in cli("get", "--urn", u, "-a", "datasetProperties", env={"DATAHUB_GMS_TOKEN": pat}).stdout   # 환경 변수 또는 datahub init
        assert ui_gql(ui, '{ me { corpUser { urn } } }')["data"]["me"]["corpUser"]["urn"] == "urn:li:corpuser:datahub"     # frontend 는 시스템 클라이언트 비밀로 GMS 에 붙는다
        other = create_pat(ui, "learn-12-revoke")
        assert requests.get(f"{GMS}/openapi/v1/system-info", headers={"Authorization": f"Bearer {other['accessToken']}"}, timeout=20).status_code == 200
        ui_gql(ui, 'mutation($id:String!){ revokeAccessToken(tokenId:$id) }', {"id": other["metadata"]["id"]})
        wait_for(lambda: requests.get(f"{GMS}/openapi/v1/system-info", headers={"Authorization": f"Bearer {other['accessToken']}"}, timeout=20).status_code == 401, timeout=30, what="revoked token")
    finally:
        compose_gms(False)
    ui_gql(ui, 'mutation($id:String!){ revokeAccessToken(tokenId:$id) }', {"id": meta["metadata"]["id"]})
    assert warmup < 60
