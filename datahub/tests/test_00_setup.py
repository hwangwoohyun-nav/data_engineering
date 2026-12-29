"""notes/00-setup.md 의 증거: 구성 요소가 만든 저장소(MySQL/OpenSearch/Kafka), 인증 없는 actor, dataset 한 바퀴."""
import json

import requests

from conftest import (FRONTEND, GMS, KAFKA, SEARCH, cli, dataset_urn, docker_exec, gql, openapi, ui_gql,
                      unique, wait_indexed)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.metadata.schema_classes import DatasetPropertiesClass


def test_health_and_config(gms):
    assert requests.get(f"{GMS}/health", timeout=5).status_code == 200
    cfg = requests.get(f"{GMS}/config", timeout=5).json()
    assert cfg["versions"]["acryldata/datahub"]["version"] == "v1.9.1"
    assert cfg["managedIngestion"] == {"enabled": True, "defaultCliVersion": "1.9.0.8"}
    assert cfg["patchCapable"] is True and cfg["statefulIngestionCapable"] is True
    assert cfg["datahub"]["serverType"] == "quickstart"
    assert cfg["noCode"] == "true"   # 엔터티별 테이블이 없는 "no-code" 저장 방식(아래 테스트)


def test_system_update_created_storage(gms, mysql_conn):
    # MySQL: 테이블은 metadata_aspect_v2 하나뿐 (엔터티/aspect 종류별 테이블이 없다)
    with mysql_conn.cursor() as cur:
        cur.execute("SHOW TABLES")
        tables = sorted(r[0] for r in cur.fetchall())
        assert tables == ["metadata_aspect_v2"]
        cur.execute("SHOW COLUMNS FROM metadata_aspect_v2")
        cols = [r[0] for r in cur.fetchall()]
        assert cols == ["urn", "aspect", "version", "metadata", "systemmetadata", "createdon", "createdby", "createdfor"]
        # system-update 의 단계(step) 하나하나가 dataHubUpgrade 엔터티로 남는다 (SystemUpdate 전체 하나가 아니라 단계별)
        cur.execute("SELECT urn FROM metadata_aspect_v2 WHERE urn LIKE 'urn:li:dataHubUpgrade:%' "
                    "AND aspect = 'dataHubUpgradeResult' AND version = 0")
        steps = sorted(r[0] for r in cur.fetchall())
        assert len(steps) >= 40 and "urn:li:dataHubUpgrade:SystemUpdate" not in steps
        assert any(u.startswith("urn:li:dataHubUpgrade:BuildIndicesIncremental_v1.9.1") for u in steps)
        assert "urn:li:dataHubUpgrade:bootstrap-root-user-v5" in steps   # datahub 사용자 생성 단계
        # 기본 정책(policy) 들도 엔터티로 들어 있다
        cur.execute("SELECT count(*) FROM metadata_aspect_v2 WHERE aspect = 'dataHubPolicyInfo' AND version = 0")
        assert cur.fetchone()[0] >= 10

    # OpenSearch: 엔터티마다 <entity>index_v2, timeseries aspect 마다 <entity>_<aspect>aspect_v1, 그래프 graph_service_v1
    indices = {r["index"]: int(r["docs.count"]) for r in
               requests.get(f"{SEARCH}/_cat/indices?format=json&h=index,docs.count", timeout=10).json()}
    assert {"datasetindex_v2", "corpuserindex_v2", "glossarytermindex_v2", "graph_service_v1",
            "dataset_datasetprofileaspect_v1", "assertion_assertionruneventaspect_v1"} <= set(indices)
    assert indices["datahubpolicyindex_v2"] >= 10

    # Kafka: MCP(제안) → MCL(로그, versioned/timeseries) → PlatformEvent, 실패 MCP 토픽
    topics = set(docker_exec("learn-datahub-kafka", "kafka-topics", "--bootstrap-server", "broker:29092", "--list").split())
    assert {"MetadataChangeProposal_v1", "MetadataChangeLog_Versioned_v1", "MetadataChangeLog_Timeseries_v1",
            "PlatformEvent_v1", "FailedMetadataChangeProposal_v1", "DataHubUsageEvent_v1"} <= topics
    assert KAFKA.endswith("17092")


def test_actor_without_token_is_system_user(graph, ui):
    me = gql(graph, "{ me { corpUser { urn } platformPrivileges { managePolicies } } }")["me"]
    assert me["corpUser"]["urn"] == "urn:li:corpuser:__datahub_system"
    assert me["platformPrivileges"]["managePolicies"] is True
    # frontend 세션(로그인 datahub/datahub) 으로 부르면 로그인한 사용자
    me_ui = ui_gql(ui, "{ me { corpUser { urn username } } }")["data"]["me"]["corpUser"]
    assert me_ui == {"urn": "urn:li:corpuser:datahub", "username": "datahub"}
    assert ui.cookies.get("PLAY_SESSION")


def test_dataset_roundtrip(graph, emitter, ui, urns):
    name = unique("00")
    urn = dataset_urn(name)
    urns.append(urn)
    assert graph.exists(urn) is False
    emitter.emit(MetadataChangeProposalWrapper(
        entityUrn=urn, aspect=DatasetPropertiesClass(description="00장 왕복", customProperties={"chapter": "00"})))
    # 쓰기 직후: DB 에는 바로 있고(exists/get), 검색 인덱스는 MCL 을 거쳐 나중에
    assert graph.exists(urn) is True
    props = graph.get_aspect(urn, DatasetPropertiesClass)
    assert props.description == "00장 왕복" and props.customProperties == {"chapter": "00"}
    wait_indexed(graph, urn, present=True)

    # OpenAPI v3: 엔터티의 aspect 를 JSON 으로
    r = openapi("GET", f"/v3/entity/dataset/{urn}", params={"aspects": ["datasetProperties", "datasetKey"]})
    assert r.status_code == 200
    body = r.json()
    assert body["urn"] == urn
    assert body["datasetProperties"]["value"]["description"] == "00장 왕복"
    assert body["datasetKey"]["value"] == {"platform": "urn:li:dataPlatform:learn", "name": name, "origin": "PROD"}

    # UI(frontend GraphQL) 와 CLI 도 같은 것을 본다
    ds = ui_gql(ui, "query($u: String!) { dataset(urn: $u) { name platform { name } properties { description } } }",
                {"u": urn})["data"]["dataset"]
    assert ds == {"name": name, "platform": {"name": "learn"}, "properties": {"description": "00장 왕복"}}
    out = cli("get", "--urn", urn, "--aspect", "datasetProperties").stdout
    assert json.loads(out)["datasetProperties"]["description"] == "00장 왕복"
    assert "true" in cli("exists", "--urn", urn).stdout.lower()

    # hard delete 하면 DB 와 인덱스에서 모두 사라진다
    graph.delete_entity(urn, hard=True)
    assert graph.exists(urn) is False
    wait_indexed(graph, urn, present=False)
    assert openapi("GET", f"/v3/entity/dataset/{urn}").status_code == 404
    urns.remove(urn)


def test_cli_and_frontend_versions(gms):
    assert "DataHub CLI version: 1.9.0.8" in cli("version").stdout
    assert requests.get(f"{FRONTEND}/admin", timeout=10).status_code == 200
