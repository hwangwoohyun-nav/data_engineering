"""notes/01-metadata-model.md 의 증거: URN 문법, 엔터티 등록부, aspect 버전, timeseries, 인제스천 vs UI 편집, systemMetadata."""
import time

import pytest
import requests

from conftest import MYSQL, SEARCH, dataset_urn, openapi, ui_gql, unique, wait_for
from datahub.emitter.mce_builder import make_dataset_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.metadata.schema_classes import (ChangeTypeClass, DatasetProfileClass, DatasetPropertiesClass,
                                             EditableDatasetPropertiesClass, StatusClass, SystemMetadataClass)
from datahub.metadata.urns import DatasetUrn, SchemaFieldUrn
from datahub.utilities.urns.error import InvalidUrnError
from datahub.utilities.urns.urn import Urn


def rows(mysql_conn, urn, aspect=None):
    with mysql_conn.cursor() as cur:
        cur.execute("SELECT aspect, version, JSON_EXTRACT(metadata, '$.description') FROM metadata_aspect_v2 "
                    "WHERE urn = %s AND (%s IS NULL OR aspect = %s) ORDER BY aspect, version", (urn, aspect, aspect))
        return [(a, v, d.strip('"') if d else d) for a, v, d in cur.fetchall()]


def test_urn_syntax():
    u = DatasetUrn(platform="learn", name="db.schema.ta,ble(1)", env="PROD")
    # dataset urn = (플랫폼 urn, 이름, env) 세 부분. 부분 안의 ',' '(' ')' 는 URL 인코딩된다
    assert str(u) == "urn:li:dataset:(urn:li:dataPlatform:learn,db.schema.ta%2Cble%281%29,PROD)"
    assert str(u) == make_dataset_urn("learn", "db.schema.ta,ble(1)", "PROD")
    parsed = DatasetUrn.from_string(str(u))
    assert parsed.platform == "urn:li:dataPlatform:learn" and parsed.env == "PROD"
    assert parsed.name == "db.schema.ta%2Cble%281%29"   # 파싱해도 인코딩된 채로 돌려준다
    generic = Urn.from_string(str(u))
    assert generic.entity_type == "dataset" and isinstance(generic, DatasetUrn)
    # 열(schemaField) urn 은 dataset urn 을 통째로 품는다
    assert SchemaFieldUrn(parent=u, field_path="col").urn() == f"urn:li:schemaField:({u},col)"
    with pytest.raises(InvalidUrnError):
        Urn.from_string("urn:li:dataset:bad")
    with pytest.raises(InvalidUrnError):
        Urn.from_string("not-a-urn")


def test_entity_registry(graph):
    specs = graph.get_entity_aspect_specs().entity_aspects
    assert len(specs) >= 60
    assert {"datasetKey", "datasetProperties", "editableDatasetProperties", "schemaMetadata", "upstreamLineage",
            "ownership", "globalTags", "glossaryTerms", "domains", "status", "datasetProfile", "operation",
            "structuredProperties", "browsePathsV2"} <= specs["dataset"]
    assert "corpUserInfo" in specs["corpuser"] and "corpUserInfo" not in specs["dataset"]
    # ownership/globalTags 같은 공용 aspect 는 여러 엔터티에 붙는다
    assert {"dataset", "dashboard", "dataJob", "glossaryTerm", "container"} <= {e for e, a in specs.items() if "ownership" in a}


def test_aspect_versions(graph, emitter, mysql_conn, urns):
    urn = dataset_urn(unique("01"))
    urns.append(urn)
    for desc in ["v-a", "v-b", "v-b", "v-c"]:   # 같은 값("v-b") 을 다시 쓰는 것 포함
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=DatasetPropertiesClass(description=desc)))
    # version 0 이 항상 최신, 과거는 1 부터 오래된 순. 같은 값 쓰기는 새 버전을 만들지 않는다(no-op)
    assert rows(mysql_conn, urn, "datasetProperties") == [("datasetProperties", 0, "v-c"),
                                                          ("datasetProperties", 1, "v-a"),
                                                          ("datasetProperties", 2, "v-b")]
    assert graph.get_aspect(urn, DatasetPropertiesClass, version=1).description == "v-a"
    assert graph.get_aspect(urn, DatasetPropertiesClass).description == "v-c"
    for v, desc in [(0, "v-c"), (1, "v-a"), (2, "v-b"), (3, "v-c")]:   # 없는 3 을 달라고 해도 최신이 온다
        r = openapi("GET", f"/v3/entity/dataset/{urn}/datasetProperties", params={"version": v})
        assert r.status_code == 200 and r.json()["value"]["description"] == desc, (v, r.text)
    sm = graph.get_entity_raw(urn, ["datasetProperties"])["aspects"]["datasetProperties"]["systemMetadata"]
    assert sm["version"] == "3" and sm["runId"] == "no-run-id-provided"   # 쓰기 횟수(no-op 제외), 기본 runId


def test_key_and_side_effect_aspects(graph, emitter, urns):
    urn = dataset_urn(unique("01key"))
    urns.append(urn)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=DatasetPropertiesClass(description="only props")))
    raw = graph.get_entity_raw(urn)
    # 아무 aspect 하나만 써도 key aspect 와 부수 aspect(플랫폼 인스턴스, 브라우즈 경로) 가 같이 생긴다
    assert sorted(raw["aspects"]) == ["browsePathsV2", "dataPlatformInstance", "datasetKey", "datasetProperties"]
    assert raw["aspects"]["datasetKey"]["value"] == {"platform": "urn:li:dataPlatform:learn", "name": urn.split(",")[1], "origin": "PROD"}
    assert raw["aspects"]["dataPlatformInstance"]["value"] == {"platform": "urn:li:dataPlatform:learn"}
    assert raw["aspects"]["browsePathsV2"]["value"]["path"] == [{"id": "Default"}]   # 컨테이너가 없으면 "Default" 경로


def test_timeseries_aspect_lives_only_in_search_index(graph, emitter, mysql_conn, urns):
    urn = dataset_urn(unique("01ts"))
    urns.append(urn)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=DatasetPropertiesClass(description="ts")))
    t0 = int(time.time() * 1000)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=DatasetProfileClass(timestampMillis=t0, rowCount=42)))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=DatasetProfileClass(timestampMillis=t0 + 1000, rowCount=43)))
    assert [a for a, _, _ in rows(mysql_conn, urn) if a == "datasetProfile"] == []   # MySQL 엔 없다
    latest = wait_for(lambda: graph.get_latest_timeseries_value(urn, DatasetProfileClass, {}), what="profile indexed")
    assert latest.rowCount == 43 and latest.timestampMillis == t0 + 1000
    assert sorted(v.rowCount for v in graph.get_timeseries_values(urn, DatasetProfileClass, {})) == [42, 43]
    hits = requests.get(f"{SEARCH}/dataset_datasetprofileaspect_v1/_search", params={"q": f'urn:"{urn}"'}, timeout=10).json()["hits"]
    assert hits["total"]["value"] == 2 and {"event", "timestampMillis", "runId"} <= set(hits["hits"][0]["_source"])


def test_ingested_vs_editable_description(graph, emitter, ui, urns):
    urn = dataset_urn(unique("01edit"))
    urns.append(urn)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=DatasetPropertiesClass(description="ingested")))
    assert graph.get_aspect(urn, EditableDatasetPropertiesClass) is None
    r = ui_gql(ui, 'mutation($u: String!) { updateDescription(input: {resourceUrn: $u, description: "ui-edited"}) }', {"u": urn})
    assert r["data"]["updateDescription"] is True
    assert graph.get_aspect(urn, EditableDatasetPropertiesClass).description == "ui-edited"
    # 다음 인제스천이 datasetProperties 를 덮어도 UI 편집(editable*) 은 별도 aspect 라 살아남는다
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=DatasetPropertiesClass(description="ingested-2")))
    assert graph.get_aspect(urn, DatasetPropertiesClass).description == "ingested-2"
    assert graph.get_aspect(urn, EditableDatasetPropertiesClass).description == "ui-edited"
    q = ui_gql(ui, "query($u: String!) { dataset(urn: $u) { properties { description } editableProperties { description } } }", {"u": urn})
    assert q["data"]["dataset"] == {"properties": {"description": "ingested-2"}, "editableProperties": {"description": "ui-edited"}}


def test_system_metadata_run_id(graph, emitter, mysql_conn, urns):
    urn = dataset_urn(unique("01run"))
    urns.append(urn)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=StatusClass(removed=False),
                                               systemMetadata=SystemMetadataClass(runId="learn-run-1")))
    sm = graph.get_entity_raw(urn, ["status"])["aspects"]["status"]["systemMetadata"]
    assert sm["runId"] == "learn-run-1" and sm["lastRunId"] == "no-run-id-provided" and sm["version"] == "1"
    first_observed = sm["lastObserved"]
    time.sleep(0.05)
    # 같은 값을 다른 run 이 다시 쓰면: 새 버전은 없고 lastObserved/lastRunId 만 바뀐다
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=StatusClass(removed=False),
                                               systemMetadata=SystemMetadataClass(runId="learn-run-2")))
    sm2 = graph.get_entity_raw(urn, ["status"])["aspects"]["status"]["systemMetadata"]
    assert [v for a, v, _ in rows(mysql_conn, urn, "status")] == [0]
    assert sm2["lastObserved"] > first_observed
    assert (sm2["runId"], sm2["lastRunId"], sm2["version"]) == ("learn-run-2", "learn-run-1", "1")


def test_create_change_type_rejected_when_exists(emitter, urns):
    urn = dataset_urn(unique("01create"))
    urns.append(urn)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=DatasetPropertiesClass(description="first"),
                                               changeType=ChangeTypeClass.CREATE))
    with pytest.raises(Exception) as ei:
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=DatasetPropertiesClass(description="second"),
                                                   changeType=ChangeTypeClass.CREATE))
    assert "changeType=CREATE" in str(ei.value) and "Failed to validate MCP" in str(ei.value)
