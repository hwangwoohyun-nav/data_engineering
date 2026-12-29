"""notes/02-emitting.md 의 증거: REST emitter 의 emit 모드, 배치, Kafka emitter, PATCH/DELETE changeType, 잘못된 MCP."""
import json
import subprocess

import pytest
from confluent_kafka import Consumer, TopicPartition

from conftest import KAFKA, cli, dataset_urn, openapi, search_urns, unique, wait_for, wait_indexed
from datahub.configuration.common import TraceValidationError
from datahub.emitter.kafka_emitter import DatahubKafkaEmitter, KafkaEmitterConfig
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import DatahubRestEmitter, EmitMode
from datahub.metadata.schema_classes import (ChangeTypeClass, DatasetPropertiesClass, GenericAspectClass, GlobalTagsClass,
                                             MetadataChangeProposalClass, TagAssociationClass)
from datahub.specific.dataset import DatasetPatchBuilder

MCP_TOPIC = "MetadataChangeProposal_v1"


def props(desc):
    return DatasetPropertiesClass(description=desc)


def topic_end_offsets(topic):
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": unique("wm")})
    try:
        parts = c.list_topics(topic, timeout=10).topics[topic].partitions
        return sum(c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in parts)
    finally:
        c.close()


@pytest.fixture(scope="module")
def oapi(gms):
    """OpenAPI 경로로 쓰는 emitter (기본 emitter 는 client_mode/환경 변수에 따라 restli `/aspects?action=ingestProposal`)."""
    return DatahubRestEmitter(gms, openapi_ingestion=True)


def test_emit_modes(graph, oapi, urns):
    # SYNC_PRIMARY(기본): DB 는 동기, 인덱스는 비동기 → 돌아오자마자 exists 는 참
    u1 = dataset_urn(unique("02sp")); urns.append(u1)
    traces = oapi.emit_mcps([MetadataChangeProposalWrapper(entityUrn=u1, aspect=props("sync-primary"))])
    assert graph.exists(u1) is True and len(traces) == 1 and traces[0].trace_id
    # ASYNC: Kafka MCP 토픽에 넣고 바로 돌아온다 → 직후엔 DB 에도 없다
    u2 = dataset_urn(unique("02as")); urns.append(u2)
    before = topic_end_offsets(MCP_TOPIC)
    oapi.emit_mcps([MetadataChangeProposalWrapper(entityUrn=u2, aspect=props("async"))], emit_mode=EmitMode.ASYNC)
    assert graph.exists(u2) is False
    assert topic_end_offsets(MCP_TOPIC) == before + 1   # 동기 모드는 이 토픽을 거치지 않는다 (아래 비교)
    wait_for(lambda: graph.exists(u2), what="async MCP consumed")
    # SYNC_WAIT: 이 구성(MCL 배치 소비) 에선 돌아온 직후 검색엔 아직 없다 (DB 만 보장)
    u3 = dataset_urn(unique("02sw")); urns.append(u3)
    oapi.emit_mcps([MetadataChangeProposalWrapper(entityUrn=u3, aspect=props("sync-wait"))], emit_mode=EmitMode.SYNC_WAIT)
    assert graph.exists(u3) is True
    # ASYNC_WAIT: Kafka 를 거치되 DB·인덱스 쓰기가 끝날 때까지(trace) 기다린다 → 돌아오면 exists 는 참.
    # 검색은 인덱스 refresh(3초) 가 더 필요할 수 있다. 또 소비자가 trace 조회보다 먼저 처리해 버리면 GMS 가
    # "Consumer has processed past the offset" 로 실패를 보고해 TraceValidationError 가 난다(경쟁). 그때도 데이터는 있다.
    u4 = dataset_urn(unique("02aw")); urns.append(u4)
    before = topic_end_offsets(MCP_TOPIC)
    try:
        oapi.emit_mcps([MetadataChangeProposalWrapper(entityUrn=u4, aspect=props("async-wait"))], emit_mode=EmitMode.ASYNC_WAIT)
        assert graph.exists(u4) is True
        wait_indexed(graph, u4, timeout=10)
    except TraceValidationError as e:
        assert "Consumer has processed past the offset" in str(e)
        wait_for(lambda: graph.exists(u4), what="async-wait MCP consumed despite trace error")
        wait_indexed(graph, u4)
    assert topic_end_offsets(MCP_TOPIC) == before + 1


def test_sync_mode_bypasses_mcp_topic(graph, emitter, urns):
    u = dataset_urn(unique("02nokafka")); urns.append(u)
    before = topic_end_offsets(MCP_TOPIC)
    emitter.emit_mcps([MetadataChangeProposalWrapper(entityUrn=u, aspect=props("a")),
                       MetadataChangeProposalWrapper(entityUrn=u, aspect=GlobalTagsClass(tags=[TagAssociationClass(tag="urn:li:tag:t1")]))])
    assert graph.exists(u) is True
    assert topic_end_offsets(MCP_TOPIC) == before   # 동기 REST 쓰기는 MCP 토픽을 거치지 않는다 (MCL 만 나간다)
    raw = graph.get_entity_raw(u)
    assert {"datasetProperties", "globalTags"} <= set(raw["aspects"])


def test_patch_appends_upsert_replaces(graph, emitter, urns):
    u = dataset_urn(unique("02patch")); urns.append(u)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=GlobalTagsClass(tags=[TagAssociationClass(tag="urn:li:tag:t1")])))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description="orig", customProperties={"a": "1"})))
    mcps = list(DatasetPatchBuilder(u).add_tag(TagAssociationClass(tag="urn:li:tag:t2"))
                .set_description("patched").add_custom_property("b", "2").build())
    assert [(m.aspectName, m.changeType) for m in mcps] == [("globalTags", "PATCH"), ("datasetProperties", "PATCH")]
    patch = json.loads(mcps[1].aspect.value)   # JSON patch 연산 목록
    assert patch == [{"op": "add", "path": "/description", "value": "patched"},
                     {"op": "add", "path": "/customProperties/b", "value": "2"}]
    for m in mcps:
        emitter.emit(m)
    assert [t.tag for t in graph.get_aspect(u, GlobalTagsClass).tags] == ["urn:li:tag:t1", "urn:li:tag:t2"]   # 덧붙음
    p = graph.get_aspect(u, DatasetPropertiesClass)
    assert p.description == "patched" and p.customProperties == {"a": "1", "b": "2"}   # 기존 키는 남는다
    # UPSERT 는 aspect 전체 교체
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=GlobalTagsClass(tags=[TagAssociationClass(tag="urn:li:tag:t3")])))
    assert [t.tag for t in graph.get_aspect(u, GlobalTagsClass).tags] == ["urn:li:tag:t3"]


def test_delete_change_type_and_openapi_aspect_delete(graph, emitter, mysql_conn, urns):
    u = dataset_urn(unique("02del")); urns.append(u)
    emitter.emit_mcps([MetadataChangeProposalWrapper(entityUrn=u, aspect=props("d")),
                       MetadataChangeProposalWrapper(entityUrn=u, aspect=GlobalTagsClass(tags=[TagAssociationClass(tag="urn:li:tag:t1")]))])
    with pytest.raises(Exception, match="Delete not supported for non key aspect: globalTags"):
        emitter.emit(MetadataChangeProposalClass(entityType="dataset", entityUrn=u, aspectName="globalTags",
                                                 changeType=ChangeTypeClass.DELETE))
    # aspect 하나만 지우는 건 OpenAPI v3 DELETE. MySQL 행 자체가 사라진다 (버전 기록 없음)
    assert openapi("DELETE", f"/v3/entity/dataset/{u}/globalTags").status_code == 200
    assert graph.get_aspect(u, GlobalTagsClass) is None
    assert graph.get_aspect(u, DatasetPropertiesClass).description == "d"
    with mysql_conn.cursor() as cur:
        cur.execute("SELECT DISTINCT aspect FROM metadata_aspect_v2 WHERE urn = %s", (u,))
        assert "globalTags" not in {r[0] for r in cur.fetchall()}


def test_invalid_mcp_rejected(emitter, urns):
    u = dataset_urn(unique("02bad")); urns.append(u)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=props("ok")))
    bad = MetadataChangeProposalClass(entityType="dataset", entityUrn=u, aspectName="ownership", changeType=ChangeTypeClass.UPSERT,
                                      aspect=GenericAspectClass(value=b'{"bogus": 1}', contentType="application/json"))
    with pytest.raises(Exception, match="/owners :: field is required"):
        emitter.emit(bad)
    unknown = MetadataChangeProposalClass(entityType="dataset", entityUrn=u, aspectName="noSuchAspect", changeType=ChangeTypeClass.UPSERT,
                                          aspect=GenericAspectClass(value=b"{}", contentType="application/json"))
    with pytest.raises(Exception, match="Unknown aspect noSuchAspect for entity dataset"):
        emitter.emit(unknown)


def test_kafka_emitter(graph, gms, urns):
    ke = DatahubKafkaEmitter(KafkaEmitterConfig.parse_obj(
        {"connection": {"bootstrap": KAFKA, "schema_registry_url": f"{gms}/schema-registry/api/"}}))
    u = dataset_urn(unique("02kafka")); urns.append(u)
    res = {}
    ke.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=props("via-kafka")), callback=lambda err, msg: res.update(err=err))
    ke.flush()
    assert res == {"err": None}            # 콜백은 "브로커가 받았다" 까지만 안다
    wait_for(lambda: graph.exists(u), what="kafka MCP consumed")
    assert graph.get_aspect(u, DatasetPropertiesClass).description == "via-kafka"
    # 잘못된 MCP 도 콜백은 성공: 실패는 GMS 의 소비자에서 나고 FailedMetadataChangeProposal_v1 토픽으로 간다
    ub = dataset_urn(unique("02kbad"))
    bad = MetadataChangeProposalClass(entityType="dataset", entityUrn=ub, aspectName="ownership", changeType=ChangeTypeClass.UPSERT,
                                      aspect=GenericAspectClass(value=b'{"bogus": 1}', contentType="application/json"))
    res = {}
    ke.emit(bad, callback=lambda err, msg: res.update(err=err))
    ke.flush()
    assert res == {"err": None}

    def failed_topic_has_urn():
        out = subprocess.run(["docker", "exec", "learn-datahub-kafka", "kafka-console-consumer", "--bootstrap-server", "broker:29092",
                              "--topic", "FailedMetadataChangeProposal_v1", "--from-beginning", "--timeout-ms", "5000"],
                             capture_output=True, text=True, errors="replace").stdout
        return ub in out and "/owners :: field is required" in out
    wait_for(failed_topic_has_urn, timeout=60, interval=2, what="failed MCP in FailedMetadataChangeProposal_v1")
    assert graph.exists(ub) is False


def test_openapi_v3_post_and_cli_put(graph, emitter, urns, tmp_path):
    u = dataset_urn(unique("02raw")); urns.append(u)
    body = [{"urn": u, "datasetProperties": {"value": {"description": "via-openapi-v3"}}}]
    r = openapi("POST", "/v3/entity/dataset", params={"async": "false"}, json=body)
    assert r.status_code == 200 and r.json()[0]["urn"] == u
    assert graph.get_aspect(u, DatasetPropertiesClass).description == "via-openapi-v3"
    f = tmp_path / "props.json"
    f.write_text(json.dumps({"description": "via-cli-put"}))
    out = cli("put", "aspect", "--urn", u, "--aspect", "datasetProperties", "-d", str(f)).stdout
    assert "Update succeeded with status 200" in out
    assert graph.get_aspect(u, DatasetPropertiesClass).description == "via-cli-put"
