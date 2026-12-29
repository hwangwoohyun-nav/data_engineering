"""notes/11-events-actions.md 의 증거: Kafka 토픽 지도와 내장 schema registry, MCL(before/after, no-op 쓰기는 MCL 없음), timeseries MCL 토픽,
PlatformEvent(entityChangeEvent 카테고리), FailedMetadataChangeProposal, 로컬 `datahub actions run` + 커스텀 Action + event_type 필터."""
import json
import os
import subprocess
import sys
import time
import uuid

import pytest

from conftest import GMS, KAFKA, ROOT, dataset_urn, unique, wait_for
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.metadata.schema_classes import (DatasetProfileClass, DatasetPropertiesClass, GlobalTagsClass, OwnerClass, OwnershipClass,
                                             StructuredPropertiesClass, StructuredPropertyValueAssignmentClass, TagAssociationClass)

SR_URL = f"{GMS}/schema-registry/api/"
MCL, MCL_TS, PE, FAILED, MCP = ("MetadataChangeLog_Versioned_v1", "MetadataChangeLog_Timeseries_v1", "PlatformEvent_v1",
                                "FailedMetadataChangeProposal_v1", "MetadataChangeProposal_v1")
PLUGINS = str(ROOT / "plugins")
RECIPE = ROOT / "recipes" / "11-actions" / "file_action.yml"


class Tail:
    """토픽의 모든 파티션을 '지금' 오프셋부터 읽는 1회용 consumer (Avro 는 GMS 내장 schema registry 로 푼다)."""
    def __init__(self, topic):
        self.topic = topic
        self.c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"learn-tail-{uuid.uuid4()}", "enable.auto.commit": False})
        parts = AdminClient({"bootstrap.servers": KAFKA}).list_topics(topic, timeout=10).topics[topic].partitions
        self.c.assign([TopicPartition(topic, p, self.c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]) for p in parts])
        self.des = AvroDeserializer(SchemaRegistryClient({"url": SR_URL}))

    def read(self, seconds=6):
        out, t0 = [], time.time()
        while time.time() - t0 < seconds:
            m = self.c.poll(1.0)
            if m is not None:
                out.append(self.des(m.value(), SerializationContext(self.topic, MessageField.VALUE)))
        self.c.close()
        return out


def test_topic_map_and_schema_registry(gms):
    md = AdminClient({"bootstrap.servers": KAFKA}).list_topics(timeout=10)
    assert {MCP, MCL, MCL_TS, PE, FAILED} <= set(md.topics)
    subjects = SchemaRegistryClient({"url": SR_URL}).get_subjects()                       # GMS 가 내장 schema registry 다 (confluent 호환 API)
    assert {f"{MCP}-value", f"{MCL}-value", f"{PE}-value", f"{FAILED}-value"} <= set(subjects)
    assert md.topics[MCL].partitions and all(len(md.topics[t].partitions) == 3 for t in (MCL, PE, MCP))


def test_mcl_has_before_and_after_and_noop_write_is_silent(emitter, graph, urns):
    u = dataset_urn(unique("11mcl"))
    urns.append(u)
    tail, tail_ts = Tail(MCL), Tail(MCL_TS)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description="d1")))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description="d1")))      # 같은 값 다시 쓰기
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description="d2")))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetProfileClass(timestampMillis=int(time.time() * 1000), rowCount=1)))
    mine = [m for m in tail.read() if m["entityUrn"] == u]
    assert sorted(m["aspectName"] for m in mine) == ["browsePathsV2", "dataPlatformInstance", "datasetKey", "datasetProperties", "datasetProperties"]   # 첫 쓰기에 key/기본 aspect 도 MCL
    props = [m for m in mine if m["aspectName"] == "datasetProperties"]
    assert len(props) == 2                                                     # 같은 값 다시 쓰기는 MCL 을 내지 않는다
    assert props[0]["previousAspectValue"] is None and json.loads(props[0]["aspect"]["value"])["description"] == "d1"
    assert json.loads(props[1]["previousAspectValue"]["value"])["description"] == "d1" and json.loads(props[1]["aspect"]["value"])["description"] == "d2"
    assert props[0]["changeType"] == "UPSERT" and props[0]["created"]["actor"] == "urn:li:corpuser:__datahub_system" and props[0]["systemMetadata"]["runId"] == "no-run-id-provided"
    assert [(m["aspectName"], m["changeType"]) for m in tail_ts.read(3) if m["entityUrn"] == u] == [("datasetProfile", "UPSERT")]    # timeseries 는 다른 토픽


def test_platform_events_entity_change_event(emitter, graph, urns):
    u = dataset_urn(unique("11pe"))
    urns.extend([u, "urn:li:tag:learn_11"])
    tail = Tail(PE)
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description="d1")))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=GlobalTagsClass(tags=[TagAssociationClass(tag="urn:li:tag:learn_11")])))
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=OwnershipClass(owners=[OwnerClass(owner="urn:li:corpuser:datahub", type="DATAOWNER")])))
    graph.delete_entity(u, hard=False)
    events = [(e["name"], json.loads(e["payload"]["value"])) for e in tail.read()]
    ece = [(p["category"], p["operation"], p.get("modifier")) for n, p in events if n == "entityChangeEvent" and p["entityUrn"] == u]
    assert ece == [("DOCUMENTATION", "ADD", None), ("LIFECYCLE", "CREATE", None), ("TAG", "ADD", "urn:li:tag:learn_11"),
                   ("OWNERSHIP", "ADD", "urn:li:corpuser:datahub"), ("LIFECYCLE", "SOFT_DELETE", None)]
    tag = next(p for n, p in events if n == "entityChangeEvent" and p["category"] == "TAG")
    assert tag["entityType"] == "dataset" and tag["parameters"]["tagUrn"] == "urn:li:tag:learn_11" and tag["auditStamp"]["actor"] == "urn:li:corpuser:__datahub_system"
    assert [n for n, p in events if n == "relationshipChangeEvent"]           # 1.9: 태그/소유자 관계는 relationshipChangeEvent 로도 나온다


def test_failed_mcp_topic_via_kafka_emitter(graph):
    from datahub.emitter.kafka_emitter import DatahubKafkaEmitter, KafkaEmitterConfig
    tail = Tail(FAILED)
    ke = DatahubKafkaEmitter(KafkaEmitterConfig.model_validate({"connection": {"bootstrap": KAFKA, "schema_registry_url": SR_URL}}))
    u = dataset_urn(unique("11bad"))
    bad = MetadataChangeProposalWrapper(entityUrn=u, aspect=StructuredPropertiesClass(
        properties=[StructuredPropertyValueAssignmentClass(propertyUrn="urn:li:structuredProperty:learn.nope", values=["1"])]))
    errors = []
    ke.emit(bad, callback=lambda err, msg: errors.append(err))                 # Kafka 로 보내면 producer 는 성공한다 (검증은 소비 쪽 mce-consumer)
    ke.flush()
    assert errors == [None]
    fails = [m for m in tail.read(10) if m["metadataChangeProposal"]["entityUrn"] == u]
    assert len(fails) == 1 and "Failed to validate MCP" in fails[0]["error"]   # 거부된 MCP 는 원본 MCP + error 로 Failed 토픽에 간다
    assert not graph.exists(u)


@pytest.fixture
def actions(tmp_path):
    events = tmp_path / "events.jsonl"
    env = {**os.environ, "PYTHONPATH": PLUGINS, "LEARN_EVENTS": str(events), "LEARN_ACTION_NAME": unique("11act"), "DATAHUB_GMS_URL": GMS, "LEARN_KAFKA": KAFKA}
    log = open(tmp_path / "actions.log", "w")
    proc = subprocess.Popen([sys.executable, "-m", "datahub", "actions", "run", "-c", str(RECIPE)], env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        wait_for(lambda: "is now running" in (tmp_path / "actions.log").read_text(), timeout=60, what="actions pipeline start")
        time.sleep(5)                                                          # consumer 가 파티션을 받을 때까지
        yield events
    finally:
        proc.terminate()
        proc.wait(timeout=30)
        log.close()


def test_local_actions_pipeline_with_custom_action_and_filter(actions, emitter, graph, urns):
    u = dataset_urn(unique("11act"))
    urns.extend([u, "urn:li:tag:learn_11"])
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=DatasetPropertiesClass(description="d1")))      # DOCUMENTATION → 필터에 걸러짐
    emitter.emit(MetadataChangeProposalWrapper(entityUrn=u, aspect=GlobalTagsClass(tags=[TagAssociationClass(tag="urn:li:tag:learn_11")])))
    graph.delete_entity(u, hard=False)
    def received():
        if not actions.exists():
            return None
        got = [json.loads(l) for l in actions.read_text().splitlines()]
        return got if len(got) >= 4 else None
    got = wait_for(received, timeout=30, what="action events")
    time.sleep(2)
    got = [json.loads(l) for l in actions.read_text().splitlines()]
    summary = sorted((e["event_type"], e["event"].get("category") or e["event"].get("aspectName"), e["event"].get("operation") or e["event"].get("changeType")) for e in got)
    assert summary == [("EntityChangeEvent_v1", "LIFECYCLE", "CREATE"), ("EntityChangeEvent_v1", "LIFECYCLE", "SOFT_DELETE"),
                       ("EntityChangeEvent_v1", "TAG", "ADD"), ("MetadataChangeLogEvent_v1", "globalTags", "UPSERT")]
    assert all(e["meta"]["kafka"]["topic"] in (PE, MCL) for e in got)          # 봉투 meta 에 토픽/파티션/오프셋
    mcl = next(e for e in got if e["event_type"] == "MetadataChangeLogEvent_v1")
    assert mcl["event"]["entityUrn"] == u and json.loads(mcl["event"]["aspect"]["value"])["tags"][0]["tag"] == "urn:li:tag:learn_11"


def test_actions_container_runs_system_actions_only():
    out = subprocess.run(["docker", "exec", "learn-datahub-actions", "sh", "-c", "ls /etc/datahub/actions/system/conf; echo ACTIONS_CONFIG=$ACTIONS_CONFIG"],
                         capture_output=True, text=True, check=True).stdout
    assert "executor.yaml" in out and "doc_propagation_action.yaml" in out and "ACTIONS_CONFIG=\n" in out      # UI 인제스천 executor 등 시스템 액션만, 사용자 액션 없음
    logs = subprocess.run(["docker", "logs", "learn-datahub-actions"], capture_output=True, text=True).stdout + ""
    logs += subprocess.run(["docker", "logs", "learn-datahub-actions"], capture_output=True, text=True).stderr
    assert "No user action configurations found" in logs
