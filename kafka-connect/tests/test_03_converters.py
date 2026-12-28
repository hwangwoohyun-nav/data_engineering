"""notes/03-converters.md 의 증거. 같은 행 하나를 (1) JSON+스키마 (2) 스키마 없는 JSON (3) Avro(Apicurio) 세 컨버터로 내보내 비교한다.

모듈 공용: items 테이블 1행, 커넥터 3개 (prefix/slot/publication 을 접미어로 구분).
"""
import base64
import datetime
import json

import pytest
import requests
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from conftest import APICURIO, APICURIO_INTERNAL, consume, pg_connector

AVRO = "io.apicurio.registry.utils.converter.AvroConverter"
JSON = "org.apache.kafka.connect.json.JsonConverter"
DAYS = (datetime.date(2026, 12, 28) - datetime.date(1970, 1, 1)).days


@pytest.fixture(scope="module")
def items(pg):
    pg.q(f"CREATE TABLE {pg.table('items')} (id int PRIMARY KEY, name text NOT NULL, created date, price numeric(8,2))")
    pg.q(f"INSERT INTO {pg.table('items')} VALUES (1, 'pen', '2026-12-28', 1.25)")
    return pg.table("items")


def _conf(pg, suffix, **extra):
    tag = f"{pg.schema}_{suffix}"
    return pg_connector(pg, tables=["items"], prefix=tag, slot=tag, publication=f"pub_{tag}", **extra)


@pytest.fixture(scope="module")
def recs(connectors, pg, items):
    """세 커넥터를 만들고 각 토픽의 스냅샷 레코드(Message) 하나씩."""
    connectors.create(_conf(pg, "json"))                                                     # 워커 기본: JsonConverter + schemas.enable=true
    connectors.create(_conf(pg, "bare", **{
        "key.converter": JSON, "key.converter.schemas.enable": "false",
        "value.converter": JSON, "value.converter.schemas.enable": "false"}))                  # 커넥터 단위 오버라이드
    avro = {f"{side}.converter{k}": v for side in ("key", "value") for k, v in {
        "": AVRO,
        ".apicurio.registry.url": APICURIO_INTERNAL + "/apis/registry/v3",
        ".apicurio.registry.auto-register": "true"}.items()}
    connectors.create(_conf(pg, "avro", **avro))
    out = {}
    for suffix in ("json", "bare", "avro"):
        out[suffix] = consume(f"{pg.schema}_{suffix}.{pg.schema}.items", 1, messages=True)[0]
    return out


def test_json_with_schema_wraps_payload_and_names_logical_types(recs):
    m = recs["json"]
    key, value = json.loads(m.key()), json.loads(m.value())
    assert set(key) == {"schema", "payload"} and key["payload"] == {"id": 1}
    assert key["schema"]["name"].endswith(".items.Key")
    after_schema = next(f for f in value["schema"]["fields"] if f["field"] == "after")
    fields = {f["field"]: f for f in after_schema["fields"]}
    assert fields["id"] == {"type": "int32", "optional": False, "field": "id"}
    assert fields["name"]["type"] == "string" and fields["name"]["optional"] is False     # NOT NULL → optional false
    assert (fields["created"]["type"], fields["created"]["name"]) == ("int32", "io.debezium.time.Date")          # 논리 타입 이름이 스키마에 실린다
    assert (fields["price"]["type"], fields["price"]["name"]) == ("bytes", "org.apache.kafka.connect.data.Decimal")
    assert fields["price"]["parameters"] == {"scale": "2", "connect.decimal.precision": "8"}
    after = value["payload"]["after"]
    assert after["created"] == DAYS                                                        # 값 자체는 epoch 일수
    assert base64.b64decode(after["price"]) == (125).to_bytes(1, "big")                   # unscaled 125 (= 1.25 × 10^2) 의 base64 "fQ=="


def test_schemaless_json_is_just_the_payload_and_loses_types(recs):
    m = recs["bare"]
    key, value = json.loads(m.key()), json.loads(m.value())
    assert key == {"id": 1}                                                                 # 감싸는 것 없음
    assert set(value) >= {"before", "after", "source", "op", "ts_ms"}
    assert value["after"]["created"] == DAYS and value["after"]["price"] == "fQ=="          # 20815 가 날짜인지, "fQ==" 가 decimal 인지 알 길이 없다
    assert len(m.value()) < len(recs["json"].value()) / 3                                   # 스키마가 레코드마다 붙으면 3배 이상 커진다


def test_avro_converter_writes_confluent_wire_format_and_registers_schemas(recs, pg):
    m = recs["avro"]
    topic = f"{pg.schema}_avro.{pg.schema}.items"
    assert not [h for h, _ in m.headers() if h.startswith("apicurio")]                      # Apicurio 3 기본: ID 는 헤더가 아니라 페이로드에
    assert {h for h, _ in m.headers()} == {"__debezium.context.connectorLogicalName", "__debezium.context.taskId",
                                             "__debezium.context.connectorName", "__debezium.context.runId"}   # Debezium 3 이 모든 레코드에 붙이는 헤더
    assert m.key()[0] == 0 and m.value()[0] == 0                                           # magic byte 0 + 4바이트 ID = Confluent wire format
    key_id, value_id = int.from_bytes(m.key()[1:5], "big"), int.from_bytes(m.value()[1:5], "big")
    assert key_id != value_id

    arts = requests.get(APICURIO + "/apis/registry/v3/search/artifacts", params={"limit": 100}, timeout=10).json()["artifacts"]
    ids = {a["artifactId"] for a in arts if pg.schema in a["artifactId"]}
    assert ids == {f"{topic}-key", f"{topic}-value", f"{topic}.Value"}                        # TopicRecordNameStrategy 식 artifact + 참조된 하위 스키마
    shared = {a["artifactId"] for a in arts} - ids
    assert {"io.debezium.connector.postgresql.Source", "event.block"} <= shared               # source/transaction 블록 스키마는 커넥터 간 공유 (dereference 안 함)
    by_id = requests.get(APICURIO + f"/apis/registry/v3/ids/contentIds/{value_id}", timeout=10).json()
    assert by_id["name"] == "Envelope" and by_id["namespace"] == f"{pg.schema}_avro.{pg.schema}.items"
    assert sorted(r["name"] for r in requests.get(APICURIO + f"/apis/registry/v3/ids/contentIds/{value_id}/references", timeout=10).json()) \
        == sorted([f"{topic}.Value", "io.debezium.connector.postgresql.Source", "event.block"])   # 참조 순서는 보장되지 않는다


def test_confluent_kafka_can_decode_apicurio_avro_via_ccompat(recs, pg):
    m = recs["avro"]
    topic = f"{pg.schema}_avro.{pg.schema}.items"
    sr = SchemaRegistryClient({"url": APICURIO + "/apis/ccompat/v7"})                        # Confluent 호환 API
    assert f"{topic}-value" in sr.get_subjects()
    de = AvroDeserializer(sr)
    value = de(m.value(), SerializationContext(topic, MessageField.VALUE))
    key = de(m.key(), SerializationContext(topic, MessageField.KEY))
    assert key == {"id": 1} and value["op"] == "r"
    from decimal import Decimal
    assert value["after"] == {"id": 1, "name": "pen", "created": DAYS, "price": Decimal("1.25")}   # Decimal 은 Avro logicalType decimal 로 복원, Date 는 그냥 int
    latest = sr.get_latest_version(f"{topic}-value")
    schema = json.loads(latest.schema.schema_str)
    before, after = (next(f for f in schema["fields"] if f["name"] == n)["type"] for n in ("before", "after"))
    assert before[1] == "Value" and after[1] == "Value"                                         # 행 레코드 타입은 인라인이 아니라 이름 참조 (같은 namespace 라 짧은 이름)
    assert {r.name for r in latest.schema.references} >= {f"{topic}.Value", "io.debezium.connector.postgresql.Source"}   # 참조는 별도 subject 로 등록돼 있다
    value_schema = json.loads(sr.get_latest_version(f"{topic}.Value").schema.schema_str)
    fields = {f["name"]: f["type"][1] for f in value_schema["fields"] if isinstance(f["type"], list)}
    assert fields["created"]["connect.name"] == "io.debezium.time.Date" and "logicalType" not in fields["created"]   # Debezium 논리 타입은 connect.name 으로만
    assert fields["price"]["logicalType"] == "decimal" and fields["price"]["scale"] == 2        # Connect Decimal 은 진짜 Avro logicalType decimal 이 된다


def test_sizes_avro_lt_bare_json_lt_json_with_schema(recs):
    sizes = {k: len(m.value()) for k, m in recs.items()}
    assert sizes["avro"] < sizes["bare"] < sizes["json"]
    assert sizes["json"] > 5 * sizes["avro"]
