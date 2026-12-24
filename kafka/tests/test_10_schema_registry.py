"""notes/10-schema-registry.md 의 증거. Avro + Schema Registry: 메시지엔 스키마 id 만 실리고, 호환성 규칙이 깨지는 스키마 변경을 등록 단계에서 막는다."""
import json
import struct

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.schema_registry import Schema, SchemaRegistryError
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from conftest import consumer_conf, producer_conf

V1 = json.dumps({"type": "record", "name": "User", "namespace": "learn", "fields": [
    {"name": "name", "type": "string"}, {"name": "age", "type": "int"}]})
V2_ADD_WITH_DEFAULT = json.dumps({"type": "record", "name": "User", "namespace": "learn", "fields": [
    {"name": "name", "type": "string"}, {"name": "age", "type": "int"}, {"name": "email", "type": "string", "default": ""}]})
V2_ADD_NO_DEFAULT = json.dumps({"type": "record", "name": "User", "namespace": "learn", "fields": [
    {"name": "name", "type": "string"}, {"name": "age", "type": "int"}, {"name": "email", "type": "string"}]})
V2_REMOVE_FIELD = json.dumps({"type": "record", "name": "User", "namespace": "learn", "fields": [
    {"name": "name", "type": "string"}]})
V2_CHANGE_TYPE = json.dumps({"type": "record", "name": "User", "namespace": "learn", "fields": [
    {"name": "name", "type": "string"}, {"name": "age", "type": "string"}]})


def ctx(topic):
    return SerializationContext(topic, MessageField.VALUE)


def produce_avro(sr, topic, schema_str, records):
    ser = AvroSerializer(sr, schema_str)
    p = Producer(producer_conf())
    for r in records:
        p.produce(topic, value=ser(r, ctx(topic)))
    assert p.flush(10) == 0


def read_raw(topic, n):
    c = Consumer(consumer_conf())
    c.assign([TopicPartition(topic, 0, 0)])
    msgs = c.consume(n, timeout=10)
    c.close()
    return [m.value() for m in msgs]


def test_wire_format_is_magic_byte_plus_schema_id(schema_registry, topic):
    name = topic()
    produce_avro(schema_registry, name, V1, [{"name": "kim", "age": 30}])
    raw = read_raw(name, 1)[0]
    magic, schema_id = struct.unpack(">bI", raw[:5])
    assert magic == 0                                                     # Confluent wire format: 0x00 + 스키마 id(4바이트 big-endian) + Avro 바이너리
    registered = schema_registry.get_latest_version(f"{name}-value")      # 자동 등록된 subject = <토픽>-value
    assert registered.schema_id == schema_id
    assert json.loads(registered.schema.schema_str)["name"] == "User"
    assert len(raw) == 5 + (1 + 3) + 1                                    # "kim"(길이 1바이트 + 3) + 30(zigzag varint 1바이트): 필드 이름은 안 실린다

    as_json = json.dumps({"name": "kim", "age": 30}).encode()
    assert len(raw) < len(as_json)                                        # 같은 레코드를 JSON 으로 보내면 26바이트


def test_backward_compatibility_rules(schema_registry, topic):
    name = topic()
    subject = f"{name}-value"
    produce_avro(schema_registry, name, V1, [{"name": "kim", "age": 30}])
    assert schema_registry.get_compatibility() == "BACKWARD"             # 전역 기본값. subject 별 설정은 따로 안 하면 404
    with pytest.raises(SchemaRegistryError) as e:
        schema_registry.get_compatibility(subject)
    assert e.value.http_status_code == 404

    def try_register(schema_str):
        try:
            return schema_registry.register_schema(subject, Schema(schema_str, "AVRO")), None
        except SchemaRegistryError as e:
            return None, e

    assert try_register(V2_ADD_WITH_DEFAULT)[1] is None                   # 기본값 있는 필드 추가: 새 reader 가 옛 데이터를 읽을 수 있다 → OK
    assert try_register(V2_REMOVE_FIELD)[1] is None                       # 필드 삭제: 새 reader 는 그 필드를 안 읽으니 OK
    _, err = try_register(V2_ADD_NO_DEFAULT)
    assert err is not None and err.http_status_code == 409               # 기본값 없는 필드 추가: 옛 데이터에 값이 없다 → 거부 (409 Conflict)
    assert "READER_FIELD_MISSING_DEFAULT_VALUE" in str(err)
    _, err = try_register(V2_CHANGE_TYPE)
    assert err is not None and err.http_status_code == 409               # int → string 타입 변경: 거부
    assert [v for v in schema_registry.get_versions(subject)] == [1, 2, 3]   # 거부된 건 버전을 안 먹는다


def test_old_and_new_readers_coexist(schema_registry, topic):
    name = topic()
    produce_avro(schema_registry, name, V1, [{"name": "old", "age": 1}])                               # writer v1
    produce_avro(schema_registry, name, V2_ADD_WITH_DEFAULT, [{"name": "new", "age": 2, "email": "n@x"}])   # writer v2
    raw = read_raw(name, 2)
    assert struct.unpack(">I", raw[0][1:5])[0] != struct.unpack(">I", raw[1][1:5])[0]   # 메시지마다 자기 writer 스키마 id

    new_reader = AvroDeserializer(schema_registry, V2_ADD_WITH_DEFAULT)   # reader 스키마 v2
    assert [new_reader(r, ctx(name)) for r in raw] == [
        {"name": "old", "age": 1, "email": ""},                           # v1 데이터의 빠진 email 은 default 로 채워진다
        {"name": "new", "age": 2, "email": "n@x"}]
    old_reader = AvroDeserializer(schema_registry, V1)                    # 아직 배포 안 된 옛 consumer
    assert [old_reader(r, ctx(name)) for r in raw] == [
        {"name": "old", "age": 1}, {"name": "new", "age": 2}]             # v2 데이터의 email 은 그냥 무시된다 (writer 스키마는 id 로 가져온다)
    auto_reader = AvroDeserializer(schema_registry)                       # reader 스키마 없이: 각 메시지의 writer 스키마로 해석
    assert auto_reader(raw[1], ctx(name)) == {"name": "new", "age": 2, "email": "n@x"}


def test_serializer_validates_records_locally(schema_registry, topic):
    name = topic()
    ser = AvroSerializer(schema_registry, V1)
    with pytest.raises(ValueError):
        ser({"name": "kim"}, ctx(name))                                   # age 가 없다: 브로커에 가기 전에 터진다
    with pytest.raises(TypeError):
        ser({"name": "kim", "age": "thirty"}, ctx(name))                  # 타입 불일치 (fastavro 는 TypeError)


def test_plain_json_has_no_guard_rails(topic):
    name = topic()
    p = Producer(producer_conf())
    p.produce(name, value=json.dumps({"name": "kim", "age": 30}))
    p.produce(name, value=json.dumps({"name": "lee"}))                    # 누군가 age 를 빼고 배포했다: 아무도 안 막는다
    p.flush(10)
    records = [json.loads(v) for v in read_raw(name, 2)]
    with pytest.raises(KeyError):
        [r["age"] for r in records]                                       # consumer 가 런타임에 터진다
