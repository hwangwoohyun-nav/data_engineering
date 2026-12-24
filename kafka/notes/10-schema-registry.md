# 10. 직렬화와 Schema Registry

**한 줄 요약**: Kafka 는 bytes 만 나른다. Avro + Schema Registry 를 쓰면 메시지에 **스키마 id 4바이트** 만 실리고 스키마 본문은 레지스트리(`_schemas` 토픽)에 한 번만 저장되며, **호환성 규칙을 어기는 스키마는 등록 단계(HTTP 409)에서 막힌다**. 옛 consumer 와 새 consumer 가 같은 토픽을 동시에 읽어도 각자 자기 스키마로 해석할 수 있다.

## 핵심 개념
- **wire format**: `0x00` (magic) + 스키마 id (4바이트 big-endian) + Avro 바이너리. `{"name":"kim","age":30}` 이 10바이트 (JSON 26바이트). 필드 이름은 안 실린다. 다른 직렬화(Protobuf/JSON Schema)도 같은 앞 5바이트 규칙.
- **subject**: 기본 전략은 `<토픽>-value` / `<토픽>-key`. `AvroSerializer(sr_client, schema_str)` 는 첫 produce 때 자동 등록(`auto.register.schemas=True`). 운영에선 CI 가 등록하고 producer 는 `auto.register.schemas=False` 로 두는 편이 안전.
- **호환성 (기본 BACKWARD = 새 스키마로 옛 데이터를 읽을 수 있어야)**: 기본값 있는 필드 추가 ✅, 필드 삭제 ✅, 기본값 없는 필드 추가 ❌(`READER_FIELD_MISSING_DEFAULT_VALUE`), 타입 변경(int→string) ❌. 거부된 스키마는 버전 번호를 먹지 않는다. FORWARD 는 반대 방향(옛 reader 가 새 데이터), FULL 은 양쪽, `*_TRANSITIVE` 는 모든 과거 버전과.
- **reader/writer 스키마 분리**: 메시지엔 writer 스키마 id 가 있고, `AvroDeserializer(sr, reader_schema)` 는 그 둘을 Avro schema resolution 으로 맞춘다. v2 reader 가 v1 데이터를 읽으면 빠진 필드는 default, v1 reader 가 v2 데이터를 읽으면 모르는 필드는 무시. reader 스키마를 안 주면 writer 스키마 그대로.
- **로컬 검증**: `AvroSerializer` 는 레코드를 스키마와 대조해 produce 전에 터뜨린다. 필드 누락 → `ValueError`, 타입 불일치 → `TypeError` (fastavro).
- **JSON 그대로** 쓰면: 필드를 빼고 배포해도 아무도 안 막고 consumer 가 런타임 `KeyError`. 스키마는 "producer 와 consumer 사이의 계약을 코드 밖에 두는 것".

## 실습 순서
```bash
cd kafka && docker compose up -d --wait          # schema-registry 서비스 포함
uv run pytest tests/test_10_schema_registry.py -v
curl -s http://127.0.0.1:18081/subjects
curl -s http://127.0.0.1:18081/subjects/<토픽>-value/versions/latest | python3 -m json.tool
curl -s http://127.0.0.1:18081/config            # {"compatibilityLevel":"BACKWARD"}
curl -s -X PUT -H 'Content-Type: application/json' -d '{"compatibility":"FULL"}' http://127.0.0.1:18081/config/<subject>
```

## 헷갈렸던 점 / 함정
- `get_compatibility(subject)` 는 subject 별 설정이 없으면 404 (`40408`). 전역 기본값은 인자 없이 `get_compatibility()`.
- BACKWARD 에서 "필드 삭제가 OK" 가 직관에 반할 수 있다. 기준은 **새 reader 가 옛 데이터를 읽을 수 있나** 다. 옛 consumer 가 새 데이터를 읽어야 하는 롤링 배포라면 FORWARD/FULL 이 맞는 규칙이다.
- `cp-schema-registry` 이미지에는 curl 이 없다. healthcheck 는 bash 의 `/dev/tcp` 로 HTTP 200 을 확인했다.
- `confluent-kafka[avro,json]` extras 가 필요하다 (fastavro, jsonschema, httpx 등). 기본 설치엔 Schema Registry 클라이언트가 안 들어온다.
- Schema Registry 는 Confluent Community License 다. 완전 오픈소스가 필요하면 Apicurio (`/apis/ccompat/v7` 로 같은 API 제공).

## 오해 → 실제 (테스트로 확인)
- **오해**: fastavro 는 검증 실패를 전부 `ValueError` 로 낸다.
  **실제**: 필드 누락은 `ValueError`, 타입 불일치는 `TypeError`. (`test_serializer_validates_records_locally`)
- 맞은 예측: wire format(0x00 + id), BACKWARD 규칙 4가지, v1/v2 reader 공존, JSON 은 런타임에 터짐.

## 스스로 답해볼 질문
1. `age` 를 int 에서 long 으로 바꿔야 한다. BACKWARD 에서 되나? 안 되면 어떻게 옮기나?
2. 같은 토픽에 두 종류 이벤트(주문 생성/취소)를 넣고 싶다. subject 전략을 어떻게 바꾸나? (`RecordNameStrategy`)
3. Schema Registry 가 죽으면 producer/consumer 는 바로 멈추나? (캐시)

## 대응 테스트
- [tests/test_10_schema_registry.py](../tests/test_10_schema_registry.py)

## 참고
- Schema Registry 개요와 wire format: https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format
- 호환성 규칙: https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html
- confluent-kafka Schema Registry 클라이언트/AvroSerializer: https://docs.confluent.io/kafka-clients/python/current/api.html#module-confluent_kafka.schema_registry
- Avro schema resolution: https://avro.apache.org/docs/1.12.0/specification/#schema-resolution
