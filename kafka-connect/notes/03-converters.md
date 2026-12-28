# 03. 컨버터와 스키마: JSON, Avro, Apicurio Registry

**한 줄 요약**: 커넥터는 레코드를 Connect 의 내부 표현(`Struct` + `Schema`) 으로 만들고, **컨버터** 가 그걸 바이트로 바꾼다. 워커 기본 `JsonConverter(schemas.enable=true)` 는 레코드마다 스키마를 통째로 붙여 3KB 가 되고, `schemas.enable=false` 는 530B 로 줄지만 `20815` 가 날짜인지 `"fQ=="` 가 decimal 인지 알 수 없게 된다. Avro 컨버터는 스키마를 레지스트리에 한 번 등록하고 레코드엔 ID 만 넣어 190B 로 끝낸다. Debezium 이미지의 Avro 컨버터는 Apicurio 의 것이고, 기본 wire format 이 Confluent 와 같아 confluent-kafka 로도 읽힌다.

## 핵심 개념

### 컨버터는 커넥터 단위로 바꿀 수 있다
- 워커 설정 `key.converter`/`value.converter`(이 스택은 JsonConverter, `schemas.enable=true`) 가 기본이고, 커넥터 설정에 같은 키를 주면 그 커넥터만 바뀐다. 하위 옵션은 `value.converter.<옵션>` (`value.converter.schemas.enable=false`, `value.converter.apicurio.registry.url=...`).
- 같은 행 하나(`items`: int PK, text NOT NULL, date, numeric(8,2)) 의 스냅샷 레코드 크기:

| 컨버터 | key | value | 타입 정보 |
|---|---|---|---|
| JsonConverter `schemas.enable=true` (기본) | 184 B | 3215 B | 레코드 안 `schema` 에 전부 |
| JsonConverter `schemas.enable=false` | 8 B | 531 B | 없음 |
| Apicurio AvroConverter | 6 B | 191 B | 레지스트리에 (레코드엔 ID 4바이트) |

### JSON + 스키마가 담는 것
- `{"schema": {...}, "payload": {...}}`. 스키마는 `type`, `optional`(NOT NULL 열 → `false`), `field`, 그리고 **논리 타입 이름** `name` 과 `parameters`:
  - `date` → `{"type":"int32","name":"io.debezium.time.Date"}`, 값은 epoch 일수 `20815`.
  - `numeric(8,2)`(`decimal.handling.mode=precise` 기본) → `{"type":"bytes","name":"org.apache.kafka.connect.data.Decimal","parameters":{"scale":"2","connect.decimal.precision":"8"}}`, 값은 unscaled 정수 125 의 big-endian 바이트를 base64 한 `"fQ=="`. 소비자가 scale 을 스키마에서 읽어야 1.25 를 복원한다.
- `schemas.enable=false` 면 payload 만 나간다. 값은 그대로(`20815`, `"fQ=="`) 인데 해석할 근거가 사라진다 → 날짜/decimal 이 있는 테이블엔 `decimal.handling.mode=string`/`double`, `time.precision.mode=connect` 같은 커넥터 옵션으로 **값 자체를 읽기 쉽게** 바꾸거나 Avro 를 쓴다.

### Avro + Apicurio Registry
- Debezium 이미지의 컨버터는 `io.apicurio.registry.utils.converter.AvroConverter`. 설정 키는 `apicurio.registry.url`(v3 API 경로 `.../apis/registry/v3`), `apicurio.registry.auto-register=true`(없으면 등록), `apicurio.registry.find-latest`, `apicurio.registry.use-id`(기본 `contentId`), `apicurio.registry.id-handler`(기본 `Default4ByteIdHandler`).
- **기본 wire format 이 Confluent 와 같다**: `0x00` magic byte + 4바이트 ID + Avro 바이너리. Apicurio 헤더(`apicurio.value.globalId` 등) 는 기본으로 붙지 않는다. 그래서 confluent-kafka 의 `SchemaRegistryClient({"url": ".../apis/ccompat/v7"})` + `AvroDeserializer` 가 그대로 읽는다 (ID 는 Apicurio contentId 지만 ccompat 가 Confluent 의 schema id 로 매핑).
- 등록되는 아티팩트(그룹 `default`): `<topic>-key`, `<topic>-value`, 그리고 **참조(reference) 로 분리된** `<topic>.Value`(행 레코드), `io.debezium.connector.postgresql.Source`, `event.block`(transaction 블록). Envelope 스키마의 `before`/`after` 는 인라인 정의가 아니라 `"Value"` 이름 참조고, `GET /ids/contentIds/{id}/references` 가 참조 목록을 준다. Source/event.block 은 커넥터가 달라도 같은 아티팩트를 공유한다.
- Avro 스키마에서의 타입: Connect `Decimal` 은 **진짜 Avro `logicalType: decimal`**(scale 2) 이 돼 fastavro 가 `Decimal("1.25")` 로 복원하지만, Debezium 고유 논리 타입(`io.debezium.time.Date`) 은 `connect.name` 속성으로만 남고 값은 `int`. 소비자가 `connect.name` 을 보고 해석해야 한다.
- Debezium 3 은 모든 레코드에 헤더 `__debezium.context.connectorLogicalName/connectorName/taskId/runId` 를 붙인다 (컨버터와 무관).

## 헷갈렸던 점 / 함정
- Apicurio 아티팩트 삭제는 기본으로 막혀 있다(`405 Artifact deletion operation is not enabled`). compose 에 `APICURIO_REST_DELETION_ARTIFACT_ENABLED=true` 등을 줬다.
- ccompat API 로 받은 `<topic>-value` 스키마는 참조를 인라인하지 않는다. `Value` 레코드의 필드를 보려면 subject `<topic>.Value` 를 따로 읽어야 한다 (`Schema.references` 에 이름이 있다).
- **정리 작업 때 `kafka-topics --list | grep learn_` 가 Connect 내부 토픽 `_learn_connect_*` 까지 잡아 지워 버렸다.** 워커는 "Error writing connector configuration to Kafka" 500 을 내며 스스로 복구하지 못했고, 재시작해야 내부 토픽을 다시 만들었다 (상태는 전부 소실). 내부 토픽 이름은 패턴 삭제에서 반드시 제외한다.

## 오해 → 실제
- **오해**: Apicurio 컨버터 기본은 ID 를 Kafka 헤더에 넣고 페이로드는 생 Avro 라서 confluent-kafka 로 바로 못 읽는다.
  **실제**: Apicurio 3.x 기본은 헤더 없음 + `0x00`+4바이트 contentId 로 Confluent wire format 과 같고, ccompat API 로 confluent-kafka 가 바로 디코딩했다 (`test_avro_converter_writes_confluent_wire_format_and_registers_schemas`, `test_confluent_kafka_can_decode_apicurio_avro_via_ccompat`).
- **오해**: 아티팩트는 `<topic>-key`/`<topic>-value` 둘만 등록된다.
  **실제**: 참조로 쪼개진 `<topic>.Value`, `io.debezium.connector.postgresql.Source`, `event.block` 까지 5개 (`test_avro_converter_writes_confluent_wire_format_and_registers_schemas`).
- **오해**: Avro 로 디코딩한 `price` 는 bytes 그대로다.
  **실제**: Connect Decimal → Avro `logicalType: decimal` 이라 `Decimal("1.25")` 로 복원된다. `created` 는 Debezium 논리 타입이라 int 그대로 (`test_confluent_kafka_can_decode_apicurio_avro_via_ccompat`).
- **오해**: 참조 목록은 등록 순서(`Value`, `Source`, `event.block`) 로 온다. **실제**: 순서가 보장되지 않는다 (정렬해 비교).
- 나머지(스키마 JSON 의 논리 타입 이름/parameters, 20815/"fQ==", schemaless 가 1/3 이하, Avro 가 가장 작음, 키 스키마 이름 `.Key`) 는 예측대로.

## 대응 테스트
- [tests/test_03_converters.py](../tests/test_03_converters.py)

## 참고
- Connect 컨버터/`schemas.enable`: https://kafka.apache.org/documentation/#connectconfigs_key.converter , 커넥터 단위 컨버터 오버라이드: https://kafka.apache.org/documentation/#connect_running
- Debezium Avro 직렬화(Apicurio/Confluent): https://debezium.io/documentation/reference/3.8/configuration/avro.html
- Apicurio Registry 3 Kafka serde/컨버터 설정: https://www.apicur.io/registry/docs/apicurio-registry/3.0.x/getting-started/assembly-configuring-kafka-client-serdes.html , Confluent 호환 API: https://www.apicur.io/registry/docs/apicurio-registry/3.0.x/getting-started/assembly-registry-reference.html
- Debezium 데이터 타입 매핑(PostgreSQL): https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-data-types
- confluent-kafka Schema Registry 클라이언트: https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#module-confluent_kafka.schema_registry
