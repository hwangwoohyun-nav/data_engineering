# 06. 데이터 타입과 스키마 변경

**한 줄 요약**: Debezium 은 PG 타입을 Connect 스키마(`int16/int32/int64/float/double/boolean/string/bytes/array`) 에 **논리 타입 이름**(`io.debezium.time.*`, `io.debezium.data.*`, `org.apache.kafka.connect.data.Decimal`) 을 붙여 매핑한다. `numeric` 은 기본 base64 바이트(`decimal.handling.mode=precise`), 시간은 µs 정수(`time.precision.mode=adaptive`), `timestamptz` 만 UTC ISO 문자열. UPDATE/DELETE 의 `before` 는 `REPLICA IDENTITY FULL` 이어야 차고, 안 바뀐 TOAST 열은 `__debezium_unavailable_value` 로 온다(FULL 이면 old tuple 에서 채움). 열 추가/삭제는 **다음 이벤트의 스키마** 에 바로 반영되지만 PG 커넥터엔 스키마 변경 토픽이 없다.

## 핵심 개념

### 기본 매핑 (`decimal.handling.mode=precise`, `time.precision.mode=adaptive`)
| PG | Connect 타입 | 논리 이름 | 값 예 |
|---|---|---|---|
| smallint / int / bigint | int16 / int32 / int64 | | `7`, `9000000000` |
| boolean | boolean | | |
| real / double precision | **float / double** (JSON 스키마 표기; Connect 의 FLOAT32/FLOAT64) | | `1.5` |
| numeric(12,4) | bytes | `org.apache.kafka.connect.data.Decimal` `{scale:"4", connect.decimal.precision:"12"}` | `1234.5678` → unscaled 12345678 의 big-endian 바이트 base64 |
| text / varchar | string | | |
| date | int32 | `io.debezium.time.Date` | epoch 일수 20815 |
| time | int64 | `io.debezium.time.MicroTime` | 자정부터 µs |
| timestamp (TZ 없음) | int64 | `io.debezium.time.MicroTimestamp` | **UTC 로 간주** 한 epoch µs |
| timestamptz | string | `io.debezium.time.ZonedTimestamp` | `"2026-12-28T04:45:30.123456Z"` (+09 입력이 UTC 로 정규화) |
| json / jsonb | string | `io.debezium.data.Json` | `"{\"a\": 1}"` (문자열!) |
| uuid | string | `io.debezium.data.Uuid` | |
| int[] / text[] | array(items int32 / string) | | `[1,2,3]` |
| bytea | bytes | | base64 |
| enum | string | `io.debezium.data.Enum` `{allowed:"sad,ok,happy"}` | `"happy"` |
| NULL 허용 열 | `optional: true` | | `null` |

### 모드 바꾸기
- `decimal.handling.mode=double` → `double` 1234.5678 (읽기 쉽지만 부동소수점 오차), `string` → `"1234.5678"` (정확하고 읽기 쉬움, 02장).
- `time.precision.mode=connect` → Kafka Connect 내장 논리 타입 `org.apache.kafka.connect.data.Date/Time/Timestamp` 로, **밀리초 정밀도로 잘린다**(`13:45:30.123456` → `49530123` ms). `timestamptz` 는 모드와 무관하게 `ZonedTimestamp` 문자열. `isostring` 모드도 있다(3.x).

### REPLICA IDENTITY 와 before
- `DEFAULT`(`relreplident = 'd'`): UPDATE 의 `before = null`, DELETE 의 `before` 는 키만 값(02장). `ALTER TABLE ... REPLICA IDENTITY FULL` 뒤엔 UPDATE/DELETE 모두 `before` 가 변경 전 행 전체다. 대가는 WAL 크기(postgres 12장: 1.5배). before 가 필요한 소비자(감사, 변경 열 계산, JDBC sink 의 키 변경 추적) 가 있으면 FULL.

### TOAST
- 약 2KB 를 넘는 값은 TOAST 테이블에 따로 저장되고, **그 열을 안 바꾼 UPDATE 의 WAL 에는 그 값이 없다**. Debezium 은 `after.big = "__debezium_unavailable_value"`(`unavailable.value.placeholder` 로 변경 가능) 를 넣는다. 소비자(특히 upsert 하는 sink) 가 이 문자열을 진짜 값으로 쓰면 데이터가 깨진다 — **Debezium JDBC sink 도 그대로 써 버린다** (09장에서 확인) → placeholder 면 기존 값을 유지하도록 소비자가 처리하거나 `REPLICA IDENTITY FULL` 로 old tuple 에서 채운다. FULL 이면 `before.big` 도 `after.big` 도 실제 값이었다. 스냅샷은 SELECT 라 항상 전체 값.

### 열 추가/삭제
- `ALTER TABLE ADD COLUMN b int DEFAULT 7` 뒤 첫 이벤트부터 스키마에 `b`(`default: 7` 포함) 가 있고, `DROP COLUMN a` 뒤엔 빠진다. pgoutput 이 `Relation` 메시지로 열 목록을 다시 보내므로 재시작 없이 따라간다. 컨버터가 Avro 면 레지스트리에 새 버전이 등록된다 (호환성 규칙에 걸릴 수 있다).
- **PG 커넥터엔 스키마 변경 토픽(`<topic.prefix>`) 이 없다.** `include.schema.changes`/`schema.history.internal.*` 설정 자체가 없다. PG 의 WAL 엔 DDL 문장이 없고, 테이블 구조는 매 Relation 메시지로 오므로 히스토리를 저장할 필요가 없기 때문. MySQL 은 binlog 의 DDL 을 schema history 토픽과 `<prefix>` 토픽에 남긴다 (08장).

### 열 가리기
`column.exclude.list=<schema>.<table>.ssn`(이벤트에서 제거), `column.mask.with.8.chars=...email`(`********`), `column.truncate.to.5.chars=...bio`(`"a lon"`), `column.mask.hash.v2.SHA-256.with.salt.x=...`(해시). 키 열엔 쓰지 않는다. PK 없는 테이블의 키는 `null` 이라 파티션이 임의로 정해진다 → `message.key.columns=<schema>.<table>:col1,col2` 로 키를 지정한다.

## 헷갈렸던 점 / 함정
- JSON 스키마의 타입 이름은 `float`/`double` 이지 `float32`/`float64` 가 아니다 (Connect Java 의 `Schema.Type.FLOAT32` 와 다르게 직렬화된다).
- `timestamp`(TZ 없음) 를 UTC 로 간주하므로 세션 타임존이 KST 인 애플리케이션이 넣은 값은 9시간 틀어져 보인다. 원천을 `timestamptz` 로 두는 게 안전.
- `json`/`jsonb` 는 문자열이다. 소비자가 다시 파싱해야 하고, JDBC sink 도 문자열 열로 만든다.

## 오해 → 실제
- **오해**: real/double 의 JSON 스키마 타입은 `float32`/`float64`. **실제**: `float`/`double` (`test_default_type_mapping_precise_decimal_and_adaptive_time`).
- **오해**: PG 커넥터도 `<topic.prefix>` 스키마 변경 토픽에 `tableChanges`(ALTER, ddl null) 를 낸다. **실제**: 토픽도 설정도 없다. 스키마 변경은 데이터 이벤트의 스키마로만 알 수 있다 (`test_add_and_drop_column_show_up_in_next_event_but_no_schema_change_topic`).
- 나머지(Decimal 바이트/scale, Date 일수, MicroTime/MicroTimestamp µs, ZonedTimestamp UTC 문자열, Json/Uuid/Enum/배열/bytea, double/connect 모드의 ms 절삭, FULL 의 before, TOAST placeholder 와 FULL 채움, ADD/DROP COLUMN 즉시 반영·default, exclude/mask/truncate, PK 없는 키 null) 는 예측대로.

## 대응 테스트
- [tests/test_06_types_schema_changes.py](../tests/test_06_types_schema_changes.py)

## 참고
- PG 커넥터 데이터 타입 매핑(기본/시간/decimal/TOAST): https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-data-types , https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-temporal-types , https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-decimal-types , https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-toasted-values
- REPLICA IDENTITY 와 before: https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-replica-identity
- 열 제외/마스킹/절단, `message.key.columns`, `unavailable.value.placeholder`: https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-connector-properties
- PostgreSQL TOAST: https://www.postgresql.org/docs/19/storage-toast.html (postgres 주제 [01장](../../postgres/notes/01-storage.md))
