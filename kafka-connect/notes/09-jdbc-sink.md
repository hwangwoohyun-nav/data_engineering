# 09. JDBC Sink: PG → Kafka → PG 복제

**한 줄 요약**: Debezium JDBC sink 커넥터는 Debezium 엔벨로프를 그대로 이해해(unwrap 불필요) `after` 를 upsert 하고 `d`/tombstone 을 DELETE 로 바꾼다. 테이블은 Connect 스키마로 만들고(`schema.evolution=basic`: 열 추가·default 는 따라가지만 삭제는 안 함), 키는 레코드 키(`primary.key.mode=record_key`) 다. 싱크 태스크는 **일반 소비자 그룹 `connect-<커넥터 이름>`** 이라 같은 이름으로 다시 만들면 이어 가고, 새 이름이면 처음부터 재생하는데 upsert/delete 가 멱등이라 결과가 같다. **TOAST placeholder 는 그대로 써 버리므로** 원천을 `REPLICA IDENTITY FULL` 로.

## 핵심 개념

### 설정
```
connector.class=io.debezium.connector.jdbc.JdbcSinkConnector
topics=<prefix>.<schema>.customers
connection.url=jdbc:postgresql://sink:5432/sinkdb   connection.username / connection.password
insert.mode=upsert            # insert | update | upsert (PG 는 INSERT ... ON CONFLICT DO UPDATE)
delete.enabled=true           # d 이벤트/tombstone → DELETE (primary.key.mode 가 record_key 여야 함)
primary.key.mode=record_key   # none | kafka(토픽/파티션/오프셋 열) | record_key | record_value(+primary.key.fields)
schema.evolution=basic        # none | basic (테이블 생성 + 열 추가)
collection.name.format=<sink schema>.${source.table}   # 기본 ${topic}; ${source.<필드>} 로 원천 메타데이터 사용
```
Debezium 엔벨로프(`before/after/op/source`) 를 알기 때문에 `ExtractNewRecordState` 를 끼울 필요가 없다(끼워도 된다: 평평한 레코드도 받는다). 다른 JDBC sink(Confluent) 는 엔벨로프를 모르므로 unwrap 필수.

### 타입/DDL
Connect 스키마 → PG DDL: `int32 → integer`, `string → text`, `optional false → NOT NULL`, `io.debezium.time.Date → date`, `float64 → double precision`(원천 numeric 을 `decimal.handling.mode=double` 로 보냈기 때문; precise 면 `numeric`), 키 열 → `PRIMARY KEY`. 원천의 열 **default 도** `ALTER TABLE ... ADD COLUMN tier text DEFAULT 'free'` 로 따라와서 기존 행이 `'free'` 로 채워진다.

### 스키마 진화 (`basic`)
- 새 열이 있는 첫 레코드에서 `ALTER TABLE ADD COLUMN`. 타입 변경·열 삭제·NOT NULL 변경은 하지 않는다 → 원천에서 `DROP COLUMN joined` 해도 싱크엔 열과 값이 남는다(이후 레코드엔 그 필드가 없으니 새 행은 NULL).
- `none` 이면 테이블이 미리 있어야 하고 스키마가 어긋나면 실패.

### 소비자 그룹과 재생
- 싱크 태스크의 그룹 ID 는 `connect-<커넥터 이름>`(워커의 `consumer.override.group.id` 로 바꿀 수 있음). 커밋 오프셋은 Kafka 의 `__consumer_offsets` 라 **커넥터를 지워도 남는다**: 같은 이름으로 다시 만들면 이어 가고(손댄 싱크 행 `tampered` 가 그대로), 다른 이름이면 그룹이 새로 생겨 토픽 처음부터 재생한다. 재생은 upsert/DELETE 로 멱등이라 싱크가 원천 상태로 돌아온다(스냅샷 `r` → `u` → `d`).
- 재생을 원하면 커넥터를 STOPPED 로 두고 `kafka-consumer-groups --reset-offsets` 또는 Connect 의 sink 오프셋 API(`PATCH /connectors/{n}/offsets`, 05장과 같은 API 가 싱크에선 `{"partition": {"kafka_topic", "kafka_partition"}, "offset": {"kafka_offset"}}`) 를 쓴다.
- lag = 파티션 끝 오프셋 − 그룹 커밋 오프셋. 싱크를 pause 하면 커밋이 멈추고 원천 변경만큼 lag 이 자라며, resume 하면 따라잡아 0 이 된다. 모니터링은 이 lag 과 소스 쪽 `MilliSecondsBehindSource`(12장).

### TOAST placeholder
06장의 `__debezium_unavailable_value` 는 **JDBC sink 가 그대로 upsert 한다** → 싱크의 큰 열 값이 placeholder 문자열로 덮인다. 방어는 원천 `REPLICA IDENTITY FULL`(old tuple 에서 채워 진짜 값이 오고, 다음 UPDATE 때 싱크도 복구됐다) 이다. 그 외엔 SMT 로 placeholder 필드를 제거해 upsert 에서 빼는 방법이 있다.

### PK 없는 테이블
`record_key` 모드에선 키가 null 이라 태스크 FAILED. `insert.mode=insert` + `primary.key.mode=none` + `delete.enabled=false` 면 append-only 로 들어간다(중복/삭제 반영 불가). 또는 원천에 `message.key.columns` 로 키를 만든다.

## 헷갈렸던 점 / 함정
- `delete.enabled=true` 는 `primary.key.mode=record_key` 가 전제다(`none`/`kafka` 와 조합하면 validate 오류).
- 싱크 하나가 여러 토픽을 받을 수 있다(`topics` 콤마 또는 `topics.regex`). 테이블 이름은 `collection.name.format` 으로 토픽마다 정해진다.
- 소비자 그룹이 커넥터 삭제 뒤에도 남으니 테스트 격리는 커넥터 이름(uuid) 로 한다. 세션 중 `consume()` 이 만든 1회용 그룹도 쌓이므로 conftest 가 끝에 지운다.
- Decimal 을 `precise`(bytes) 로 보내면 싱크가 `numeric` 으로 정확히 복원하지만 JSON 으로 읽는 사람에겐 base64 다. 복제 전용이면 precise, 여러 소비자가 있으면 string/double 을 택한다.

## 오해 → 실제
- **오해**: 커넥터를 지우고 같은 이름으로 다시 만들면 토픽 처음부터 재생한다. **실제**: 그룹 `connect-<이름>` 의 커밋 오프셋이 남아 **이어 간다**. 재생은 새 이름(새 그룹) 또는 오프셋 리셋 (`test_same_name_resumes_from_group_offset_and_new_name_replays_idempotently`).
- **오해**: 원천의 `ADD COLUMN ... DEFAULT 'free'` 는 싱크의 기존 행엔 NULL 로 남는다. **실제**: 스키마의 default 가 DDL 로 따라와 기존 행도 `'free'` (`test_schema_evolution_basic_adds_columns_but_never_drops`).
- **오해**: JDBC sink 는 TOAST placeholder 를 알아보고 기존 값을 지킨다. **실제**: placeholder 문자열을 그대로 써 버린다. FULL 로 막는다 (`test_toast_placeholder_overwrites_sink_unless_identity_full_and_no_pk_table_cannot_upsert`). 06장 노트의 해당 문장을 정정했다.
- 나머지(테이블 자동 생성·타입·PK, u/d 전파, 그룹 이름과 lag, 열 삭제 미전파, PK 없는 테이블 FAILED → insert/none) 는 예측대로.

## 대응 테스트
- [tests/test_09_jdbc_sink.py](../tests/test_09_jdbc_sink.py)

## 참고
- Debezium JDBC sink: https://debezium.io/documentation/reference/3.8/connectors/jdbc.html (insert.mode/primary.key.mode/delete.enabled/schema.evolution/collection.name.format: https://debezium.io/documentation/reference/3.8/connectors/jdbc.html#jdbc-connector-properties , 데이터 타입 매핑: https://debezium.io/documentation/reference/3.8/connectors/jdbc.html#jdbc-data-type-mapping)
- 싱크 커넥터 오프셋(KIP-875, `kafka_topic/kafka_partition/kafka_offset`): https://cwiki.apache.org/confluence/display/KAFKA/KIP-875%3A+First-class+offsets+support+in+Kafka+Connect
- 소비자 그룹 override(`consumer.override.*`): https://kafka.apache.org/documentation/#connect_running
