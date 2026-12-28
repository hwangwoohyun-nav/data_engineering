# 11. 오류 처리: errors.tolerance, DLQ, 재시작, heartbeat

**한 줄 요약**: Connect 의 오류 처리(`errors.*`) 는 **컨버터·SMT 단계** 를 감싼다: 기본 `errors.tolerance=none` 은 레코드 하나로 태스크를 FAILED 시키고, `all` 은 건너뛰며(`errors.log.enable` 로 기록), 싱크는 `errors.deadletterqueue.topic.name` 으로 원본 바이트+문맥 헤더를 DLQ 토픽에 보낸다. 싱크 커넥터가 ErrantRecordReporter(KIP-610) 를 쓰면 **DB 쓰기 실패도 DLQ 로** 간다(Debezium JDBC sink 가 그렇다). FAILED 태스크는 원인을 고친 뒤 `restart?onlyFailed=true` 또는 `PUT /config`. DB 가 재시작되면 Debezium 은 retriable 로 보고 스스로 재접속한다. heartbeat(`heartbeat.interval.ms` + `heartbeat.action.query`) 는 captured 테이블에 변경이 없어도 슬롯을 전진시킨다.

## 핵심 개념

### 오류 단계와 tolerance
| 단계(`__connect.errors.stage`) | 어디서 | tolerance 적용 |
|---|---|---|
| KEY/VALUE/HEADER_CONVERTER | 소스: 직렬화, 싱크: 역직렬화 | ○ |
| TRANSFORMATION | SMT | ○ |
| TASK_PUT | 싱크 `put()` | 커넥터가 `ErrantRecordReporter` 로 보고할 때만 ○ (그 외엔 FAILED) |
| TASK_POLL / KAFKA_PRODUCE | 소스 `poll()`, 프로듀서 | × (재시도 정책 `errors.retry.timeout`, `errors.retry.delay.max.ms`) |

- `errors.tolerance=none`(기본): Groovy Filter 가 `name` NULL 행에서 NPE → 태스크 FAILED, trace 에 `Cannot invoke method length() on null object`. 소스는 실패한 시도마다 그 전에 내보낸 레코드(id 1) 를 다시 내보낸다(스냅샷이 처음부터) → 토픽에 `[1,1,1,2,3]`. at-least-once 의 또 다른 얼굴.
- `errors.tolerance=all` + `errors.log.enable=true`(+`errors.log.include.messages=true`): 문제 레코드를 버리고 간다. 로그 `Error encountered in task ... Executing stage 'TRANSFORMATION' with class 'io.debezium.transforms.Filter'`. **소스 커넥터엔 DLQ 가 없다**(설정해도 무시). 소스에서 "버린 레코드" 는 로그 외엔 흔적이 없다.
- 싱크 DLQ: `errors.deadletterqueue.topic.name=<토픽>`, `.topic.replication.factor=1`(단일 브로커), `.context.headers.enable=true`. DLQ 레코드는 **원본 바이트 그대로**(`{"not": "an envelope"}`) 이고 헤더에 `__connect.errors.topic/partition/offset`, `connector.name`, `task.id`, `stage`(VALUE_CONVERTER), `class.name`(JsonConverter), `exception.class.name`(DataException), `exception.message`, `exception.stacktrace` 가 붙는다. 재처리는 DLQ 를 읽어 고친 뒤 원래 토픽으로 되돌리는 별도 파이프라인.
- 독 레코드 하나가 **같은 poll 배치의 정상 레코드까지 막는다**: 배치를 통째로 변환한 뒤 `put()` 하므로 tolerance=none 이면 앞선 3건도 DB 에 안 들어갔다.

### ErrantRecordReporter (KIP-610)
싱크 커넥터는 `context.errantRecordReporter().report(record, exception)` 으로 **put() 안에서 실패한 레코드 하나** 를 프레임워크의 오류 처리(로그/DLQ) 로 넘기고 계속 갈 수 있다. Debezium JDBC sink: NOT NULL 제약을 어기는 행이 섞인 배치가 실패하면 한 건씩 다시 써서(`Batch entry 0 ...`) 범인만 DLQ 로 보낸다 → 싱크엔 1,3,4 가 들어가고 태스크는 RUNNING. DLQ 헤더는 `stage=TASK_PUT`, `class.name=org.apache.kafka.connect.sink.SinkTask`, `exception.message` 는 겉 예외(`Failed to flush records for table(s) 'people_notnull'`) 뿐이라 원인은 `exception.stacktrace` 나 로그에서 본다.

### FAILED 복구
- `GET /status` 의 `tasks[].trace` 로 원인 확인 → 고친 뒤 `POST /connectors/{n}/restart?includeTasks=true&onlyFailed=true`(FAILED 인 것만, 202). 원인을 안 고치고 재시작하면 같은 레코드에서 다시 FAILED.
- 설정을 바꾸는 `PUT /connectors/{n}/config` 는 커넥터와 태스크를 재시작시키므로 그 자체로 복구 수단. 오프셋이 없던(스냅샷 미완) 커넥터는 스냅샷을 다시 한다.
- 소스는 재시작 때 중복이 나므로(위) 소비자 멱등성이 필요하고, 스냅샷 중 실패가 잦으면 증분 스냅샷(04장) 이 안전하다.

### DB 재시작
`docker restart learn-kc-postgres` → Debezium 은 연결 끊김을 retriable 로 보고(`errors.max.retries=-1` 기본 무한, `retriable.restart.connector.wait.ms=10000`) 태스크를 FAILED 로 두지 않고 스스로 재시작한다. 슬롯이 다시 `active` 가 되고 이후 INSERT 가 흐른다. (슬롯/publication 은 영구 객체라 DB 재시작에 살아남는다. 05장의 `max_slot_wal_keep_size` 와 함께 복구 시간 동안 WAL 보존을 생각한다.)

### heartbeat
- `heartbeat.interval.ms=2000` → 토픽 `__debezium-heartbeat.<topic.prefix>`(`topic.heartbeat.prefix` 로 변경) 에 키 `{serverName}`, 값 `{ts_ms}` 레코드. 소비자가 "커넥터가 살아 있고 어디까지 읽었나" 를 본다.
- 문제: 05장에서 봤듯 publication **밖** 테이블의 WAL(또는 다른 DB 의 WAL) 만 쌓이면 커넥터가 확인할 이벤트가 없어 `confirmed_flush_lsn` 이 멈추고 WAL 이 쌓인다. `heartbeat.action.query="INSERT INTO <schema>.hb ... ON CONFLICT DO UPDATE"` 는 heartbeat 때마다 **captured 테이블에 쓰기** 를 만들어 LSN 을 전진시킨다 (heartbeat 테이블은 `table.include.list` 에 넣는다). 실험: filler 20MB 뒤 captured 테이블을 손대지 않고도 30초 안에 lag < 1MB.
- 쓰기 권한이 있는 전용 테이블이 필요하고, 그 UPSERT 이벤트도 토픽으로 나간다(소비자가 무시).

## 헷갈렸던 점 / 함정
- DLQ 레코드의 `__connect.errors.offset` 은 **원본 토픽** 의 오프셋이다 (DLQ 토픽 오프셋 아님).
- 테스트에서 DB 를 재시작하면 픽스처의 psycopg 연결도 죽는다 → 재연결하고, 정리(슬롯 drop) 는 커넥터 삭제 뒤에 돌아야 한다(`pg` 픽스처가 `connectors` 에 의존). 정리가 실패해 남은 슬롯 6개가 `max_replication_slots=10` 을 채워 다음 실행의 커넥터가 못 뜨는 2차 사고가 났다 — 슬롯은 반드시 세어 본다.
- `errors.log.include.messages=true` 는 레코드 내용을 로그에 남긴다. 개인정보가 있으면 끈다.

## 오해 → 실제
- **오해**: SMT 로 실패한 소스 커넥터를 고쳐 재시작하면 `[1,2,3]` 만 온다. **실제**: 실패한 시도마다 id 1 이 나가 `[1,1,1,2,3]` (`test_restart_only_failed_task_after_fixing_config`).
- **오해**: tolerance=none 인 싱크는 독 레코드 **앞** 의 정상 레코드는 넣고 거기서 멈춘다. **실제**: 배치 단위로 변환하므로 같은 배치의 앞 3건도 안 들어간다 (`test_sink_dlq_receives_poison_record_with_context_headers`).
- **오해**: `errors.tolerance=all` 은 컨버터/SMT 만 감싸므로 JDBC sink 의 NOT NULL 위반은 FAILED 다. **실제**: Debezium JDBC sink 는 ErrantRecordReporter 로 그 행만 DLQ 로 보내고 RUNNING 을 유지했다 (`test_errant_record_reporter_sends_put_failures_to_dlq_too`). DLQ 의 `exception.message` 는 겉 예외뿐.
- 나머지(NPE 로 FAILED, tolerance=all 건너뛰기+로그, onlyFailed 재시작은 같은 자리에서 다시 실패, DLQ 원본 바이트+헤더, heartbeat 토픽/키/값, action query 로 슬롯 전진, DB 재시작 뒤 재접속·RUNNING 유지) 는 예측대로.

## 대응 테스트
- [tests/test_11_errors_dlq_heartbeat.py](../tests/test_11_errors_dlq_heartbeat.py) (약 1분, 마지막 테스트가 원천 PostgreSQL 컨테이너를 재시작한다)

## 참고
- KIP-298 Error Handling in Connect(errors.tolerance/log/DLQ): https://cwiki.apache.org/confluence/display/KAFKA/KIP-298%3A+Error+Handling+in+Connect , 설정: https://kafka.apache.org/documentation/#sinkconnectconfigs_errors.tolerance
- KIP-610 Error Reporting in Sink Connectors(ErrantRecordReporter): https://cwiki.apache.org/confluence/display/KAFKA/KIP-610%3A+Error+Reporting+in+Sink+Connectors
- 재시작 API(`onlyFailed`, KIP-745): https://kafka.apache.org/documentation/#connect_rest
- Debezium heartbeat(`heartbeat.interval.ms`, `heartbeat.action.query`, WAL 디스크): https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-wal-disk-space , https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-connector-properties ; retriable 재시작(`errors.max.retries`, `retriable.restart.connector.wait.ms`): 같은 페이지
