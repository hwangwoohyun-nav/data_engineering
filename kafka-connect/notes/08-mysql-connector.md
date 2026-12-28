# 08. MySQL 커넥터: binlog, GTID, 스키마 히스토리

**한 줄 요약**: MySQL 커넥터는 binlog(ROW 포맷) 를 복제 클라이언트처럼 읽는다. 오프셋은 `{file, pos, gtids}`, 레코드의 `source` 엔 `file/pos/row/gtid`. binlog 행 이벤트엔 **열 이름이 없고** DDL 은 문장 그대로만 있으므로, 커넥터가 스키마의 역사를 **schema history 토픽**(파티션 1, 무한 보존, compact 금지) 에 DDL 로 기록해 두고 재시작 때 재생한다 — PG 커넥터엔 없는 장치다. `binlog_row_image=FULL` 덕에 `before` 가 항상 전체고, `<prefix>` 스키마 변경 토픽에 DDL 원문이 나간다.

## 핵심 개념

### PG 와 다른 설정
| 항목 | MySQL | PostgreSQL |
|---|---|---|
| 필수 | `database.server.id`(복제 클라이언트 ID, 클러스터 안에서 유일), `schema.history.internal.kafka.bootstrap.servers` + `.topic` | `slot.name`, `publication.name`, `plugin.name` |
| 위치 추적 | binlog `file`/`pos` + `gtids`(실행된 GTID 집합 `uuid:1-N`) | LSN |
| 변경 전 이미지 | `binlog_row_image=FULL` 이면 항상 전체 `before` | `REPLICA IDENTITY FULL` 필요 |
| 로그 보존 책임 | 서버 `binlog_expire_logs_seconds`(커넥터가 멈춰도 시간 지나면 지워진다 → 오프셋 유실) | 슬롯이 WAL 을 붙잡음(디스크 위험) |
| 스키마 정보 | binlog 에 열 이름 없음 → **schema history 토픽** + `<prefix>` 스키마 변경 토픽(`include.schema.changes`) | Relation 메시지가 열 이름/타입을 매번 보냄 → 둘 다 없음 |
| 토픽 이름 | `<prefix>.<database>.<table>` | `<prefix>.<schema>.<table>` |
| 스냅샷 잠금 | `snapshot.locking.mode`(`minimal` 기본: 스키마 읽는 동안만 글로벌 읽기 잠금) | 없음(`none`) |
| 사용자 권한 | SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT(, LOCK TABLES) | REPLICATION + SELECT |

### schema history 토픽
- 커넥터가 AdminClient 로 만든다: **파티션 1**, `retention.ms = Long.MAX`(9223372036854775807) + `retention.bytes = -1`(무한), `cleanup.policy = delete`. 키 없음. 값은 `{source: {server}, position: {file, pos, gtids,...}, databaseName, ddl, tableChanges: [...]}` — 스냅샷 때 `SHOW CREATE TABLE` 결과(`CREATE TABLE ...`) 부터, 이후 binlog 의 모든 DDL.
- 재시작하면 DB 의 `information_schema` 가 아니라 이 토픽을 처음부터 재생해 "그 binlog 위치의 테이블 구조" 를 복원한다. 그래서 compact 하면 안 되고(중간 DDL 이 사라짐), 토픽이 사라지면 커넥터가 못 뜬다(`schema.history.internal.store.only.captured.tables.ddl`, `snapshot.mode=recovery` 로 복구). 내부용이라 소비자가 구독할 대상이 아니다.
- 설정을 빼면 `validate` 는 통과하지만 태스크 시작 때 `Error configuring an instance of KafkaSchemaHistory` 로 FAILED.

### 스키마 변경 토픽 (`<topic.prefix>`)
`include.schema.changes=true`(기본) 면 DDL 이 외부용 토픽 `<prefix>` 로도 나간다: `{ddl: "ALTER TABLE ... ADD COLUMN color ...", databaseName, tableChanges: [{type: "ALTER", table: {columns: [...], primaryKeyColumnNames}}]}`. 데이터 이벤트는 그 다음부터 새 열(`color: "red"`) 을 갖는다.

### 이벤트/오프셋
- 스냅샷 레코드의 `source.gtid = null`, `file`/`pos` 는 스냅샷 시작 위치. 스트리밍 레코드는 `gtid = "uuid:N"`, `row`(한 문장 안 행 번호), `ts_ms`(binlog 이벤트 시각, 초 단위라 000 으로 끝남).
- 오프셋: `{"file": "mysql-bin.000003", "pos": 1234, "gtids": "uuid:1-57", "ts_sec": ..., "server_id": ...}`. GTID 가 있으면 장애 조치로 binlog 파일 이름이 바뀌어도 이어 간다.
- `binlog_row_image=FULL` 라 UPDATE 의 `before` 가 전체 행, DELETE 도 전체 + tombstone.

### 타입 차이
| MySQL | Connect | 비고 |
|---|---|---|
| TINYINT / TINYINT(1) | **int8** | boolean 으로 보려면 `converters=boolean` + `boolean.type=io.debezium.connector.binlog.converters.TinyIntOneToBooleanConverter` |
| DATETIME(6) | int64 `io.debezium.time.MicroTimestamp` | TZ 없음 → 입력값 그대로 epoch µs |
| TIMESTAMP(6) | string `io.debezium.time.ZonedTimestamp` | 세션 TZ(+09) 로 넣은 13:45 가 `04:45:30.123456Z` |
| DATE | int32 `io.debezium.time.Date` | |
| JSON | string `io.debezium.data.Json` | |
| ENUM / SET | `io.debezium.data.Enum`(allowed) / `io.debezium.data.EnumSet`(`"x,y"`) | |
| BIGINT UNSIGNED | **int64 — 최대값이 -1 로 감긴다** | `bigint.unsigned.handling.mode=long` 기본. `precise` 면 Decimal(bytes) |
| BIT(3) | bytes `io.debezium.data.Bits`(length 3) | `b'101'` → `0x05` |
| INT UNSIGNED | int64 | 범위 때문에 한 단계 넓은 타입 |

## 헷갈렸던 점 / 함정
- `database.server.id` 는 MySQL 복제 토폴로지의 server_id 와 겹치면 안 되고 커넥터마다 달라야 한다. 테스트는 uuid 로 만든다.
- schema history 토픽은 **커넥터마다 하나** 여야 한다(공유 금지). 이름을 `<prefix>.history` 처럼 prefix 에 묶어 두면 안전.
- MySQL 9.x 이미지는 `mysql_native_password` 가 빠졌지만 Debezium 의 커넥터(binlog 클라이언트) 는 `caching_sha2_password` 를 지원해 문제없었다.
- `ts_ms` 가 초 단위라 같은 초의 이벤트는 같은 값. 순서는 `file/pos` 또는 GTID 로.

## 오해 → 실제
- **오해**: history 토픽은 `retention.ms=-1` 로 만들어진다. **실제**: `Long.MAX_VALUE`(9223372036854775807) + `retention.bytes=-1` (`test_schema_history_topic_stores_ddl_and_schema_change_topic_publishes_it`).
- **오해**: TINYINT 는 int16 으로 매핑된다. **실제**: int8 (`test_mysql_type_mapping_differences`).
- **오해**: BIGINT UNSIGNED 는 int64 범위를 넘으니 Decimal(bytes) 로 온다. **실제**: 기본 `long` 모드라 int64 로 **감겨 -1** 이 됐다. 큰 unsigned 값이 있으면 `precise` 를 써야 한다 (`test_mysql_type_mapping_differences`).
- **오해**: history 토픽 설정이 없으면 `validate` 가 잡아 준다. **실제**: validate 는 오류 0, 태스크 시작에서 FAILED (`test_database_server_id_must_be_unique_and_history_topic_is_required`).
- 나머지(토픽 이름에 database, 오프셋 file/pos/gtids, 스냅샷 gtid null·스트리밍 gtid, FULL before, history 토픽 CREATE TABLE·파티션 1·키 없음, `<prefix>` 토픽의 ALTER 원문과 열 목록, 재시작 뒤 color 유지, DATETIME/TIMESTAMP 차이, Enum/EnumSet/Bits) 는 예측대로.

## 대응 테스트
- [tests/test_08_mysql_connector.py](../tests/test_08_mysql_connector.py)

## 참고
- MySQL 커넥터 개요/스키마 히스토리/스키마 변경 토픽: https://debezium.io/documentation/reference/3.8/connectors/mysql.html#how-the-mysql-connector-works , https://debezium.io/documentation/reference/3.8/connectors/mysql.html#mysql-schema-history-topic , https://debezium.io/documentation/reference/3.8/connectors/mysql.html#mysql-schema-change-topic
- 데이터 타입/`bigint.unsigned.handling.mode`/TinyIntOneToBooleanConverter: https://debezium.io/documentation/reference/3.8/connectors/mysql.html#mysql-data-types , https://debezium.io/documentation/reference/3.8/connectors/mysql.html#mysql-connector-properties
- MySQL 설정(binlog/GTID/권한): https://debezium.io/documentation/reference/3.8/connectors/mysql.html#setting-up-mysql , MySQL binlog 행 이미지: https://dev.mysql.com/doc/refman/9.7/en/replication-options-binary-log.html#sysvar_binlog_row_image
