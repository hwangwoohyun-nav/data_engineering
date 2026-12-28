# 02. Debezium PostgreSQL 커넥터: 슬롯, publication, 스냅샷→스트리밍, 엔벨로프

**한 줄 요약**: 커넥터를 만들면 Debezium 이 원천 DB 에 **논리 replication slot(pgoutput) 과 publication** 을 만들고, 포함 테이블을 한 번 읽어(`op=r` 스냅샷) 낸 뒤 WAL 스트리밍(`c/u/d`) 으로 넘어간다. 레코드 하나 = `{before, after, source, op, ts_ms, transaction}` 엔벨로프, 키 = PK, 토픽 = `<topic.prefix>.<schema>.<table>`. DELETE 는 `op=d` 레코드 **그리고** tombstone 까지 두 개, 롤백된 트랜잭션은 아예 안 나온다.

## 핵심 개념

### 커넥터가 DB 에 만드는 것
- `pg_replication_slots`: `slot_name = slot.name`, `plugin = pgoutput`(내장 출력 플러그인; `plugin.name` 기본값은 decoderbufs 였으나 3.x 는 pgoutput 권장), `slot_type = logical`, `database = inventory`(슬롯은 DB 에 묶인다), `temporary = false`(커넥터가 죽어도 남는다), 스트리밍 중엔 `active = true`.
- `pg_publication`: `publication.autocreate.mode=filtered` 면 `table.include.list`/`schema.include.list` 의 테이블만 들어간 publication(`puballtables = false`, insert/update/delete/truncate 전부 publish). `all_tables`(기본) 는 `FOR ALL TABLES` 라 superuser 가 필요하고 publication 밖 테이블의 변경도 WAL 디코딩 비용을 치른다. `disabled` 면 미리 만들어 둔 publication 을 쓴다.
- `pg_stat_replication` 에 `application_name = 'Debezium Streaming'`, `state = streaming` 인 walsender 가 보인다. 워커 컨테이너가 복제 프로토콜 클라이언트가 된 것이다 (postgres 12장의 `pg_recvlogical` 과 같은 자리).

### 스냅샷 → 스트리밍
1. 슬롯을 **먼저** 만들고(그 시점의 LSN 을 기억), 2. 포함 테이블을 `REPEATABLE READ` 트랜잭션으로 SELECT 해 `op = "r"` 레코드를 낸다. `source.snapshot` 은 첫 레코드 `"first"`, 중간 `"true"`, 마지막 `"last"` (전체 스냅샷의 마지막 한 건만). 3. 그 뒤 슬롯 LSN 부터 스트리밍 — `source.snapshot = "false"`. 스냅샷 도중의 변경은 WAL 에 있으므로 유실되지 않는다 (04장).

### 엔벨로프
| 필드 | 내용 |
|---|---|
| `before` | 변경 전 행. INSERT/스냅샷은 `null`. UPDATE 는 `REPLICA IDENTITY DEFAULT` 면 **null**(06장 FULL 이면 채워짐). DELETE 는 키 열만 진짜 값이고 나머지는 nullable 이면 `null`, **NOT NULL 열은 빈 값(`""`)** |
| `after` | 변경 후 행. DELETE 는 `null` |
| `source` | `version`(3.8.0.Final), `connector`(postgresql), `name`(topic.prefix), `ts_ms`, `snapshot`, `db`, `sequence`, `ts_us/ts_ns`, `schema`, `table`, `txId`(= 그 트랜잭션의 `pg_current_xact_id()`), `lsn`(정수), `xmin` |
| `op` | `r` read(스냅샷) / `c` create / `u` update / `d` delete / (`t` truncate, `m` message) |
| `ts_ms`, `ts_us`, `ts_ns` | 커넥터가 이벤트를 처리한 시각 (source.ts_ms 는 DB 커밋 시각) |
| `transaction` | `provide.transaction.metadata=true` 일 때만 (10장), 아니면 `null` |

- 키 레코드는 PK 열만 담은 구조체(`{"id": 1}`), 스키마 이름 `<prefix>.<schema>.<table>.Key`; 값 스키마 이름은 `...Envelope`. JsonConverter(`schemas.enable=true`) 라 레코드마다 `{"schema": ..., "payload": ...}` 로 감싸진다 (03장).
- `numeric` 은 기본(`decimal.handling.mode=precise`) 이면 base64 바이트라 읽기 어렵다. 이 장은 `string` 으로 두고 `"10.50"` 을 받았다. 타입 매핑은 06장.

### DELETE 와 tombstone
DELETE 한 번에 레코드 **두 개**: `op=d`(before 에 키) 와 같은 키의 **tombstone**(value `null`). tombstone 은 `cleanup.policy=compact` 토픽에서 그 키를 지우기 위한 것이고 `tombstones.on.delete=false` 로 끌 수 있다. 소비자는 value 가 null 인 레코드를 처리할 준비가 돼 있어야 한다 (JDBC sink 는 알아서 처리, 09장).

### 안 나오는 것
- **롤백된 트랜잭션**: WAL 에는 있지만 논리 디코딩은 커밋 순서로 재조립하므로 아무것도 안 나온다.
- **publication 밖 테이블**: `filtered` 모드에선 publication 자체에 없으니 디코딩도 안 되고 토픽도 안 생긴다.
- 한 트랜잭션의 여러 행은 같은 `source.txId` 로, LSN 오름차순으로 커밋 뒤에 한꺼번에 나온다.

## 헷갈렸던 점 / 함정
- `topic.prefix` 는 토픽 이름의 접두어이자 커넥터의 **논리 서버 이름** 이다. 오프셋 토픽의 키(`{"server": prefix}`), 스키마 이름, 스키마 변경 토픽 이름(`<prefix>`), heartbeat 토픽에 다 쓰인다. 바꾸면 새 커넥터로 취급된다 (05장).
- 토픽이 `prefix.schema.table` 로 schema 가 두 번 들어가 보이는 건 테스트가 prefix 와 스키마 이름을 같은 uuid 로 썼기 때문.
- `source.ts_ms`(DB 커밋 시각) 와 최상위 `ts_ms`(커넥터 처리 시각) 는 다르다. lag 는 둘의 차이 (12장 `MilliSecondsBehindSource`).

## 오해 → 실제
- **오해**: DELETE 의 `before` 는 키 열만 값이고 나머지 열은 전부 `null`.
  **실제**: nullable 열(`amount`) 은 `null` 이지만 **NOT NULL 열(`customer`) 은 `""`** 로 채워진다 — 스키마가 optional 이 아니라 null 을 넣을 수 없어 기본값을 넣는 것. 소비자가 `before.customer == ""` 를 진짜 값으로 오해하면 안 된다 (`test_streaming_insert_update_delete_envelopes`).
- 나머지(pgoutput 영구 슬롯·filtered publication·`Debezium Streaming` walsender, `first/last` 마커, 키 = PK, u 의 before null, tombstone, txId 일치, 롤백/미추적 테이블 무음, 다중 행 같은 txId) 는 예측대로.

## 대응 테스트
- [tests/test_02_postgres_connector.py](../tests/test_02_postgres_connector.py)

## 참고
- PostgreSQL 커넥터 개요/스냅샷/이벤트 형식: https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#how-the-postgresql-connector-works , https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-change-events
- publication 자동 생성/슬롯 속성(`publication.autocreate.mode`, `slot.name`, `plugin.name`, `tombstones.on.delete`): https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-connector-properties
- PostgreSQL 논리 디코딩/pgoutput: https://www.postgresql.org/docs/19/logicaldecoding.html (postgres 주제 [12장](../../postgres/notes/12-logical-replication.md))
