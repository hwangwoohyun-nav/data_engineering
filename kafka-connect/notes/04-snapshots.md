# 04. 스냅샷: 모드와 증분 스냅샷

**한 줄 요약**: `snapshot.mode` 는 커넥터가 처음(또는 매번) 테이블 전체를 읽을지 정한다: `initial`(기본, 오프셋 없을 때 한 번) / `no_data`(안 읽고 스트리밍만) / `always`(재시작마다) / `initial_only`(읽고 끝) / `when_needed`(오프셋·슬롯이 없을 때만). 새 슬롯의 스냅샷은 **슬롯이 export 한 시점** 을 읽어 스트리밍과 겹치지 않고, 슬롯이 이미 있어도 스트리밍이 스냅샷 시작 LSN 부터라 중복이 없었다. 운영 중에 테이블을 다시 읽으려면 **signal 테이블에 `execute-snapshot` 을 INSERT** 하는 증분 스냅샷을 쓴다 — chunk 단위로, 스트리밍을 멈추지 않고, `source.snapshot = "incremental"` 로.

## 핵심 개념

### snapshot.mode
| 모드 | 첫 기동 | 재시작 | 관찰 |
|---|---|---|---|
| `initial` (기본) | 스냅샷 → 스트리밍 | 오프셋이 있으면 스트리밍만 | 02장 |
| `no_data` (옛 `never`/`schema_only`) | 스트리밍만 | 〃 | 기존 행은 안 나오고 첫 변경(`c`) 때 토픽이 생긴다. 과거 데이터는 증분 스냅샷으로 |
| `always` | 스냅샷 → 스트리밍 | **매번 스냅샷** | `restart` 뒤 `r` 4건이 또 나온다(`first/true/true/last`). 소비자가 멱등해야 한다 |
| `initial_only` | 스냅샷만 | - | 이후 INSERT 가 안 나온다. 태스크는 RUNNING 인 채 idle |
| `when_needed` | 오프셋/슬롯이 없거나 슬롯 LSN 이 사라졌을 때만 스냅샷 | 〃 | 05장 |
| `configuration_based`/`custom` | `snapshot.mode.configuration.based.*` 로 데이터/스키마 각각 지정, 또는 사용자 구현 | | |

- `snapshot.select.statement.overrides=<schema.table>[,...]` + `snapshot.select.statement.overrides.<schema.table>=SELECT ...` 로 스냅샷 쿼리를 바꾼다 (일부 행만, 정렬, 열 가공). `id <= 5` 로 5행만 받았다.
- `snapshot.delay.ms` 는 슬롯/publication 을 만든 **뒤** 스냅샷 시작을 미룬다. `snapshot.fetch.size`, `snapshot.max.threads`(테이블 병렬), `snapshot.locking.mode`(PG 는 기본 `none`; MySQL 은 08장) 도 있다.

### 스냅샷과 스트리밍의 경계
- **새 슬롯**: `CREATE_REPLICATION_SLOT ... EXPORT_SNAPSHOT` 으로 슬롯을 만들고 스냅샷 트랜잭션이 `SET TRANSACTION SNAPSHOT` 으로 그 시점을 읽는다. 슬롯 생성 뒤(= `snapshot.delay.ms` 동안) INSERT 한 행 2 는 스냅샷에 **없고** 스트리밍 `c` 로 한 번만 왔다 → 경계가 정확히 한 LSN 이다.
- **기존 슬롯**(`pg_create_logical_replication_slot(name, 'pgoutput')` 로 미리 만듦): 스냅샷은 지금 시점(REPEATABLE READ) 을 읽고, 스트리밍은 **스냅샷 시작 때 읽은 `pg_current_wal_lsn()` 부터** 시작하므로 슬롯 생성~스냅샷 사이의 행 1 은 `r` 로 한 번만 왔다 (슬롯 생성 시점부터 다시 흘리지 않는다). 즉 "슬롯이 먼저 있으면 중복" 은 아니다. 중복은 05장(오프셋 되감기) 과 `always` 모드에서 생긴다.

### 증분 스냅샷 (signal 테이블)
- 신호 테이블: `CREATE TABLE dbz_signal (id varchar(42) PRIMARY KEY, type varchar(32) NOT NULL, data varchar(2048))`. 커넥터에 `signal.data.collection=<schema>.dbz_signal` 을 주고 **그 테이블도 `table.include.list` 에 넣는다**(안 넣으면 신호를 못 본다).
- `INSERT INTO dbz_signal VALUES ('<id>', 'execute-snapshot', '{"data-collections":["<schema>.big"],"type":"incremental"}')` → 커넥터가 PK 순으로 `incremental.snapshot.chunk.size`(기본 1024, 여기선 50) 씩 SELECT 해 `op = "r"`, `source.snapshot = "incremental"` 로 낸다. **스트리밍은 계속된다.**
- 각 chunk 마다 Debezium 이 신호 테이블에 `snapshot-window-open`/`snapshot-window-close` 행을 INSERT 한다(그래서 신호 테이블 토픽에 그 이벤트도 나온다). 창 안에서 같은 PK 의 스트리밍 변경이 오면 chunk 의 옛 값을 버려(dedup) 순서를 지킨다. 200행/50 = 4 chunk 지만 **끝을 확인하는 빈 chunk 하나가 더** 있어 창은 5개, 신호 테이블엔 1 + 5×2 = 11행이 남는다 (지우지 않는다).
- `additional-conditions: [{"data-collection": "<schema>.big", "filter": "id <= 10"}]` 로 일부만. `stop-snapshot` 신호로 중단, Kafka 토픽(`signal.kafka.topic`) 이나 JMX 로도 신호를 보낼 수 있다.
- **새 테이블 추가 패턴**: `PUT /config` 로 `table.include.list` 에 테이블을 더하면(커넥터 재시작, `filtered` publication 도 갱신) `no_data`/오프셋이 있는 상태라 기존 행은 안 온다 → `execute-snapshot` 으로 그 테이블만 채운다. 이것이 운영 중 테이블을 CDC 에 편입하는 표준 절차다.

## 헷갈렸던 점 / 함정
- `no_data` 커넥터는 첫 변경 전까지 토픽을 만들지 않는다. "커넥터가 RUNNING 인데 토픽이 없다" 는 정상.
- 증분 스냅샷의 chunk 는 PK 로 범위를 나누므로 PK 가 없는 테이블은 `message.key.columns` 로 대리 키를 줘야 한다. 신호 테이블 자체의 이벤트도 토픽으로 나가므로 소비자는 그 토픽을 구독하지 않거나 무시한다.
- `always` 는 Kafka 에 중복 `r` 을 쌓는다. compacted 토픽 + 멱등 소비자(JDBC sink upsert) 라면 무해하지만 append 전용 소비자에겐 재앙이다.

## 오해 → 실제
- **오해**: 슬롯을 미리 만들어 두고 커넥터를 붙이면 스트리밍이 슬롯 생성 시점부터 시작해, 슬롯 생성~스냅샷 사이에 넣은 행이 `r` 과 `c` 로 두 번 나온다.
  **실제**: `r` 한 번만. 스트리밍 시작 LSN 은 슬롯 위치가 아니라 스냅샷 시작 때 읽은 현재 WAL 위치다 (`test_preexisting_slot_streams_from_snapshot_position_not_slot_position`).
- **오해**: 200행을 chunk 50 으로 읽으면 창(open/close) 이 4개다.
  **실제**: 5개. 마지막에 빈 chunk 를 한 번 더 읽어 끝을 확인한다. 신호 테이블 11행 (`test_incremental_snapshot_via_signal_table`).
- 나머지(no_data 는 토픽 없음·기존 행 없음, 새 슬롯 exported snapshot 으로 2 는 c 한 번, always 재시작 시 r 반복, initial_only 는 스트리밍 없음·태스크 RUNNING, override 5행, incremental 표시·PK 순, additional-conditions 10행, include.list 추가 뒤 증분 스냅샷·publication 갱신) 는 예측대로.

## 대응 테스트
- [tests/test_04_snapshots.py](../tests/test_04_snapshots.py) (약 1분 40초)

## 참고
- 스냅샷 모드/동작: https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-snapshots , `snapshot.mode`/`snapshot.select.statement.overrides`/`snapshot.delay.ms`: https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-connector-properties
- 증분 스냅샷/ad hoc 스냅샷/additional-conditions: https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-ad-hoc-snapshots , https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-incremental-snapshots
- 신호(signalling) 메커니즘: https://debezium.io/documentation/reference/3.8/configuration/signalling.html
- 증분 스냅샷 설계(DBLog 기반): https://debezium.io/blog/2021/10/07/incremental-snapshots/
