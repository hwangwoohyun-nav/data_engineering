# 05. 오프셋과 복구: 재시작, 슬롯, WAL

**한 줄 요약**: "어디까지 보냈나" 는 두 곳에 있다. **Connect 오프셋 토픽**(키 `[커넥터 이름, {"server": topic.prefix}]`, 값 `{lsn, lsn_proc, txId, ts_usec, ...}`) 과 **PG replication slot**(`confirmed_flush_lsn`, 그 뒤 WAL 보존). 같은 이름·prefix·slot 으로 다시 만들면 스냅샷 없이 이어 받고, 이름만 달라도 "처음" 이라 재스냅샷한다. 멈춰 있는 동안 WAL 은 슬롯에 쌓이고(publication 밖 테이블도), 되감거나 슬롯을 잃어 서버가 그 LSN 을 못 주면 Debezium 3.x 는 **조용히 유실하지 않고 태스크를 FAILED 로** 세운다 — 처방은 오프셋 삭제(재스냅샷) 또는 `snapshot.mode=when_needed`.

## 핵심 개념

### 오프셋 레코드
- 토픽 `_learn_connect_offsets`(compacted). 키 = `["<connector name>", {"server": "<topic.prefix>"}]` (소스 파티션은 Debezium 이 정한 `server`), 값 = PG 의 경우 `{"lsn": <int>, "lsn_proc": <int>, "txId": ..., "ts_usec": ..., "messageType": "INSERT", ...}` (스냅샷 중엔 `snapshot`, `snapshot_completed`, `last_snapshot_record`). `GET /connectors/{n}/offsets` 가 같은 내용을 `{"offsets":[{"partition":{...},"offset":{...}}]}` 로 보여 준다 (KIP-875).
- 워커가 `offset.flush.interval.ms`(기본 60초, 이 스택 1초) 마다 커밋하고, Debezium 은 커밋된 LSN 을 walsender 에 확인(ack) 해 슬롯의 `confirmed_flush_lsn` 을 전진시킨다 (`status.update.interval.ms` 10초). 그래서 슬롯 LSN ≈ 오프셋 LSN 이고, 둘 다 **"처리 완료" 뒤에 쓰이는 at-least-once** 경계다.
- **키에 커넥터 이름이 들어간다** → 같은 설정이라도 이름이 다르면 오프셋이 없는 새 커넥터다. `topic.prefix` 가 다르면 `server` 파티션이 달라 역시 새 커넥터다.

### 재시작 시나리오
| 상황 | 결과 |
|---|---|
| 삭제 → 같은 이름·prefix·slot 으로 재생성 | 오프셋을 이어받아 **스냅샷 없이**, 없는 동안의 변경(3) 도 슬롯이 보존한 WAL 에서 `c` 로 받음 |
| 삭제 → **다른 이름** 으로 재생성(prefix/slot 같음) | 오프셋 없음 → `initial` 스냅샷을 다시 함(기존 토픽에 `r` 4건 중복). 스트리밍은 스냅샷 시점부터라 사이 행 4 가 `c` 로 또 오진 않음 |
| `stop` 후 WAL 20MB 발생(publication 밖 테이블) | 슬롯 `active=false`, `confirmed_flush_lsn` 고정, `pg_wal_lsn_diff` 20MB↑, `wal_status=reserved`. `resume` 뒤 **포함 테이블의 이벤트를 처리해야** LSN 을 확인하고 WAL 을 놓는다 (publication 밖 WAL 만으론 안 움직임 → 11장 heartbeat) |
| 오프셋 `PATCH` 로 LSN 되감기(50MB 전) | STOPPED 에서만 가능(RUNNING 이면 400). 응답에 "if this connector manages offsets externally..." 경고. `resume` → 태스크 **FAILED**: `The connector is trying to read change stream starting at ... but this is no longer available on the server. Reconfigure the connector to use a snapshot mode when needed.` — 슬롯이 이미 확인한 지점 아래로 PG 가 되돌려 주지 않기 때문. 과거도, 새 것도 안 온다 |
| 오프셋 `DELETE`(STOPPED 에서) | 오프셋 없음 → `resume` 시 initial 스냅샷 재실행(`r` 6건). 슬롯은 그대로 재사용 |
| `slot.drop.on.stop=true` 커넥터 삭제 | 슬롯은 지워지지만 **publication 은 남는다** |
| 슬롯이 사라진 채(운영자 삭제/`max_slot_wal_keep_size` 무효화) `resume` | `initial`: 새 슬롯을 만들어 보지만 저장 오프셋을 못 이어 **FAILED**(같은 메시지, 방금 만든 슬롯은 정리). `when_needed`: 재스냅샷 후 스트리밍(`r` 들 + 새 `c`) |

### 되감기는 왜 안 되나
pgoutput 은 슬롯의 `confirmed_flush_lsn` 이전 트랜잭션을 다시 보내지 않는다 (`START_REPLICATION ... LOGICAL <lsn>` 에 더 앞을 줘도 "Streaming transactions committing after <confirmed>" 로 올림). Debezium 2.x 까지는 그냥 앞으로 진행해 "되감았는데 아무 일도 안 일어나는" 듯 보였지만, 3.x 는 시작 전에 요청 LSN 이 서버에 있는지 확인해 없으면 실패한다. **Kafka 쪽 재처리는 소비자 오프셋으로, 소스 쪽 재처리는 증분 스냅샷으로** 하는 게 정석이다.

## 헷갈렸던 점 / 함정
- 멈춘 커넥터(stop/pause/FAILED) 의 슬롯은 WAL 을 무한히 붙잡는다. `max_slot_wal_keep_size`(이 스택 1GB) 로 상한을 두면 디스크는 지키지만 슬롯이 `lost` 가 되어 위 "슬롯 유실" 시나리오가 된다 — 둘 중 무엇을 택할지 운영 결정이다.
- 오프셋 수정 API 는 Connect 쪽만 바꾼다. 응답이 말하듯 "외부에서 관리되는 오프셋"(= PG 슬롯) 은 따로 손봐야 하고, PG 슬롯은 앞으로만 간다.
- 오프셋 레코드엔 `lsn_commit` 이 없다(3.8). `lsn`(마지막 이벤트) 과 `lsn_proc`(완전히 처리한 LSN) 만.
- `consume_all` 로 "더 안 온다" 를 확인할 땐 조용한 시간(quiet) 을 넉넉히 둔다. 다른 테스트의 따라잡기용 UPDATE 가 섞이면 `op` 로 걸러 센다.

## 오해 → 실제
- **오해**: 오프셋 값에 `lsn_commit` 이 있다. **실제**: `lsn`, `lsn_proc`, `txId`, `ts_usec`, `messageType` 등만 (`test_offsets_are_stored_in_connect_topic_keyed_by_connector_name_and_server`).
- **오해**: `resume` 뒤 publication 밖 테이블의 WAL 20MB 는 곧바로 해제된다. **실제**: 포함 테이블의 이벤트를 하나 처리해야 확인 LSN 이 전진했다 (`test_stopped_connector_keeps_slot_and_wal_accumulates`).
- **오해**: 오프셋을 되감으면 PG 가 조용히 confirmed_flush 로 올려 "아무 일도 없이" 이어 간다. **실제**: 3.8 은 `no longer available on the server` 로 태스크가 FAILED (`test_offsets_api_requires_stopped_and_rewinding_below_slot_fails_the_task`).
- **오해**: `slot.drop.on.stop` 은 publication 도 지운다. **실제**: 슬롯만 (`test_slot_drop_on_stop_removes_slot_but_keeps_publication_on_delete`).
- **오해**: 슬롯이 사라진 뒤 `initial` 모드로 재개하면 새 슬롯부터 조용히 이어 가서 사이 변경이 유실된다. **실제**: 유실 대신 FAILED (같은 메시지) (`test_lost_slot_fails_initial_mode_but_when_needed_resnapshots`).
- 나머지(키 구조, REST offsets 일치, 같은 이름 재생성은 스냅샷 없이 3 포함, 다른 이름은 재스냅샷, stop 중 lag 20MB·flush 고정, PATCH 는 STOPPED 전용, DELETE 뒤 재스냅샷, when_needed 재스냅샷) 는 예측대로.

## 대응 테스트
- [tests/test_05_offsets_recovery.py](../tests/test_05_offsets_recovery.py) (약 1분 10초)

## 참고
- KIP-875 오프셋 API(GET/PATCH/DELETE, STOPPED 전제): https://cwiki.apache.org/confluence/display/KAFKA/KIP-875%3A+First-class+offsets+support+in+Kafka+Connect , `offset.flush.interval.ms`: https://kafka.apache.org/documentation/#connectconfigs_offset.flush.interval.ms
- Debezium PG 커넥터: WAL 디스크 사용/슬롯, `slot.drop.on.stop`, `snapshot.mode=when_needed`, `status.update.interval.ms`: https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-wal-disk-space , https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-connector-properties
- PG 슬롯/`max_slot_wal_keep_size`/`wal_status`: https://www.postgresql.org/docs/19/view-pg-replication-slots.html , https://www.postgresql.org/docs/19/runtime-config-replication.html#GUC-MAX-SLOT-WAL-KEEP-SIZE
- Debezium 오프셋 수정 가이드(JSON 편집 방식): https://debezium.io/documentation/faq/#how_to_change_the_offsets_of_the_source_database
