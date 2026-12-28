# 12. 논리 복제: publication/subscription 과 슬롯 (Debezium 선행)

한 줄 요약: `wal_level = logical` 이면 WAL 에서 행 단위 변경을 **디코딩** 할 수 있다. 논리 replication slot 이 디코딩 위치(`restart_lsn`/`confirmed_flush_lsn`) 를 기억하며 그때까지의 WAL 을 지우지 못하게 하고, 출력 플러그인(`test_decoding` 텍스트, `pgoutput` 바이너리 = 내장 구독과 Debezium 이 쓰는 것) 이 변경을 메시지로 만든다. publication 은 "무엇을"(테이블·행 필터·열 목록·publish 종류), subscription 은 "어디로"(초기 복사 + apply worker) 다. DDL/시퀀스 증가분은 복제되지 않고, apply 오류는 구독을 멈추며(재시도 루프), 소비자가 멈추면 publisher 의 WAL 이 쌓인다.

## 핵심 개념

### WAL 과 REPLICA IDENTITY
- `REPLICA IDENTITY` 는 UPDATE/DELETE 의 **old 행을 WAL 에 얼마나 남길지**: `DEFAULT`(PK 만, 키가 안 바뀌면 old-key 생략), `FULL`(행 전체 — pad 500B 테이블의 UPDATE WAL 이 1.5배 이상), `USING INDEX`(유니크 + NOT NULL 인덱스; nullable 이면 `42809`), `NOTHING`. `pg_class.relreplident` = d/f/i/n.
- PK 없는 테이블이 UPDATE/DELETE 를 publish 하는 publication 에 들어가면 그 순간부터 `55000 cannot update table ... because it does not have a replica identity` (INSERT 는 됨). Debezium 에서 "before" 이미지를 보려면 FULL.

### 슬롯과 디코딩
- `pg_create_logical_replication_slot(name, plugin[, temporary, two_phase, failover])`: 슬롯은 **DB 에 묶이고**(`database` 열) `catalog_xmin` 으로 카탈로그 행의 VACUUM 도 막는다. `restart_lsn`(디코딩을 다시 시작할 지점, 더 뒤) ≤ `confirmed_flush_lsn`(소비자가 확인한 지점).
- `pg_logical_slot_peek_changes` 는 소비하지 않고, `get_changes` 는 `confirmed_flush_lsn` 을 전진시킨다. test_decoding 기본 출력은 `BEGIN <xid>` / `table public.d12: INSERT: id[integer]:1 v[text]:'a'` / `COMMIT <xid>`; 옵션 `include-xids`, `include-timestamp`, `skip-empty-xacts`. **DDL 은 내용 없는 빈 트랜잭션** 으로만 보이고 롤백된 트랜잭션은 안 나온다(커밋 순서로 재조립).
- `two_phase` 슬롯은 `PREPARE TRANSACTION` 시점에 내용을 디코딩하고 `COMMIT PREPARED` 를 따로 보낸다. `logical_decoding_work_mem`(64MB) 을 넘는 큰 트랜잭션은 디코딩 중 디스크로 spill(`pg_stat_replication_slots.spill_txns/spill_bytes`, `pg_replslot/<slot>/`) — 구독은 `streaming = parallel`(19 기본) 로 커밋 전에 흘려보낼 수 있다.
- `pg_logical_emit_message(transactional, prefix, content)` 는 테이블 변경 없이 WAL 에 메시지를 남긴다 — Debezium heartbeat 가 쓰는 방식(한가한 DB 에서도 LSN 을 전진시켜 슬롯이 WAL 을 놓게 함).

### publication
- `FOR TABLE t (열 목록) WHERE (행 필터) WITH (publish = 'insert, update, delete')`, `FOR ALL TABLES`(이후 만들 테이블도 자동), `FOR TABLES IN SCHEMA s`. `pg_publication_tables` 에 `attnames`/`rowfilter`. 필터는 단순 식만(시스템 열·사용자 함수·서브쿼리 불가, `0A000`).
- UPDATE/DELETE 를 publish 하면 **행 필터 열과 열 목록이 replica identity 를 덮어야** 한다(`42P10 ... not part of the replica identity`, `Column list ... does not cover the replica identity`). 그래서 테스트의 `orders` 는 PK 를 `(id, region)` 으로 잡았다. 행이 필터 밖으로 UPDATE 되면 구독자에겐 DELETE 로, 안으로 들어오면 INSERT 로 간다.
- publication 만으론 슬롯도 WAL 보존도 없다. publish 에서 뺀 TRUNCATE 는 전달되지 않는다.

### subscription
- 구독자에 **스키마를 먼저**(DDL 미복제, `pg_dump --schema-only`) 만들고 `CREATE SUBSCRIPTION s CONNECTION '...' PUBLICATION p`: publisher 에 `pgoutput` 슬롯 `s` 가 생기고(`pg_stat_replication` 에 application_name `s`), tablesync 워커가 초기 복사(`pg_subscription_rel.srsubstate` i→d→f/s→r; **row filter/열 목록 적용, publish 옵션은 무시**) 한 뒤 apply 워커가 스트리밍한다. `pg_stat_subscription`(worker_type, latest_end_lsn), `pg_stat_subscription_stats`(apply_error_count, confl_*).
- publication 에 테이블을 더하면 `ALTER SUBSCRIPTION ... REFRESH PUBLICATION` 을 해야 복사가 시작된다.
- **apply 오류 = 구독 정지**: publisher 에 열을 더하고 구독자엔 안 더하면 `missing replicated column: "note"` 로 워커가 죽고 `wal_retrieve_retry_interval`(5s) 마다 재시도한다. 구독자에 DDL 을 적용하면 이어서 간다. `disable_on_error = true` 면 재시도 대신 구독을 끈다.
- **충돌**(`conflict=insert_exists` 등, 19 종류: insert_exists/update_origin_differs/update_exists/update_deleted/update_missing/delete_origin_differs/delete_missing/multiple_unique_conflicts): 로그의 `finished at <LSN>` 을 `ALTER SUBSCRIPTION s SKIP (lsn = ...)`(DISABLE 상태에서) 로 건너뛰면 **그 트랜잭션 전체** 가 빠져 영구 불일치가 남는다(`subskiplsn` 은 한 번 쓰면 0 으로). 보통은 구독자 행을 고치는 게 낫다. origin 이 다른 행의 갱신은 LOG 만 남기고 적용(`track_commit_timestamp`).
- 구독을 DISABLE 하면 슬롯이 inactive(`inactive_since`) 가 되고 `confirmed_flush_lsn` 이 멈춰 publisher 가 WAL 을 못 지운다 — publication 밖 테이블의 변경도 WAL 이므로 똑같이 쌓인다(50MB lag). ENABLE 하면 따라잡고 풀린다. **Debezium/구독자가 오래 멈추면 디스크가 찬다**: `max_slot_wal_keep_size` 로 상한을 두거나 슬롯을 지운다.
- 시퀀스: 행은 복제돼도 구독자의 시퀀스는 1 → 구독자에서 INSERT 하면 중복 키. 19 는 `FOR ALL SEQUENCES` publication + `REFRESH PUBLICATION`/`REFRESH SEQUENCES` 로 **값을 동기화**(스트리밍이 아님; 이후 nextval 은 안 따라온다).
- `origin = none` 구독을 양쪽에 걸면 양방향(서로의 변경을 되돌려 보내지 않음). 구독마다 `pg_replication_origin`(`pg_<subid>`) 이 생겨 적용된 변경에 origin 이 찍힌다. `copy_data = false` 로 시작하거나 한쪽에만 데이터가 있어야 안전.

### pg_recvlogical 과 pgoutput (Debezium 이 보는 것)
- `pg_recvlogical --create-slot -P test_decoding` + `--start -f -` 로 Debezium 처럼 스트리밍 클라이언트가 된다: `pg_stat_replication` 에 `pg_recvlogical`, 슬롯 `active`, 클라이언트가 주기적으로(`-s`) 확인 응답을 보내면 `confirmed_flush_lsn` 이 전진 = WAL 해제. 끊으면 슬롯은 남고 inactive.
- `pgoutput` 바이너리 메시지(`pg_logical_slot_peek_binary_changes(..., 'proto_version','4','publication_names','p12')`): `B`(Begin) → `R`(Relation: 스키마 이름·열 이름/타입) → `I`/`U`/`D`(튜플, 열 값은 텍스트 표현) → `C`(Commit). 행 필터·열 목록이 적용돼 `us` 행과 `secret` 열은 아예 안 온다. Debezium PostgreSQL 커넥터는 이 스트림을 Kafka 레코드로 바꾼다.

## 헷갈렸던 점 / 함정
- 구독자가 가진 행을 publisher 가 다시 INSERT 하면(TRUNCATE 를 publish 안 한 뒤 재삽입 등) `insert_exists` 로 구독이 멈춘다. "양쪽에 같은 PK" 를 만들지 않는다.
- `docker logs --since` 에 타임존 없는 시각을 주면 호스트 로컬 시각으로 해석돼 이전 실행의 충돌 로그(옛 LSN) 를 집어 SKIP 이 `must be greater than origin LSN` 으로 실패했다. `...Z` 로.
- `docker exec` 로 띄운 `pg_recvlogical` 은 호스트 쪽 프로세스를 죽여도 컨테이너 안에 남아 슬롯을 쥔다(`DROP DATABASE` 가 `used by an active logical replication slot`). 컨테이너 안에서 `pkill -INT`.
- `pg_lsn` 출력이 19 에선 `0/00000000` 처럼 0 패딩이다(`0/0` 비교 실패).

## 오해 → 실제
- 오해: REPLICA IDENTITY FULL 의 UPDATE WAL 은 체크포인트 직후에도 DEFAULT 보다 크다. → 실제: 첫 수정은 양쪽 다 full-page image 가 지배해 차이가 없다. FPI 를 미리 치른 뒤 재야 1.5배 (`test_wal_level_logical_and_replica_identity_full_writes_more_wal`).
- 오해: test_decoding 은 기본으로 `BEGIN`/`COMMIT` 만 찍고 DDL 트랜잭션은 안 나온다. → 실제: xid 가 붙고 DDL 도 빈 트랜잭션으로 나온다 (`test_test_decoding_peek_vs_get_and_slot_lsns`).
- 오해: 행 필터 열은 아무 열이나 된다. → 실제: UPDATE/DELETE publish 시 replica identity 안에 있어야 한다 (`test_publication_row_filter_column_list_and_publish_options`).
- 오해: 19 에서도 시퀀스는 전혀 복제되지 않는다. → 실제: `FOR ALL SEQUENCES` + REFRESH 로 값 동기화가 된다(증가분 스트리밍은 여전히 없음) (`test_sequences_are_not_streamed_but_can_be_synced`).
- 오해: 충돌 로그의 LSN 표기는 `finish LSN` 이다. → 실제: `finished at 1/…` (`test_conflict_insert_exists_stalls_until_resolved_or_skipped`).
- 나머지(55000, peek/get 과 confirmed_flush, 초기 복사가 필터를 따름, 필터 밖 UPDATE 는 DELETE, 열 누락 오류와 재시도, SKIP 뒤 불일치, DISABLE 시 WAL lag, origin=none 양방향, 2PC PREPARE 디코딩, spill, pgoutput B/R/I/C, pg_recvlogical confirmed_flush 전진) 는 예측대로.

## 대응 테스트
- [tests/test_12_logical_replication.py](../tests/test_12_logical_replication.py) (구독자 `:15442` 가 없으면 skip)

## 참고
- 논리 복제 총람/제약/충돌/행 필터/열 목록: https://www.postgresql.org/docs/19/logical-replication.html , https://www.postgresql.org/docs/19/logical-replication-restrictions.html , https://www.postgresql.org/docs/19/logical-replication-conflicts.html , https://www.postgresql.org/docs/19/logical-replication-row-filter.html , https://www.postgresql.org/docs/19/logical-replication-col-lists.html
- CREATE PUBLICATION / CREATE SUBSCRIPTION / ALTER SUBSCRIPTION(SKIP, REFRESH SEQUENCES): https://www.postgresql.org/docs/19/sql-createpublication.html , https://www.postgresql.org/docs/19/sql-createsubscription.html , https://www.postgresql.org/docs/19/sql-altersubscription.html
- 논리 디코딩(슬롯, 출력 플러그인, 2PC), test_decoding, pgoutput 프로토콜: https://www.postgresql.org/docs/19/logicaldecoding.html , https://www.postgresql.org/docs/19/test-decoding.html , https://www.postgresql.org/docs/19/protocol-logical-replication.html , https://www.postgresql.org/docs/19/protocol-logicalrep-message-formats.html
- REPLICA IDENTITY: https://www.postgresql.org/docs/19/sql-altertable.html#SQL-ALTERTABLE-REPLICA-IDENTITY , pg_recvlogical: https://www.postgresql.org/docs/19/app-pgrecvlogical.html , `pg_stat_subscription*`/`pg_stat_replication_slots`: https://www.postgresql.org/docs/19/monitoring-stats.html
- Debezium PostgreSQL 커넥터(pgoutput, heartbeat, 슬롯): https://debezium.io/documentation/reference/stable/connectors/postgresql.html
