# 11. 복제: 소스/레플리카, 반동기, MTA, clone

한 줄 요약: MySQL 복제는 레플리카가 **binlog 를 받아(receiver/I/O 스레드 → relay log) 다시 실행(applier/SQL 스레드, 워커 4개)** 하는 비동기 구조이고, GTID auto-position 이면 파일 위치 없이 "어떤 트랜잭션까지 실행했나" 로 이어 붙는다. 반동기는 커밋이 레플리카의 relay log 기록 ack 를 기다리되 `rpl_semi_sync_source_timeout`(3초) 안에 못 받으면 **비동기로 내려가 커밋을 성공**시키므로, 레플리카가 죽어도 소스가 영원히 멈추진 않는다. 레플리카에 직접 쓴 행은 1062 로 applier 를 멈추고, GTID 모드에선 빈 트랜잭션으로만 건너뛴다. 새 노드는 clone 플러그인으로 donor 데이터+GTID 를 통째로 받은 뒤 `SOURCE_AUTO_POSITION=1` 로 합류한다.

## 핵심 개념

### 구성과 상태
- 레플리카 init: `CHANGE REPLICATION SOURCE TO SOURCE_HOST='mysql', SOURCE_USER='repl', SOURCE_AUTO_POSITION=1, GET_SOURCE_PUBLIC_KEY=1, SOURCE_CONNECT_RETRY=2, SOURCE_RETRY_COUNT=30, SOURCE_HEARTBEAT_PERIOD=1; START REPLICA; SET PERSIST super_read_only=ON`. 복제 사용자 권한은 `REPLICATION SLAVE, REPLICATION CLIENT`(+ clone 용 `BACKUP_ADMIN, CLONE_ADMIN`). `caching_sha2_password` 라 TLS 없이는 `GET_SOURCE_PUBLIC_KEY` 가 필요하다.
- `SHOW REPLICA STATUS`: `Replica_IO_Running/Replica_SQL_Running`, `Replica_IO_State = Waiting for source to send event`, `Retrieved_Gtid_Set`(받은 것) vs `Executed_Gtid_Set`(적용한 것), `Seconds_Behind_Source`, `Last_IO/SQL_Errno`, `SQL_Delay/SQL_Remaining_Delay`. 같은 정보가 `performance_schema.replication_connection_status`(receiver, `COUNT_RECEIVED_HEARTBEATS` 가 초당 1), `replication_applier_status_by_coordinator`, `replication_applier_status_by_worker`(워커 4, 트랜잭션별 원 커밋/적용 시각), `replication_applier_filters`. 소스에선 `SHOW REPLICAS`(report_host).
- `super_read_only` 는 root 도 거부(1290). `log_replica_updates=ON` 이라 레플리카 binlog 에도 같은 GTID 가 남아 체인/승격이 된다.

### 지연과 Seconds_Behind_Source
- `SOURCE_DELAY = 5`: 이벤트는 relay log 에 바로 받고 적용만 미룬다(`Replica_SQL_Running_State = Waiting until SOURCE_DELAY seconds after source executed event`, `SQL_Remaining_Delay` 5→0, 적용 뒤 NULL). 실수 DROP 을 되돌릴 시간을 벌 때.
- `Seconds_Behind_Source` 는 "지금 적용 중인 이벤트의 소스 타임스탬프와 레플리카 시계의 차" 다. applier 가 멈추면 NULL, 받지 않은(소스에서 아직 커밋 안 된) 큰 트랜잭션은 0 으로 보인다. 트랜잭션별 실제 지연은 `replication_applier_status_by_worker` 의 `LAST_APPLIED_TRANSACTION_ORIGINAL_COMMIT_TIMESTAMP` 와 `…_END_APPLY_TIMESTAMP` 차(지연 복제 5초가 그대로 보인다). `STOP REPLICA` 는 이 표를 비운다.

### 멀티스레드 applier (MTA)
- 소스가 binlog GTID 이벤트에 `last_committed`/`sequence_number` 논리 시계를 적고(8.4+ 는 항상 WRITESET 추적: 서로 다른 행을 바꾼 커밋은 같은 `last_committed`, 8 세션이 번갈아 쓴 1200 커밋이 간격 1000 이상), 레플리카 코디네이터가 의존성 없는 트랜잭션을 `replica_parallel_workers`(4) 에 나눠 준다. `replica_preserve_commit_order=ON` 이면 커밋 순서는 소스와 같다.
- `SET GLOBAL replica_parallel_workers = 1` 은 돌고 있는 applier 엔 적용되지 않고 `STOP/START REPLICA SQL_THREAD` 뒤 워커 수가 바뀐다.

### 반동기 복제
| 단계 | 관찰 |
|---|---|
| 양쪽 플러그인 ON(레플리카는 IO 스레드 재시작) | `Rpl_semi_sync_source_clients 1`, `Rpl_semi_sync_source_status ON`, 커밋마다 `yes_tx` +1, 수 ms |
| 레플리카 컨테이너 stop 뒤 커밋 | **3.0초** 기다린 뒤 성공, 에러 로그 `Timeout waiting for reply of binlog … Semi-sync replication switched OFF`, `no_tx` +1, status OFF |
| 그 다음 커밋 | 기다리지 않는다 (비동기) |
| 레플리카 복귀 | `SET GLOBAL rpl_semi_sync_replica_enabled` 은 재시작에 날아가 **비동기 레플리카로 돌아온다** → 다시 켜고 IO 스레드 재시작 → 커밋 하나가 ack 되면 `switched ON` |

- `rpl_semi_sync_source_wait_point=AFTER_SYNC`(기본, lossless: binlog sync 뒤 ack 를 기다리고 나서 엔진 커밋) vs `AFTER_COMMIT`. `rpl_semi_sync_source_wait_for_replica_count=1`, `wait_no_replica=ON`(레플리카가 0 이어도 timeout 까지 기다린다 — 위 3초).

### 복제 필터와 "기본 DB" 함정
- `CHANGE REPLICATION FILTER REPLICATE_IGNORE_DB = (x)` 는 동적(재시작하면 사라짐, `replication_applier_filters.CONFIGURED_BY = CHANGE_REPLICATION_FILTER`), SQL 스레드를 멈추고 바꾼다.
- `REPLICATE_IGNORE_DB` 는 문장 기반 DDL 을 **세션의 기본 DB** 로 판정한다. `USE learn; CREATE TABLE x.t …` 는 기본 DB 가 learn 이라 무시되지 않고 레플리카가 실행하려다 `1049 Unknown database 'x'` 로 **applier 가 멈춘다**. `CREATE/DROP DATABASE x` 는 문장 안의 DB 로 판정해 무시되고, ROW 이벤트는 실제 테이블의 DB 로 판정해 무시된다. 무시된 트랜잭션의 GTID 는 빈 트랜잭션으로 실행된 것이 되어 GTID 집합은 어긋나지 않는다. 테이블 단위는 `REPLICATE_WILD_IGNORE_TABLE`.

### 충돌과 건너뛰기
- 레플리카에만 있는 PK 9 에 소스가 같은 PK 를 넣으면 워커가 `1062 Duplicate entry` 로 실패하고 코디네이터가 멈춘다(`Last_SQL_Errno 1062`, 다른 워커는 `3030`). receiver 는 계속 받으므로 `Retrieved_Gtid_Set` 은 늘고 `Seconds_Behind_Source` 는 NULL.
- `sql_replica_skip_counter` 는 GTID 모드에서 **경고 4016 과 함께 무시**된다(START 는 되지만 같은 트랜잭션에서 또 멈춘다). 건너뛰려면 그 GTID 로 빈 트랜잭션: `SET gtid_next='uuid:N'; BEGIN; COMMIT; SET gtid_next=AUTOMATIC; START REPLICA SQL_THREAD`. 건너뛴 행은 영영 다르니(레플리카 'replica local' vs 소스 'from source') 근본 해결은 레플리카를 다시 만드는 것.

### clone 으로 프로비저닝 (`--profile extra`, 포트 13318)
- 빈 노드에서 `SET GLOBAL clone_valid_donor_list='mysql:3306'; CLONE INSTANCE FROM 'repl'@'mysql':3306 IDENTIFIED BY …`. donor list 에 없으면 3869. 단계는 `performance_schema.clone_progress` 의 `DROP DATA → FILE COPY(408MB) → PAGE COPY → REDO COPY → FILE SYNC → RESTART → RECOVERY`, 결과는 `clone_status`(`Completed`, donor 의 binlog 위치와 `GTID_EXECUTED`).
- docker 에선 mysqld 가 PID 1 이라 자동 재시작이 안 돼 `3707 Restart server failed (mysqld is not managed by supervisor process)` 와 함께 **서버가 내려간다**(`Clone shutting down server as RESTART failed. Please start server to complete clone operation`). `docker start` 하면 복제된 데이터로 뜨고 `gtid_executed` 가 donor 와 같아진다(server_uuid 는 자기 것). 그 뒤 `CHANGE REPLICATION SOURCE … SOURCE_AUTO_POSITION=1; START REPLICA` 로 이어 받는다. 같은 방식이 Group Replication/InnoDB Cluster 의 distributed recovery.

### 승격과 errant 트랜잭션
- `STOP REPLICA; RESET REPLICA ALL` 로 채널 설정까지 지우고(`SHOW REPLICA STATUS` 빈 결과) `read_only` 를 끄면 쓸 수 있다. 그 상태에서 쓴 트랜잭션은 소스에 없는 GTID(`GTID_SUBTRACT(레플리카, 소스) = 'extra_uuid:1'`) = **errant 트랜잭션**. 되붙이면 오류 없이 이어지지만 errant 는 남고, 나중에 그 노드가 소스가 되면 다른 레플리카가 그 GTID 를 요구한다(binlog 에서 지워졌으면 1236). 승격 전 `GTID_SUBTRACT` 로 확인한다.

## 헷갈렸던 점 / 함정
- 레플리카에 `SET GLOBAL` 로 바꾼 것은 컨테이너 재시작에 날아간다(`replica_parallel_workers`, `rpl_semi_sync_replica_enabled`). 테스트는 finally 에서 되돌리고, 반동기는 복귀 뒤 다시 켠다.
- `CHANGE REPLICATION SOURCE TO SOURCE_DELAY` 와 필터 변경은 해당 스레드를 멈춰야 한다. `STOP REPLICA` 는 `replication_applier_status_by_worker` 통계를 지운다.
- `q1("SHOW GRANTS")` 는 문자열이라 `[0]` 을 붙이면 첫 글자다.
- 여러 테스트 세션이 겹치면 남은 `learn_NN_*` DB 가 레플리카/clone 에 따라간다. clone 전에 소스를 정리한다.

## 오해 → 실제
- 오해: 반동기에서 레플리카가 죽으면 소스 커밋이 멈춘 채로 있다. → 실제: timeout(3초) 뒤 비동기로 내려가 커밋이 성공하고 그 다음 커밋은 기다리지 않는다 (`test_semisync_waits_for_ack_then_falls_back_to_async`).
- 오해: 레플리카가 돌아오면 반동기도 저절로 ON 이 된다. → 실제: 레플리카 쪽 플러그인 설정이 날아가 비동기로 붙는다. 다시 켜고 커밋 하나가 ack 되어야 ON (같은 테스트).
- 오해: `REPLICATE_IGNORE_DB = (x)` 면 `CREATE TABLE x.t` 도 무시된다. → 실제: 기본 DB 기준이라 레플리카가 실행하려다 1049 로 멈춘다 (`test_replicate_ignore_db_filter_and_its_default_database_trap`).
- 오해: GTID 모드에서 `sql_replica_skip_counter` 를 쓰면 START REPLICA 가 1858 로 거부된다. → 실제: SET 에 경고 4016, START 는 성공, 카운터는 0 이 되고 아무것도 건너뛰지 않는다 (`test_duplicate_key_stops_applier_and_empty_transaction_skips_it`).
- 오해: clone 은 docker 에서도 완료 뒤 스스로 재시작한다. → 실제: 3707 과 함께 서버가 내려가고 `docker start` 가 필요하다 (`test_clone_provisions_a_new_node_that_joins_with_gtid`).

## 대응 테스트
- [tests/test_11_replication.py](../tests/test_11_replication.py)

## 참고
- 복제 구성/GTID auto-position: https://dev.mysql.com/doc/refman/26.10/en/replication-gtids-howto.html , `CHANGE REPLICATION SOURCE TO`: https://dev.mysql.com/doc/refman/26.10/en/change-replication-source-to.html
- `SHOW REPLICA STATUS`: https://dev.mysql.com/doc/refman/26.10/en/show-replica-status.html , performance_schema 복제 표: https://dev.mysql.com/doc/refman/26.10/en/performance-schema-replication-tables.html
- 지연 복제: https://dev.mysql.com/doc/refman/26.10/en/replication-delayed.html , MTA/WRITESET: https://dev.mysql.com/doc/refman/26.10/en/replication-options-replica.html#sysvar_replica_parallel_workers
- 반동기: https://dev.mysql.com/doc/refman/26.10/en/replication-semisync.html , 상태 변수: https://dev.mysql.com/doc/refman/26.10/en/replication-semisync-monitoring.html
- 필터 평가 규칙(DB 수준): https://dev.mysql.com/doc/refman/26.10/en/replication-rules-db-options.html , `CHANGE REPLICATION FILTER`: https://dev.mysql.com/doc/refman/26.10/en/change-replication-filter.html
- 트랜잭션 건너뛰기: https://dev.mysql.com/doc/refman/26.10/en/replication-problems.html , `sql_replica_skip_counter`: https://dev.mysql.com/doc/refman/26.10/en/replication-options-replica.html#sysvar_sql_replica_skip_counter
- clone 플러그인: https://dev.mysql.com/doc/refman/26.10/en/clone-plugin-remote.html , 복제용: https://dev.mysql.com/doc/refman/26.10/en/clone-plugin-replication.html
- errant 트랜잭션/페일오버: https://dev.mysql.com/doc/refman/26.10/en/replication-gtids-failover.html
