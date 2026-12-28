# 11. 물리 복제: 스트리밍 복제와 standby

한 줄 요약: 물리 standby 는 `pg_basebackup` 으로 복사한 데이터 디렉터리에 `standby.signal` 을 두고, walreceiver 가 primary 의 walsender 에서 WAL 을 받아 계속 replay 하는 **읽기 전용 복사본** 이다. 물리 replication slot 은 standby 가 끊겨도 WAL 을 지우지 않게 하고(`max_slot_wal_keep_size` 상한), 복구 충돌은 `max_standby_streaming_delay` 뒤 쿼리를 취소하며(`hot_standby_feedback` 으로 피하면 primary 가 bloat), 동기 복제는 standby 가 응답할 때까지 커밋을 **안 보이게** 붙든다. 승격하면 timeline 이 갈리고 옛 primary/다른 standby 는 다시 만들어야 한다.

## 핵심 개념

### standby 만들기와 상태
- `pg_basebackup -R -C -S standby1 -X stream` (scripts/standby-entrypoint.sh): `-R` 이 `postgresql.auto.conf` 에 `primary_conninfo`/`primary_slot_name` 을 쓰고 `standby.signal` 을 만든다. `backup_manifest` 도 남는다. 같은 `system_identifier`(`pg_control_system()`), 같은 timeline 1.
- standby: `pg_is_in_recovery() = true`, `pg_stat_wal_receiver`(status streaming, slot_name, conninfo 는 비밀번호 마스킹). primary: `pg_stat_replication`(application_name 기본 `walreceiver`, state streaming, sync_state async, sent/write/flush/replay_lsn + `*_lag` interval). `pg_wal_lsn_diff(sent_lsn, replay_lsn)` 가 0 이면 따라잡은 것. standby 의 `pg_last_xact_replay_timestamp()` 로 "몇 초 전 커밋까지 적용됐나".
- 복제 연결은 pg_hba 의 가상 데이터베이스 `replication` 규칙(`host replication all all scram-sha-256`) 을 타고 `REPLICATION` 속성 역할이어야 한다(없으면 `permission denied to start WAL sender`). psycopg 로도 `replication="database"` 로 붙어 `IDENTIFY_SYSTEM` 을 실행할 수 있고, 붙는 순간 `pg_stat_replication` 에 `startup` 상태로 보인다.
- standby 의 `max_connections`/`max_prepared_transactions`/`max_worker_processes`/`max_locks_per_transaction` 은 **primary 이상** 이어야 복구를 받아 준다(낮으면 기동 거부 — 0장 설치 때 겪음).

### 읽기 전용
- hot standby 에선 SELECT 만 된다. INSERT/CREATE TABLE/**CREATE TEMP TABLE** 도 `25006 cannot execute ... in a read-only transaction`, `nextval` 불가, `VACUUM`/`pg_current_xact_id()` 는 `during recovery`, `BEGIN READ WRITE` 는 `0A000`. `transaction_read_only = on` 이 강제.
- `recovery_min_apply_delay = 3s` 면 WAL 은 바로 **받되(receive) 커밋 적용(replay) 만 늦춘다**(`pg_last_wal_receive_lsn ≥ pg_last_wal_replay_lsn`). 실수 DROP 을 되돌릴 "지연 standby" 용.

### 물리 슬롯과 WAL 보존
- standby 를 멈추면 슬롯이 `active = false` 가 되고 `restart_lsn` 이 멈춘다. 그동안 primary 가 쓴 WAL(70MB) 은 체크포인트가 두 번 지나도 `pg_ls_waldir()` 에 남아 있다(가장 오래된 세그먼트 ≤ `pg_walfile_name(restart_lsn)`), `safe_wal_size` 가 그만큼 줄어든다. 다시 켜면 받아서 따라잡고 `restart_lsn` 이 전진한다.
- `max_slot_wal_keep_size = 1GB`(기본 −1 = 무제한) 를 넘기면 `wal_status = lost` 가 되어 standby 는 재생성해야 한다. 슬롯 없이(`primary_slot_name` 없이) 운영하면 `wal_keep_size` 만큼만 보존돼 끊긴 standby 가 못 따라올 수 있다. **끊긴 standby 의 슬롯을 방치하면 primary 디스크가 찬다** — 모니터링 필수.

### 복구 충돌과 hot_standby_feedback
- standby 의 REPEATABLE READ 트랜잭션이 스냅샷을 쥔 채로 primary 에서 DELETE + VACUUM 이 죽은 행을 지우면, 그 WAL 을 적용해야 하는 standby 는 `max_standby_streaming_delay`(기본 30s, 테스트 2s) 만큼 기다린 뒤 쿼리를 취소한다: `40001 canceling statement due to conflict with recovery`(idle in transaction 이면 `57P01` 연결 종료). `pg_stat_database_conflicts.confl_snapshot` 이 는다.
- `hot_standby_feedback = on`(sighup) 이면 standby 의 xmin 이 primary 로 전달돼(10초 주기) VACUUM 이 그 행을 못 지운다 → 충돌 없음, 대신 primary 에 `n_dead_tup` 이 남는 **bloat**. **슬롯을 쓰면 이 xmin 은 `pg_stat_replication.backend_xmin` 이 아니라 `pg_replication_slots.xmin` 에 기록된다**(공식 문서: 슬롯 사용 시 backend_xmin 은 null). 스냅샷이 없으면 xmin 도 NULL.

### 동기 복제
- `synchronous_standby_names = 'walreceiver'`(standby 의 application_name, sighup) → `sync_state = sync`. 커밋은 standby 가 WAL 을 flush 할 때까지(`synchronous_commit = on`) 돌아오지 않는다.
- standby 가 죽으면 **커밋이 `IPC / SyncRep` 대기로 멈추고, 그동안 다른 세션에도 그 행이 안 보인다**(WAL 은 로컬에 flush 됐지만 트랜잭션 종료가 미뤄진 상태). 세션에서 `SET synchronous_commit = local` 로 빠져나갈 수 있고, `synchronous_standby_names` 를 비우고 reload 하면 기다리던 커밋이 풀리며 그제야 보인다(`pg_cancel_backend` 도 경고와 함께 로컬 커밋). standby 하나로 동기 복제를 하면 standby 장애 = 쓰기 장애이므로 `ANY 1 (s1, s2)` 처럼 여럿.

### 승격
- `pg_promote()`(또는 `pg_ctl promote`) → `pg_is_in_recovery() = false`, `standby.signal` 삭제, 새 **timeline 2**(`pg_walfile_name` 이 `00000002…`, `pg_wal/00000002.history`; `pg_control_checkpoint().timeline_id` 는 다음 체크포인트 때 갱신). 이제 두 클러스터가 갈라져 각자 쓸 수 있다.
- 옛 primary 의 슬롯은 inactive 로 남아 WAL 을 계속 잡는다(지우거나 새 standby 가 재사용). 갈라진 standby 를 다시 standby 로 쓰려면 `pg_basebackup` 으로 재생성(`conftest.recreate_standby()`) 하거나 `pg_rewind`. 재생성하면 승격된 쪽에 쓴 행은 사라진다.

## 헷갈렸던 점 / 함정
- standby 를 껐다 켜면 그 전 연결은 `terminating connection due to administrator command` 로 죽는다. 테스트의 standby 연결은 함수 스코프로.
- `ALTER SYSTEM` 은 standby 에서도 되지만 트랜잭션 블록 안에선 안 된다(`psql -c "A; B"` 는 한 트랜잭션).
- `recreate_standby()` 는 `docker compose rm -sf` + 볼륨 삭제 + `up -d --wait` 로 1분쯤 걸린다. compose 프로젝트 이름이 디렉터리명(`postgres_pg-standby-data`) 이다.

## 오해 → 실제
- 오해: 동기 커밋이 standby 를 기다리는 동안에도 다른 세션은 그 행을 본다(로컬엔 커밋됐으니). → 실제: 안 보인다. 대기가 풀려야 보인다 (`test_synchronous_commit_waits_for_standby`).
- 오해: hot_standby_feedback 의 xmin 은 `pg_stat_replication.backend_xmin` 에 보인다. → 실제: 슬롯을 쓰면 `pg_replication_slots.xmin` 에만 (`test_snapshot_conflict_cancels_standby_query_unless_feedback`).
- 오해: 승격 직후 `pg_control_checkpoint().timeline_id` 가 2 다. → 실제: 1. `pg_walfile_name` 은 바로 2, control 파일은 체크포인트 뒤 (`test_promote_creates_new_timeline_and_standby_must_be_rebuilt`).
- 오해: REPLICATION 없는 역할의 오류는 `must be superuser or replication role to start walsender` 다. → 실제(19): `permission denied to start WAL sender` (`test_replication_connection_requires_replication_role`).
- 오해: standby 가 꺼진 동안 WAL 세그먼트 **개수** 가 는다. → 실제: 미리 만들어 둔 여유 세그먼트에 쓰므로 개수는 그대로일 수 있다. 보존의 증거는 "가장 오래된 세그먼트 ≤ restart_lsn 세그먼트" (`test_physical_slot_retains_wal_while_standby_is_down`).
- 나머지(standby.signal/auto.conf, 읽기 전용 오류들, 지연 적용 3초, 슬롯 inactive·restart_lsn 고정, 충돌 취소 40001·confl_snapshot, feedback 으로 n_dead_tup 잔류, SyncRep 대기·local 우회, timeline 2·history 파일·재생성 후 3001 소실) 는 예측대로.

## 대응 테스트
- [tests/test_11_streaming_replication.py](../tests/test_11_streaming_replication.py) (standby `:15441` 가 없으면 skip; 마지막 테스트가 standby 를 승격하고 다시 만든다)

## 참고
- 고가용성/스트리밍 복제/hot standby/복구 충돌: https://www.postgresql.org/docs/19/warm-standby.html , https://www.postgresql.org/docs/19/hot-standby.html
- 복제 설정(hot_standby_feedback, max_standby_streaming_delay, recovery_min_apply_delay, synchronous_standby_names, max_slot_wal_keep_size): https://www.postgresql.org/docs/19/runtime-config-replication.html
- `pg_stat_replication`/`pg_stat_wal_receiver`/`pg_stat_database_conflicts`: https://www.postgresql.org/docs/19/monitoring-stats.html , `pg_replication_slots`: https://www.postgresql.org/docs/19/view-pg-replication-slots.html
- pg_basebackup: https://www.postgresql.org/docs/19/app-pgbasebackup.html , 복제 프로토콜(IDENTIFY_SYSTEM): https://www.postgresql.org/docs/19/protocol-replication.html
- `pg_promote`/복구 제어 함수: https://www.postgresql.org/docs/19/functions-admin.html#FUNCTIONS-RECOVERY-CONTROL , pg_rewind: https://www.postgresql.org/docs/19/app-pgrewind.html
