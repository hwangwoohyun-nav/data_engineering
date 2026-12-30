# 04. redo, doublewrite, binlog 2PC 와 크래시 복구

한 줄 요약: InnoDB 는 페이지를 바로 쓰지 않고 **redo 로그(`#innodb_redo/#ib_redoN`) 에 먼저 기록**하고 커밋 때 fsync 한다(`innodb_flush_log_at_trx_commit=1`). 더티 페이지는 나중에 page cleaner 가 **doublewrite 파일을 거쳐** 데이터 파일에 쓰고, 그만큼 **체크포인트** 가 전진한다. 비정상 종료 뒤엔 체크포인트부터 redo 를 다시 적용하고(커밋된 것 복원), 미커밋 트랜잭션은 undo 로 되돌리며, binlog 가 켜져 있으면 **내부 XA(2PC)** 로 "prepared 인데 binlog 에 있는" 트랜잭션은 커밋한다. 프로세스만 죽는 crash 에선 `flush_log_at_trx_commit` 이 0/2 여도 거의 안 잃지만, 디스크까지 못 간 커밋이 있으면 **binlog/레플리카와 조용히 갈라진다**.

## 핵심 개념

### redo 로그 파일과 LSN
- `innodb_redo_log_capacity`(128MB) 를 32 로 나눈 크기의 파일 `#innodb_redo/#ib_redoN` 들. 쓰고 있는 것들은 `performance_schema.innodb_redo_log_files`(START_LSN~END_LSN 이 이어지고 마지막만 `IS_FULL=0`) 에 보이고, 나머지는 `#ib_redoN_tmp` 예비 파일이다. `SET GLOBAL innodb_redo_log_capacity = 64M` 은 재시작 없이 파일 크기(2MB) 를 바꾼다(`Innodb_redo_log_resize_status`, `Innodb_redo_log_capacity_resized`). 되돌려도 쓰던 파일은 옛 크기로 남는다.
- LSN 3종: `Innodb_redo_log_current_lsn`(마지막으로 만든 redo 바이트) ≥ `flushed_to_disk_lsn`(fsync 된 곳) ≥ `checkpoint_lsn`(이 앞은 데이터 파일에 다 반영됐다). `SHOW ENGINE INNODB STATUS` LOG 절의 `Log sequence number`/`Log flushed up to`/`Last checkpoint at` 과 같다. `current − checkpoint` 가 **checkpoint age**(`INNODB_METRICS.log_lsn_checkpoint_age`) 로, 복구 때 다시 적용해야 할 양이자 redo 용량 안에 있어야 하는 양이다.
- 50000행 × 200바이트 INSERT 는 redo 10MB+ 를 만들고 더티 페이지 수백 장을 남긴다. 유휴 상태에선 page cleaner 가 몇 초 안에 다 flush 하고 checkpoint age 가 0 이 된다. `performance_schema.log_status` 는 LSN·체크포인트·binlog 위치·gtid_executed 의 일관된 스냅샷이다(백업 도구용).

### `innodb_flush_log_at_trx_commit` 과 fsync
| 값 | 커밋 때 | 20 커밋당 `Innodb_os_log_fsyncs` 증가 |
|---|---|---|
| 1 (기본) | redo 를 쓰고 fsync | ≥ 20 |
| 2 | OS 에 쓰기만, fsync 는 1초마다 | 0~수 회 |
| 0 | 1초마다 쓰고 fsync | 0~수 회 |

- `kill -9` 로 **mysqld 프로세스만** 죽인 경우(OS 는 살아 있음) 2 는 물론 0 도 1.5초 동안의 1400~1500 커밋 중 많아야 1건(로그 버퍼에 남아 있던 마지막 것) 만 잃었다: `innodb_log_writer_threads=ON`(기본) 의 log writer 스레드가 로그 버퍼를 OS 페이지 캐시에 거의 즉시 써 두기 때문이다. 0 과 2 의 차이가 드러나려면 OS/전원 장애여야 한다.
- `innodb_log_writer_threads=OFF`(사용자 스레드가 직접 쓰는 모드) + 0 이면 진짜로 1초에 한 번만 디스크로 가서, 1.5초 동안 1789 커밋 중 1199 만 남았다(약 600 유실).

### binlog 와 내부 2PC, 그리고 유실의 후유증
- binlog 가 켜져 있으면 커밋은 InnoDB **prepare → binlog 쓰기(+ `sync_binlog=1` fsync) → InnoDB commit** 순서다. 복구 때 `Recovering after a crash using binlog` → `Starting XA crash recovery` 로 binlog 의 마지막 파일을 읽어, **InnoDB 에 prepared 로 남은 트랜잭션이 binlog 에 있으면 커밋**(`Transaction N was in the XA prepared state` → `Successfully committed 1 internal transaction(s)`) 하고 없으면 롤백한다. 응답을 못 받고 끊긴 마지막 INSERT 가 이렇게 커밋되어 "OK 받은 수 + 1" 이 되기도 한다.
- 유실 실험(writer OFF + 0) 에선 **binlog 는 sync_binlog=1 로 전부 남았고** 레플리카는 그걸 적용해 1790 행을 가진다. primary 는 1199 행인데 `gtid_executed` 는 binlog 기준이라 양쪽이 같다 → GTID 만 봐선 모르는 조용한 분기. 게다가 primary 의 AUTO_INCREMENT 카운터(8.0+ 는 redo 로 영속, 역시 마지막 flush 까지만) 가 되감기면 **레플리카에 이미 있는 id 를 다시 써서 다음 INSERT 에서 레플리카 applier 가 `1062 Duplicate entry` 로 멈춘다**(세 번 실행 중 두 번 그랬고, 한 번은 카운터가 앞서 있었다). 테스트는 `TRUNCATE` 로 양쪽을 맞춰 끝낸다(안 그러면 다음 모듈부터 복제가 서 있다).
- 그룹 커밋: 8 스레드가 80 번 커밋해도 `binlog_group_commit_sync_delay=50ms` 면 binlog fsync(`file_summary_by_event_name` 의 `wait/io/file/sql/binlog` COUNT_MISC) 가 10 번쯤이고, 혼자 커밋하면 커밋마다 1 번이다. (`Binlog_commits`/`Binlog_group_commits` 상태 변수는 26.10 에 없다.)

### doublewrite 와 체크섬
- 페이지 flush 는 `#ib_16384_0.dblwr`(배치 flush)/`#ib_16384_1.dblwr`(단일 페이지 flush) 에 먼저 쓰고 데이터 파일에 쓴다. 방금 넣은 마커 문자열이 `.ibd` 와 doublewrite 파일 양쪽에서 발견된다(`FLUSH TABLES t FOR EXPORT` 로 flush 를 강제). 부분 페이지 쓰기(torn page) 가 나면 복구 때 이 사본으로 페이지를 되살린다.
- `innochecksum`(공식 이미지엔 없어 RPM 에서 꺼냈다) 은 모든 페이지의 crc32 를 검사한다. 페이지 본문 4바이트만 바꿔도 `Fail: page 4 invalid`, 종료 코드 1.

### 크래시 복구 로그 읽기 (`docker logs`)
1. `The latest found checkpoint is at lsn = …` → `The log sequence number N in the system tablespace does not match the log sequence number M in the redo log files!`(ibdata1 의 LSN 이 체크포인트와 다르면 비정상 종료) → `Starting crash recovery.`
2. `Doing recovery: scanned up to log sequence number …` → `Applying a batch of 936 redo log records` → `Apply batch completed!` (redo 재적용)
3. `N transaction(s) which must be rolled back or cleaned up in total 50000 row operations to undo` → 서버가 뜬 뒤 백그라운드로 `Rolling back trx with id …, 50000 rows to undo` (미커밋 롤백은 서비스 시작을 막지 않는다)
4. `Recovering after a crash using binlog` → `Starting XA crash recovery...` → `Crash recovery finished in InnoDB engine. Successfully committed N internal transaction(s).` → `XA crash recovery finished.`

### 정상 종료와 `innodb_fast_shutdown`
- `docker stop`(SIGTERM) 정상 종료: `Dumping buffer pool(s)` → `Shutdown completed; log sequence number N`, 다음 기동은 `started; log sequence number N+10` 으로 이어지고 `Starting crash recovery` 가 없다. 더티 페이지 flush 와 버퍼 풀 덤프에 4~12초가 걸려 **compose 기본 유예 10초를 넘기면 SIGKILL 이 되어 crash 복구로 뜬다**(그래서 테스트는 `docker stop -t 120`).
- `innodb_fast_shutdown=2` 는 redo 만 flush 하고 버퍼 풀을 안 쓴다: `MySQL has requested a very fast shutdown without flushing the InnoDB buffer pool` → 다음 기동에 crash 복구(redo 적용) 를 한다. 데이터는 안 잃는다. 0 은 purge/change buffer 머지까지 끝내는 느린 종료(업그레이드 전).

### `innodb_force_recovery`
- `SET PERSIST_ONLY innodb_force_recovery = 1` 뒤 재시작하면 `!!! innodb_force_recovery is set to 1 !!!` 로 뜨고 INSERT/UPDATE/DELETE 는 `1881 Operation not allowed when innodb_force_recovery > 0`. SELECT(덤프) 는 되고 `CREATE/DROP TABLE` 같은 DDL 은 막지 않는다(손상 테이블을 치우는 용도). 값이 커질수록(최대 6) 더 많은 복구 단계를 건너뛰며 4 이상은 데이터 파일을 영구 손상시킬 수 있다.

## 헷갈렸던 점 / 함정
- `docker compose restart` 는 유예 10초라 "정상 종료" 실험이 아니다. 실제로 crash 복구 로그가 나왔다.
- crash 뒤 모듈 연결이 죽으므로 테스트마다 `connect(db)` 로 새로 붙는다. 스레드가 쓰는 연결은 `join` 한 뒤에 닫는다.
- doublewrite 마커는 다른 더티 페이지의 배치 flush 가 슬롯을 덮어쓰면 안 보인다. 더티 페이지가 0 인 상태에서 넣고 바로 flush 한다.
- 레플리카를 망가뜨리는 실험(유실) 은 반드시 양쪽을 맞춰 끝낸다. 한 번 1062 로 멈춘 applier 는 다음 모듈의 `CREATE DATABASE` 도 못 받아 "Unknown database" 로 이어진다. 복구는 레플리카에서 `sql_log_bin=0`, `super_read_only=0` 으로 충돌 행을 지우고 `START REPLICA`.

## 오해 → 실제
- 오해: `innodb_flush_log_at_trx_commit=0` 에서 커밋 직후 `kill -9` 하면 마지막 1초 분을 잃는다. → 실제: log writer 스레드가 OS 캐시에 바로 써 두어 프로세스 crash 로는 많아야 마지막 1건이다(1500/1500, 1408/1409). 잃으려면 `innodb_log_writer_threads=OFF` 거나 OS 장애여야 한다 (`test_kill9_with_flush_2_or_0_loses_nothing_when_os_survives`, `test_flush_0_without_log_writer_threads_loses_commits_while_binlog_and_replica_keep_them`).
- 오해: 그룹 커밋은 `Binlog_commits`/`Binlog_group_commits` 로 본다. → 실제: 26.10 에 그 상태 변수가 없다. binlog 파일의 sync 횟수(`file_summary_by_event_name` COUNT_MISC) 로 봤다 (`test_group_commit_syncs_binlog_once_per_group`).
- 오해: `docker compose restart` 는 정상 종료다. → 실제: 유예 10초를 넘겨 SIGKILL 되어 `Starting crash recovery` 가 나왔다 (`test_clean_shutdown_vs_fast_shutdown_2` 는 `docker stop -t 120`).
- 오해: `innodb_force_recovery=1` 은 InnoDB 를 완전 읽기 전용으로 만든다. → 실제: DML 만 1881 로 막고 `CREATE/DROP TABLE` 은 된다 (`test_force_recovery_blocks_dml_but_not_ddl`).
- 오해: 유실 뒤에도 primary 는 그냥 "행이 몇 개 없는" 상태로 계속 간다. → 실제: AUTO_INCREMENT 카운터까지 되감기면 레플리카와 id 가 충돌해 다음 INSERT 부터 복제가 1062 로 멈춘다(실행에 따라 카운터가 앞서 있기도 하다) (`test_flush_0_without_log_writer_threads_…`).
- 오해: `#innodb_redo` 디렉터리엔 항상 32 개 파일이 있다. → 실제: 용량을 바꾼 직후엔 10개처럼 적을 수 있다(예비 `_tmp` 파일은 천천히 채워진다). 활성 파일만 `innodb_redo_log_files` 로 본다 (`test_redo_log_capacity_resizes_online`).

## 대응 테스트
- [tests/test_04_redo_recovery.py](../tests/test_04_redo_recovery.py)

## 참고
- redo 로그·`innodb_redo_log_capacity`·상태 변수: https://dev.mysql.com/doc/refman/26.10/en/innodb-redo-log.html
- `innodb_flush_log_at_trx_commit`: https://dev.mysql.com/doc/refman/26.10/en/innodb-parameters.html#sysvar_innodb_flush_log_at_trx_commit , `innodb_log_writer_threads`: https://dev.mysql.com/doc/refman/26.10/en/innodb-parameters.html#sysvar_innodb_log_writer_threads
- 체크포인트: https://dev.mysql.com/doc/refman/26.10/en/innodb-checkpoints.html , doublewrite: https://dev.mysql.com/doc/refman/26.10/en/innodb-doublewrite-buffer.html
- 크래시 복구(redo/undo/binlog XA): https://dev.mysql.com/doc/refman/26.10/en/innodb-recovery.html , `innodb_force_recovery`: https://dev.mysql.com/doc/refman/26.10/en/forcing-innodb-recovery.html
- binlog 그룹 커밋 변수: https://dev.mysql.com/doc/refman/26.10/en/replication-options-binary-log.html#sysvar_binlog_group_commit_sync_delay , `sync_binlog`: https://dev.mysql.com/doc/refman/26.10/en/replication-options-binary-log.html#sysvar_sync_binlog
- `innodb_fast_shutdown`: https://dev.mysql.com/doc/refman/26.10/en/innodb-parameters.html#sysvar_innodb_fast_shutdown , `innochecksum`: https://dev.mysql.com/doc/refman/26.10/en/innochecksum.html
- `performance_schema.log_status`: https://dev.mysql.com/doc/refman/26.10/en/performance-schema-log-status-table.html , `innodb_redo_log_files`: https://dev.mysql.com/doc/refman/26.10/en/performance-schema-innodb-redo-log-files-table.html
