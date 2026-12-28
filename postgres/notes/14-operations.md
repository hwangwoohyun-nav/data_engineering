# 14. 운영과 관찰: 통계 뷰, 백업/PITR, 권한

한 줄 요약: 세션은 `pg_stat_activity`(state/wait_event) 로 보고 `pg_cancel_backend`(문장) / `pg_terminate_backend`(연결) 과 타임아웃으로 정리한다. 설정은 `pg_settings.context` 가 "언제 바뀌나" 를 말해 주고(`user`/`superuser`/`sighup`/`postmaster`), `ALTER SYSTEM` + reload 뒤 `pending_restart` 로 확인한다. 백업은 논리(pg_dump/pg_restore) 와 물리(pg_basebackup, 17+ 증분 + `pg_combinebackup`) 가 있고, **PITR = 베이스 백업 + 아카이브된 WAL + `recovery_target_time`** 으로 실수로 DROP 한 테이블을 되살린다. 권한은 역할(그룹)·열 단위 GRANT·DEFAULT PRIVILEGES·소유권으로, 행 단위는 RLS 정책으로 제한한다.

## 핵심 개념

### 세션 관찰과 종료
- `pg_stat_activity`: `state`(active / idle / **idle in transaction** — 트랜잭션을 열어 둔 채 노는 세션, `xact_start`·`backend_xmin` 이 잡혀 VACUUM 과 잠금을 막는다), `wait_event_type/wait_event`(`Timeout/PgSleep`, `Lock/relation`, `IPC/SyncRep`, `IO/...`), `query`, `backend_type`(client backend 외에 checkpointer·walwriter·autovacuum launcher·io worker 등).
- `pg_cancel_backend(pid)` 는 현재 문장만 취소(`57014 canceling statement due to user request`, 연결은 idle 로 남음), `pg_terminate_backend(pid)` 는 연결을 끊는다. 자동 정리: `idle_in_transaction_session_timeout`(`25P03`), `statement_timeout`(`57014 ... due to statement timeout`), `lock_timeout`(5장).
- 누적 통계: `pg_stat_user_tables`(seq_scan/idx_scan/n_tup_*/n_live_tup/n_dead_tup/last_autovacuum), `pg_stat_database`(xact_commit/tup_*/blks_hit/temp_*/deadlocks), `pg_statio_*`, `pg_stat_io`. 15+ 는 공유 메모리에 있고 트랜잭션 끝에 flush(`pg_stat_force_next_flush()`). `pg_stat_reset_single_table_counters(oid)` 는 하나만, `pg_stat_reset()` 은 DB 전체(autovacuum 판단 기준도 지워지므로 신중히; `stats_reset` 시각).

### 로그와 설정
- `log_min_duration_statement = 0`(superuser 컨텍스트, 세션 SET 가능) → `duration: 1.234 ms  statement: ...`. `log_lock_waits`(5장), `log_temp_files`(10장), `log_checkpoints`(4장), `auto_explain`(7장) 을 함께 쓴다.
- `pg_settings.context`: `user`(누구나 SET), `superuser`, `sighup`(`pg_reload_conf()`), `postmaster`(재시작; `SET` 하면 `55P02 cannot be changed without restarting`). `ALTER SYSTEM SET` 은 `postgresql.auto.conf` 에 쓰고(`pg_file_settings` 의 `applied` 는 reload 로 적용 가능한지), reload 뒤 postmaster 값은 `pending_restart = true` 로 남는다. `pg_hba_file_rules.error` 가 NULL 이 아니면 hba 파일이 깨진 것.
- 확장: `pg_available_extensions` → `CREATE EXTENSION` → `pg_extension`. 소속 객체는 `pg_depend(deptype = 'e')` 로 묶여 따로 못 지우고(`2BP01`) `DROP EXTENSION` 이 다 지운다. 없는 확장은 `0A000 extension "x" is not available`(패키지를 깔아야).

### 백업 3종
- **pg_dump**(논리): 한 스냅샷의 SQL/custom 아카이브. `-Fc` 는 압축 + 선택 복원(`pg_restore -l` 목차, `-L`), `--schema-only`/`--data-only`/`--column-inserts`(기본은 COPY). 이미 있으면 `relation already exists` 오류(`--clean --if-exists`). 버전 간 이동·일부 테이블 복원에 쓰고, PITR 은 안 된다.
- **pg_basebackup**(물리): 데이터 디렉터리 복사 + `-X stream` 으로 그동안의 WAL + `backup_manifest`(`pg_verifybackup`). 17+ **증분**: `summarize_wal = on`(`pg_wal/summaries/`) 이면 `--incremental=<이전 manifest>` 로 바뀐 블록만 받는다 — 안 바뀐 20MB 테이블은 `INCREMENTAL.<relfilenode>` 헤더 파일(< 100KB), 새 테이블은 통째. 복원 전에 `pg_combinebackup full incr -o combined` 로 합쳐 다시 전체 백업을 만든다.
- **PITR**: (1) 베이스 백업, (2) `archive_mode = on` + `archive_command` 로 WAL 아카이브(이 레포는 `/var/lib/postgresql/archive`), (3) 복원할 데이터 디렉터리에 `recovery.signal` + `restore_command = 'cp .../%f %p'` + `recovery_target_time = '<DROP 직전>'` + `recovery_target_action = promote`, (4) 기동하면 `starting point-in-time recovery to ...` → `recovery stopping before commit of transaction ...` → 새 timeline 2 로 승격. 거기서 `pg_dump -t precious` 로 꺼내 운영에 되돌린다. 마지막 세그먼트는 `pg_switch_wal()` 로 끝내야 아카이브된다(`pg_stat_archiver.last_archived_wal`). 복구 인스턴스도 standby 처럼 `max_prepared_transactions` 등이 primary 이상이어야 한다(`recovery aborted because of insufficient parameter settings`).
- 아카이브는 무한히 자란다(이 레포는 5GB 까지 쌓였었다). 가장 오래된 베이스 백업의 `backup_label` 의 `START WAL LOCATION ... (file X)` 보다 앞선 세그먼트는 `pg_archivecleanup <dir> X` 로 지운다(356 → 21 파일; `*.backup` 히스토리는 남긴다).

### 역할과 권한
- 역할은 사용자이자 그룹(`CREATE ROLE analyst NOLOGIN`, `CREATE ROLE alice LOGIN ... IN ROLE analyst`, `pg_has_role`). 권한은 객체별·**열 단위** 까지(`GRANT SELECT (id, amount) ON sales TO analyst`; `has_table_privilege` false 여도 `has_column_privilege` true). 없으면 `42501 permission denied for table`.
- 15+ 는 `public` 스키마의 CREATE 가 PUBLIC 에서 회수돼 일반 역할은 `permission denied for schema public`. **`ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public GRANT SELECT ON TABLES TO analyst`** 는 "앞으로 postgres 가 만들" 테이블에만 적용되고 기존 테이블은 `GRANT ... ON ALL TABLES IN SCHEMA`.
- 소유자는 DDL 을 할 수 있고(`ALTER TABLE ... OWNER TO alice`), 객체를 소유한 역할은 `DROP ROLE` 이 `2BP01` 로 막힌다 → `REASSIGN OWNED BY alice TO postgres; DROP OWNED BY alice; DROP ROLE alice`.
- **RLS**: `ENABLE ROW LEVEL SECURITY` 만 하면 정책이 없어 기본 거부(소유자/superuser 는 우회, `FORCE` 하면 소유자도 적용되지만 `BYPASSRLS` superuser 는 여전히 우회). `CREATE POLICY own ON docs USING (owner = current_user)`: USING 은 보이는 행, WITH CHECK(생략 시 USING 과 같음) 는 쓸 수 있는 행(`42501 new row violates row-level security policy`). 남의 행 UPDATE/DELETE 는 오류가 아니라 **0 행**. PERMISSIVE 정책끼리는 OR, `AS RESTRICTIVE` 는 AND. `FOR SELECT TO carol` 처럼 명령·역할별. 정책은 플랜에 `Filter` 로 붙어 사용자 조건보다 먼저 평가된다(leakproof 함수만 앞에 올 수 있어 정보 누출을 막는다). `pg_policies`.
- `pg_hba.conf` 는 **첫 매치 규칙** 이 이긴다(컨테이너 소켓 `local ... trust`, 외부 `host all all all scram-sha-256`). 틀린 비밀번호와 없는 역할 모두 `password authentication failed for user`(존재 여부를 숨김, 서버 로그엔 이유). 비밀번호는 `password_encryption = scram-sha-256` 해시로 `pg_shadow`/`pg_authid` 에. 운영은 `hostssl` + `pg_stat_ssl`.

## 헷갈렸던 점 / 함정
- `pg_file_settings.applied` 는 "적용됐다" 가 아니라 "reload 로 적용 가능" 이다. 실제 적용은 `pg_settings` 와 `pending_restart` 로.
- 18+ 는 NOT NULL 도 `pg_constraint` 에 들어가므로 PK 를 찾을 땐 `contype = 'p'`.
- `pg_basebackup -X stream` 의 pg_wal(16MB+) 때문에 전체/증분 크기를 통째로 비교하면 차이가 작아 보인다. `--exclude=pg_wal` 로 비교.
- `pg_switch_wal()` 의 반환값이 "끝낸 세그먼트" 의 LSN 이다. `pg_current_wal_lsn()` 은 새 세그먼트라 그 이름을 기다리면 영원히 안 온다.
- `docker exec` 로 띄운 두 번째 postgres 는 포트·소켓 디렉터리(`unix_socket_directories = '/tmp'`)·`archive_mode = off` 를 따로 줘야 운영 인스턴스와 안 부딪힌다.

## 오해 → 실제
- 오해: 복구 인스턴스는 베이스 백업의 설정만으로 뜬다. → 실제: standby 와 같은 "primary 이상" 규칙(`max_prepared_transactions`) 에 걸려 `recovery aborted` (`test_pitr_restores_dropped_table_to_a_point_in_time`).
- 오해: 없는 역할로 접속하면 `role "ghost" does not exist`. → 실제: `password authentication failed for user "ghost"` (`test_pg_hba_and_authentication_errors`).
- 오해: `DROP ROLE` 오류에 소유 객체 이름이 나온다. → 실제: 다른 DB 의 객체는 `1 object in database ...` 로만 (`test_roles_privileges_default_privileges_and_ownership`).
- 오해: RLS Filter 는 정책 순서대로 `(owner = CURRENT_USER) AND (body <> 'b2')`. → 실제: 플래너가 재배열한다 (`test_row_level_security`).
- 오해: `CREATE EXTENSION nope` 는 `58P01`(파일 없음). → 실제: `0A000` (`test_extensions`).
- 나머지(PgSleep/cancel 57014/terminate/25P03/statement_timeout, 통계 reset, context 와 pending_restart, pg_dump 목차/재복원 오류, 증분 백업·combine, PITR 로 10행 복원·timeline 2, 열 단위 GRANT·DEFAULT PRIVILEGES 비소급·public CREATE 회수, RLS 기본 거부·42501·0 행·permissive OR/restrictive AND·FORCE, hba 첫 매치·scram) 는 예측대로.

## 대응 테스트
- [tests/test_14_operations.py](../tests/test_14_operations.py)

## 참고
- `pg_stat_activity`/누적 통계/리셋: https://www.postgresql.org/docs/19/monitoring-stats.html , 서버 신호 함수(cancel/terminate): https://www.postgresql.org/docs/19/functions-admin.html#FUNCTIONS-ADMIN-SIGNAL
- 설정 방법과 ALTER SYSTEM, `pg_settings`/`pg_file_settings`: https://www.postgresql.org/docs/19/config-setting.html , https://www.postgresql.org/docs/19/view-pg-settings.html , 로그 설정: https://www.postgresql.org/docs/19/runtime-config-logging.html
- 백업과 복원(SQL dump, 파일시스템, 연속 아카이빙과 PITR): https://www.postgresql.org/docs/19/backup.html , https://www.postgresql.org/docs/19/continuous-archiving.html , 복구 설정(restore_command, recovery_target_*): https://www.postgresql.org/docs/19/runtime-config-wal.html#RUNTIME-CONFIG-WAL-RECOVERY-TARGET
- pg_basebackup(증분): https://www.postgresql.org/docs/19/app-pgbasebackup.html , pg_combinebackup: https://www.postgresql.org/docs/19/app-pgcombinebackup.html , pg_verifybackup: https://www.postgresql.org/docs/19/app-pgverifybackup.html , pg_archivecleanup: https://www.postgresql.org/docs/19/pgarchivecleanup.html , pg_dump/pg_restore: https://www.postgresql.org/docs/19/app-pgdump.html , https://www.postgresql.org/docs/19/app-pgrestore.html
- 역할과 권한: https://www.postgresql.org/docs/19/user-manag.html , https://www.postgresql.org/docs/19/ddl-priv.html , ALTER DEFAULT PRIVILEGES: https://www.postgresql.org/docs/19/sql-alterdefaultprivileges.html , RLS: https://www.postgresql.org/docs/19/ddl-rowsecurity.html , CREATE POLICY: https://www.postgresql.org/docs/19/sql-createpolicy.html
- pg_hba.conf / 인증: https://www.postgresql.org/docs/19/auth-pg-hba-conf.html , https://www.postgresql.org/docs/19/auth-password.html , 확장: https://www.postgresql.org/docs/19/sql-createextension.html
