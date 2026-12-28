# 04. WAL: 로그 선행 기록과 복구

한 줄 요약: 모든 페이지 변경은 **먼저 WAL 레코드로 쓰이고(LSN 순서), 커밋은 COMMIT 레코드가 디스크에 flush 되는 순간** 확정된다. 데이터 파일은 나중에 체크포인터가 느긋하게 쓴다. 크래시가 나면 마지막 체크포인트의 redo 지점부터 WAL 을 재생해 "flush 된 커밋" 만 되살린다. 체크포인트 뒤 첫 페이지 수정은 페이지 이미지 전체(FPI) 를 WAL 에 남겨 torn page 를 막고, 그 WAL 을 standby(11장)·논리 복제(12장)·아카이브(PITR, 14장) 가 읽는다.

## 핵심 개념

### LSN, 세그먼트, 레코드
- `pg_lsn` 은 `상위/하위` 16진수(WAL 안의 바이트 위치). `pg_current_wal_lsn()`, `pg_wal_lsn_diff(b, a)` 로 쓰기량을 잰다 — 한 행 INSERT(+PK 인덱스 + COMMIT) 는 수백 바이트, 100 행이면 Heap INSERT 100 + Btree 100 + COMMIT.
- 세그먼트 파일은 `pg_wal/` 에 16MB(`wal_segment_size`) 로 미리 만들어진다. 이름 24자 = timeline(8) + 상위(8) + 세그먼트 번호(8), `pg_walfile_name(lsn)`, `pg_ls_waldir()`. `wal_buffers` 기본 -1 = shared_buffers/32 (128MB → 4MB).
- `pg_walinspect` 의 `pg_get_wal_records_info(start, end)`: `resource_manager`(Heap/Heap2/Btree/Transaction/XLOG), `record_type`(INSERT, HOT_UPDATE, UPDATE+INIT, LOCK, PRUNE_ON_ACCESS, COMMIT, FPI_FOR_HINT), `record_length`, `fpi_length`, `block_ref`(어느 relfilenode 의 어느 블록). `pg_get_wal_stats` 의 열 이름은 `"resource_manager/record_type"`. 컨테이너에서 `pg_waldump <segment>` 로도 읽는다.
- `pg_stat_wal`(wal_records/wal_fpi/wal_bytes) 은 누적. `track_commit_timestamp = on` 이면 `pg_xact_commit_timestamp(xid)` 로 커밋 시각.

### FPI (full page image) 와 체크포인트
- `full_page_writes = on`(기본): **체크포인트 뒤 그 페이지의 첫 수정** 레코드에 페이지 전체(빈 가운데 `hole` 은 빼고) 를 붙인다 → 거의 찬 페이지면 ~8KB, 행 몇 개인 페이지면 100B 남짓(`hole: offset 32, length 8096`). 같은 페이지의 다음 수정부터는 작은 레코드만. 그래서 체크포인트 직후 WAL 양이 튀고, `checkpoint_timeout`/`max_wal_size` 를 키우면 FPI 가 준다.
- **18+ 공식 이미지는 `data_checksums = on`** 이라 힌트 비트(2장) 만 바뀌어도 체크섬이 달라지므로 `XLOG/FPI_FOR_HINT` 레코드를 남긴다. 체크포인트 뒤 첫 SELECT 가 8KB WAL 을 만들 수 있다 (`wal_log_hints` 를 켠 것과 같은 효과).
- `wal_compression = lz4`(세션에서도 SET 가능) 면 FPI 가 압축된다(`block_ref` 에 `compression saved: N, method: lz4`): 반복 문자열 페이지가 8KB → 1.6KB. `full_page_writes` 는 sighup 항목이라 `ALTER SYSTEM` + reload 로만 바뀌고, 끄면 FPI 가 0 이 되지만 torn page 를 막을 수 없다(배터리 백업 없는 디스크에선 켜 둔다).
- 체크포인트: 더티 페이지를 전부 데이터 파일에 쓰고 `pg_control` 의 **redo 지점**(`pg_control_checkpoint().redo_lsn`, `pg_controldata` 의 `Latest checkpoint's REDO location`) 을 전진시킨다. 복구는 여기서 시작하므로 그 앞의 WAL 은 재활용/아카이브된다. `CHECKPOINT` 명령은 `pg_stat_checkpointer.num_requested`, 시간/크기 트리거는 `num_timed`.

### synchronous_commit
- `on`(기본): COMMIT 응답 전에 COMMIT 레코드까지 flush(`pg_current_wal_insert_lsn() = pg_current_wal_flush_lsn()`). `off`: 응답을 먼저 주고 walwriter 가 `wal_writer_delay`(200ms) 마다 flush → 200 건 커밋 직후엔 insert LSN 이 flush LSN 보다 앞서 있다가 곧 따라잡는다. **크래시 시 마지막 ~600ms 의 커밋이 사라질 수 있지만 일관성은 깨지지 않는다** (순서대로 사라진다). `remote_write`/`remote_apply` 는 11장 동기 복제.

### 크래시 복구
- `docker kill -s KILL` 로 postmaster 를 죽이고 다시 띄우면 로그에 `database system was interrupted` → `redo starts at` → `redo done at`. 커밋된 행은 남고(비동기 커밋 200 건도 flush 가 끝난 뒤라 남음), 커밋 안 한 INSERT 는 없다.
- 그 미커밋 트랜잭션의 xid 는 복구 뒤 `pg_xact_status` 가 **`transaction ID N is in the future`** 를 낸다: 그 xid 를 쓴 WAL 레코드가 flush 된 적이 없어 서버는 그 xid 를 배정한 적도 없는 셈이 된다 (abort 로 기록되는 게 아니다).
- 크래시 복구는 timeline 을 바꾸지 않는다(1 그대로). timeline 은 standby 승격/PITR 이 올린다.
- **UNLOGGED 테이블**: 데이터 변경이 WAL 에 안 간다(5000 행 INSERT 가 logged 60만 B vs unlogged 수 KB, `relpersistence = 'u'`). 대신 크래시 뒤 `init` 포크(빈 템플릿) 로 초기화돼 **비워진다**. standby 로도 안 간다. 임시/스테이징 적재에만.

### 아카이브
- `archive_mode = on` + `archive_command` 면 세그먼트가 꽉 차거나 `pg_switch_wal()` 로 닫힐 때 archiver 프로세스가 명령을 실행하고 `pg_wal/archive_status/<seg>.ready` → `.done`, `pg_stat_archiver.archived_count`/`last_archived_wal` 이 는다. 명령이 실패하면 `.ready` 가 쌓이고 `pg_wal` 이 커진다 (`failed_count`, 로그 `archive command failed`).
- 이 레포는 `cp` 로 데이터 볼륨 안 `/var/lib/postgresql/archive` 에 복사한다. **별도 named volume(`/archive`) 은 root 소유라 `Permission denied` 로 실패했다** — postgres 프로세스가 쓸 수 있는 경로여야 한다. 아카이브된 파일은 `pg_waldump` 로 그대로 읽힌다.

## 헷갈렸던 점 / 함정
- FPI 를 보려고 UPDATE 만 재면 엉뚱한 레코드(`FPI_FOR_HINT`, 카탈로그 페이지) 가 섞인다. 테스트는 체크포인트 전에 `SELECT count(*)` 로 힌트 비트를 미리 쓰고, `block_ref` 의 relfilenode 로 그 테이블 블록만 고른다.
- `full_page_writes` 는 세션 `SET` 이 안 된다(`cannot be changed now`). `ALTER SYSTEM` + `pg_reload_conf()`.
- 서버를 죽이는 테스트는 세션 스코프 연결을 전부 끊는다. conftest 의 `admin` 은 함수 스코프, `db` 픽스처는 매번 새 연결로 CREATE/DROP 하고 teardown 전에 `wait_server()` 한다.
- 아카이브가 안 되면 조용히 `pg_wal` 만 커진다. `pg_stat_archiver.failed_count` 와 docker 로그를 본다.

## 오해 → 실제
- 오해: 체크포인트 뒤 첫 UPDATE 의 Heap 레코드가 FPI 를 품는다. → 실제: 체크섬이 켜진 이미지라 **첫 접근의 힌트 비트 쓰기(`XLOG/FPI_FOR_HINT`) 가 먼저 페이지 이미지를 남기고** UPDATE 레코드는 FPI 없이 작다. 힌트 비트를 미리 써 두면 UPDATE 레코드가 FPI 를 품는다 (`test_full_page_writes_and_wal_compression`).
- 오해: 행 몇 개뿐인 페이지의 FPI 도 8KB 다. → 실제: 빈 가운데를 `hole` 로 빼서 100B 남짓 (`test_wal_records_for_insert_and_commit`).
- 오해: 크래시로 사라진 미커밋 xid 는 복구 뒤 `aborted` 로 보인다. → 실제: `transaction ID is in the future` 오류 — flush 된 적 없는 xid 는 배정된 적 없는 것이 된다 (`test_crash_recovery_...`).
- 나머지(lz4 로 FPI 축소, 비동기 커밋의 insert > flush LSN, 커밋 행 유지/미커밋 소실/UNLOGGED 비움, UNLOGGED 는 WAL 거의 없음, pg_switch_wal 뒤 아카이브) 는 예측대로.

## 대응 테스트
- [tests/test_04_wal.py](../tests/test_04_wal.py)

## 참고
- WAL 개요/설정/내부: https://www.postgresql.org/docs/19/wal-intro.html , https://www.postgresql.org/docs/19/wal-configuration.html , https://www.postgresql.org/docs/19/wal-internals.html
- 신뢰성과 `synchronous_commit`/`full_page_writes`: https://www.postgresql.org/docs/19/wal-reliability.html , https://www.postgresql.org/docs/19/wal-async-commit.html , https://www.postgresql.org/docs/19/runtime-config-wal.html
- pg_walinspect: https://www.postgresql.org/docs/19/pgwalinspect.html , pg_waldump: https://www.postgresql.org/docs/19/pgwaldump.html
- 체크포인트 통계 `pg_stat_checkpointer`/`pg_stat_wal`/`pg_stat_archiver`: https://www.postgresql.org/docs/19/monitoring-stats.html
- 연속 아카이빙: https://www.postgresql.org/docs/19/continuous-archiving.html
- UNLOGGED: https://www.postgresql.org/docs/19/sql-createtable.html#SQL-CREATETABLE-UNLOGGED
- The Internals of PostgreSQL ch.9 (WAL): https://www.interdb.jp/pg/pgsql09.html
