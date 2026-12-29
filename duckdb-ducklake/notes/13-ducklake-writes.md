# 13. DuckLake 쓰기와 유지보수

**한 줄 요약**: DuckLake 의 쓰기는 **카탈로그 DB 의 트랜잭션** 에 올라탄다. 여러 문장을 한 트랜잭션으로 묶으면 스냅샷 하나이고, 롤백하면 이미 써 둔 parquet 을 지운다. 파티셔닝은 `ALTER TABLE ... SET PARTITIONED BY (year(d), region)` 로 뒤늦게 바꿔도 되고(기존 파일은 그대로), 작은 파일 합치기(`ducklake_merge_adjacent_files`)·스냅샷 만료(`ducklake_expire_snapshots`)·디스크 정리(`ducklake_cleanup_old_files`)·삭제 많은 파일 재작성(`ducklake_rewrite_data_files`) 이 CALL 하나씩이다. 기존 parquet 을 복사 없이 등록(`ducklake_add_data_files`), 파일별 키로 암호화, 전역/테이블 단위 옵션(압축·파일 크기·row group) 도 된다. PK/UNIQUE/CHECK/인덱스/시퀀스는 없고, 같은 파일을 두 트랜잭션이 지우면 뒤 커밋이 충돌한다.

## 핵심 개념

### 트랜잭션 (`test_transaction_is_one_snapshot_and_rollback_deletes_files`)
- `BEGIN; CREATE TABLE a; INSERT a; CREATE TABLE b; COMMIT` → `changes_made` 가 `created_table:...a,created_table:...b,inserted_into_table:N` 인 스냅샷 **하나**. `set_option` 은 스냅샷을 만들지 않는다.
- INSERT 의 parquet 은 커밋 전에 이미 써지고 ROLLBACK 이 지운다. `CALL ducklake_set_commit_message('lake', author, message)` 를 트랜잭션 안에서 부르면 `snapshots()` 의 author/commit_message 에 남는다.

### 파티셔닝 (`test_partitioning_layout_pruning_and_repartition`)
- `SET PARTITIONED BY (year(d), region)` → `main/p/year=2026/region=eu/…parquet` hive 경로. 카탈로그엔 `ducklake_partition_column`(key index, column_id, transform `year`/`identity`) 과 파일별 `ducklake_file_partition_value`.
- `region='eu' and year(d)=2027` 은 1 파일, `d between …` 만으로도 min/max 통계로 2 파일 — 읽을 때 경로 문자열을 파싱하지 않고 **카탈로그의 파티션 값/통계** 로 거른다.
- 다시 `SET PARTITIONED BY (region)` 하면 옛 `partition_info` 는 end_snapshot 이 닫히고 새 파일만 `region=eu/` 아래로 간다(기존 파일 재작성 없음).

### 컴팩션·만료·정리 (`test_merge_adjacent_files_expire_snapshots_cleanup`)
1. 10행 INSERT 5번(인라인 off) = 파일 5개.
2. `CALL ducklake_merge_adjacent_files('lake')` → `(main, m, 5, 1)`: 50행 파일 하나를 새로 쓰고 옛 5개 항목은 `ducklake_data_file` 에서 빠져 `ducklake_files_scheduled_for_deletion` 으로 간다. 합친 파일의 begin_snapshot 은 첫 INSERT 의 것이고 **시간 여행이 계속 된다**(파일 안 행 범위에 스냅샷을 기록).
3. `CALL ducklake_expire_snapshots('lake', older_than => now())` → 최신 하나만 남고 옛 버전 조회는 `No snapshot found at version`.
4. `CALL ducklake_cleanup_old_files('lake', cleanup_all => true)`(`dry_run => true` 로 미리 보기) 가 디스크 파일을 지운다. 만료와 정리가 분리돼 있어 늦은 읽기 트랜잭션을 보호한다.

### 재작성·등록·고아 파일 (`test_rewrite_data_files_by_delete_ratio`, `test_add_existing_parquet_and_orphans`)
- 90% 를 지운 파일도 `ducklake_rewrite_data_files('lake','r')` 기본값으론 안 건드리고 `delete_threshold => 0.5` 를 주면 100행 파일로 다시 쓴다(옛 파일 end_snapshot).
- `ducklake_add_data_files('lake', 'x', '/abs/ext.parquet')` 은 복사 없이 `path_is_relative=false` 로 등록(통계도 읽어 둔다). `ducklake_delete_orphaned_files(dry_run)` 은 data_path 에 있지만 카탈로그에 없는 파일을 찾는다.

### 암호화와 옵션 (`test_encryption`, `test_options_global_and_per_table`)
- `ATTACH ... (DATA_PATH ..., ENCRYPTED)` → parquet 이 모듈러 암호화돼 pyarrow 로는 `Could not read encrypted metadata`, 키는 파일마다 카탈로그(`ducklake_list_files` 의 `data_file_encryption_key`) 에.
- `CALL lake.set_option('parquet_compression','zstd')`, `('target_file_size','100KB')`, `('parquet_row_group_size',10000)` → 100 만 행이 ≈100KB 파일 25개, 파일당 row group 5개, ZSTD. `table_name => 'a'` 를 주면 `scope TABLE` 로 테이블만 덮어쓴다. `data_inlining_row_limit` 도 같은 방식.

### 지원 범위 (`test_supported_and_unsupported_ddl`)
- 되는 것: MERGE INTO, NOT NULL, DEFAULT, VIEW, MACRO. 안 되는 것: PRIMARY KEY/UNIQUE, CHECK, 인덱스, 시퀀스(`Not implemented`).

### 격리와 충돌 (`test_snapshot_isolation_and_commit_conflict`)
- 커밋 전 변경은 다른 커넥션에 안 보인다. 서로 다른 행 INSERT 는 둘 다 커밋된다(append 는 충돌 없음). 같은 파일에서 지우는 두 트랜잭션은 뒤 커밋이 `another transaction has deleted from it` 으로 실패한다 — 낙관적 동시성, 파일 단위 충돌 감지.

## 헷갈렸던 점 / 함정
- `merge_adjacent_files` 뒤 옛 파일은 `ducklake_data_file` 에서 즉시 사라진다(스냅샷 만료 전인데도). 대신 scheduled_for_deletion 에 있고 합친 파일이 옛 스냅샷까지 대신한다.
- `target_file_size` 는 마지막 조각만 작게 남는다. 파일 크기 단정은 중앙값으로.
- `partition_id`/`data_file_id` 는 전역 카운터라 다른 테이블의 번호와 섞인다.

## 오해 → 실제
- **오해**: 롤백하면 parquet 이 고아로 남아 `delete_orphaned_files` 가 필요하다.
  **실제**: ROLLBACK 이 바로 지운다 (`test_transaction_is_one_snapshot_and_rollback_deletes_files`).
- **오해**: `rewrite_data_files` 는 삭제가 있는 파일을 다 다시 쓴다.
  **실제**: 임계 비율(기본값은 90% 삭제도 안 넘는다) 이상인 파일만, `delete_threshold` 로 조절 (`test_rewrite_data_files_by_delete_ratio`).
- **오해**: 파일을 합치면 옛 스냅샷 조회가 깨진다.
  **실제**: 합친 파일에 스냅샷 범위가 남아 만료 전까지 시간 여행이 된다 (`test_merge_adjacent_files_expire_snapshots_cleanup`).
- **오해**: 동시 INSERT 두 개 중 하나는 실패한다.
  **실제**: append 는 둘 다 커밋, 같은 파일 DELETE 만 충돌 (`test_snapshot_isolation_and_commit_conflict`).

## 대응 테스트
- [tests/test_13_ducklake_writes.py](../tests/test_13_ducklake_writes.py)

## 참고
- 파티셔닝: https://ducklake.select/docs/stable/duckdb/advanced_features/partitioning , 트랜잭션/충돌: https://ducklake.select/docs/stable/duckdb/usage/transactions , https://ducklake.select/docs/stable/duckdb/advanced_features/conflict_resolution
- 유지보수: https://ducklake.select/docs/stable/duckdb/maintenance/merge_adjacent_files , https://ducklake.select/docs/stable/duckdb/maintenance/expire_snapshots , https://ducklake.select/docs/stable/duckdb/maintenance/cleanup_of_files , https://ducklake.select/docs/stable/duckdb/maintenance/rewrite_data_files
- 기존 파일 등록: https://ducklake.select/docs/stable/duckdb/advanced_features/add_data_files , 암호화: https://ducklake.select/docs/stable/duckdb/advanced_features/encryption , 옵션: https://ducklake.select/docs/stable/duckdb/usage/configuration
- 제약/제한: https://ducklake.select/docs/stable/duckdb/unsupported_features
