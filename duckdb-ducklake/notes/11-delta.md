# 11. delta 확장

**한 줄 요약**: `delta` 확장(Delta Kernel v0.30.1 기반) 은 `_delta_log/*.json` 커밋을 재생해 살아 있는 `add` 파일만 읽고, `add.stats` 의 min/max 로 파일을 거른다(`File Filters`, `Scanning Files 1/2`). 시간 여행은 `delta_scan(path, version =>)`, `AT (VERSION =>)`, `ATTACH ... (TYPE delta, VERSION n)`(읽기 전용). 2.0 의 쓰기는 **ATTACH 한 경로에 `CREATE TABLE x.x ... PARTITIONED BY ... WITH (속성)` + `INSERT`(blind append) 뿐** 이고 UPDATE/DELETE/MERGE/ALTER/DROP 은 안 된다. 대신 `delta_set_transaction_version` 으로 멱등 append, `COPY TO (FORMAT delta)`, `CHECKPOINT` 가 있다. 모든 결과를 deltalake(delta-rs 1.7) 와 교차 확인했다.

## 핵심 개념

### 읽기와 시간 여행 (`test_delta_scan_and_time_travel`)
- deltalake 로 write → append → delete → update 한 테이블: 버전 0~3, 디렉터리엔 parquet 4 개지만 현재 add 는 2 개(delete/update 는 copy-on-write 로 새 파일을 쓰고 옛 파일을 `remove`). `delta_list_files(path)` 에 `data_file, cardinality, partitions, have_deletes`.
- `delta_scan(path, version => v)` 로 [3, 5, 4, 4] 행. `ATTACH path AS t (TYPE delta)` 뒤 `t AT (VERSION => 1)`. `ATTACH ... (TYPE delta, VERSION 1)` 은 읽기 전용(`Can not append to a read only table`).

### 파일 skipping (`test_file_skipping_uses_add_stats`)
- 커밋 JSON 의 `add.stats` 는 `{numRecords, minValues, maxValues, nullCount}`. `where id > 3` 이면 `File Filters: (id > 3)`, `Scanning Files: 1/2`, `Total Files Read: 1`(`delta_scan_explain_files_filtered` 기본 true, EXPLAIN ANALYZE 에만).
- Iceberg(10장) 와 달리 **필터 없는 `count(*)` 도 파일을 연다**(numRecords 를 안 쓴다).

### 쓰기: CREATE TABLE + INSERT (`test_create_partitioned_table_and_insert_only`)
- `ATTACH '<없는 경로>' AS ev (TYPE delta)` → `CREATE TABLE ev.ev (id BIGINT, region VARCHAR) PARTITIONED BY (region) WITH ('delta.appendOnly' = 'true')` — 테이블 이름은 붙인 이름과 같아야 한다(`must use the attached name`). `INSERT INTO ev ...` 는 `region=eu/`, `region=us/` 디렉터리로 쓴다.
- 로그 `commitInfo`: `operation CREATE TABLE/WRITE`, `engineInfo DuckDB`, `kernelVersion v0.30.1`. deltalake 가 읽으면 version 1, partition_columns `['region']`, configuration 반영, writer feature `appendOnly`, 10 행.
- 파티션 프루닝: `where region = 'eu'` → `Scanning Files 1/2`, 5 행.
- UPDATE/DELETE 는 `Can only update/delete from base table`, ALTER/DROP 은 `Delta tables do not support altering/dropping`.

### 멱등 append (`test_idempotent_append_with_transaction_version`)
- `BEGIN; CALL delta_set_transaction_version('t', 'app1', 1::UBIGINT, NULL::UBIGINT); INSERT ...; COMMIT;` → 로그에 `txn {appId, version, lastUpdated}` 액션. 같은 (app, version) 을 다시 커밋하면 COMMIT 이 `did not match the expected previous version of 'NULL' (found: '1')` 로 실패하고 행은 안 들어간다. `delta_get_transaction_version(table, app)` 은 없으면 NULL. Spark 의 `txnAppId/txnVersion` 과 같은 메커니즘.

### COPY TO 와 CHECKPOINT (`test_copy_to_format_delta_and_checkpoint`)
- `COPY (...) TO dir (FORMAT delta, PARTITION_BY (k))` 는 새 테이블 전용(두 번째는 `already holds one`). 여기선 `PARTITION_BY`, CREATE TABLE 은 `PARTITIONED BY`.
- `CHECKPOINT <attached>` 가 `<ver>.checkpoint.parquet` + `_last_checkpoint` 를 만든다. deltalake 도 그대로 읽는다.

### column mapping (`test_column_mapping_name_mode`)
- `delta.columnMapping.mode=name` 테이블은 parquet 물리 열 이름이 `col-<uuid>` 다. `delta_scan` 은 논리 이름으로 보여 준다. `delta_column_mapping_policy` 기본값이 2.0 에서 `strict`(id 모드 파일에 field id 가 없으면 오류, 1.5 는 lenient).

## 헷갈렸던 점 / 함정
- deltalake 1.7 의 `delete` 는 `delta.enableDeletionVectors=true` 여도 deletion vector 를 쓰지 않고 파일을 다시 썼다(파이썬 바인딩엔 DV writer 가 없다). DuckDB 의 DV 읽기는 문서상 지원이지만 이 환경에선 만들 수 없어 검증하지 않았다.
- `Scanning Files` 키는 필터가 있을 때만 생긴다. 필터 없는 스캔은 `Total Files Read` 만.
- `_delta_log` 파일 이름 정렬: `…1.checkpoint.parquet` 가 `…1.json` 보다 앞에 온다. 집합으로 비교.

## 오해 → 실제
- **오해**: 2.0 delta 확장도 UPDATE/DELETE/MERGE 가 된다(iceberg 확장처럼).
  **실제**: INSERT(blind append) 와 CREATE TABLE 뿐이다 (`test_create_partitioned_table_and_insert_only`).
- **오해**: `count(*)` 는 add.stats 의 numRecords 로 답한다.
  **실제**: 파일을 전부 연다 (`test_file_skipping_uses_add_stats`).
- **오해**: `CREATE TABLE ... WITH (TYPE delta, LOCATION ...)` 같은 문법이다.
  **실제**: 먼저 ATTACH 하고 붙인 이름으로 `CREATE TABLE ev.ev` 다 (`test_create_partitioned_table_and_insert_only`).

## 대응 테스트
- [tests/test_11_delta.py](../tests/test_11_delta.py)

## 참고
- delta 확장: https://duckdb.org/docs/2.0/core_extensions/delta.html (ATTACH 옵션 `PUSHDOWN_FILTERS`/`PIN_SNAPSHOT`/`VERSION`/`TIMESTAMP`, 쓰기 제한, 멱등 append)
- 소스: https://github.com/duckdb/duckdb-delta (delta-kernel-rs v0.30.1)
- 2.0 발표(Delta CREATE TABLE·시간 여행): https://duckdb.org/2026/10/21/announcing-duckdb-200.html
- delta-rs Python: https://delta-io.github.io/delta-rs/ (이 레포 Delta 관련 노트와 비교)
