# 12. DuckLake 기본

**한 줄 요약**: DuckLake(1.1, DuckDB 2.0 의 `ducklake` 확장) 는 레이크하우스의 **메타데이터를 파일(JSON/Avro) 대신 SQL 데이터베이스의 테이블** 에 두고 데이터만 parquet 으로 쓴다. `ATTACH 'ducklake:<카탈로그>' (DATA_PATH ...)` 하면 그 뒤의 모든 문장이 스냅샷 하나가 되고, 시간 여행·변경 조회·스키마 진화·통계 프루닝이 전부 카탈로그 테이블 조회로 끝난다. 작은 INSERT/DELETE 는 parquet 조차 안 쓰고 카탈로그에 인라인한다. 카탈로그를 DuckDB 파일로 두면 서버 없이 전부 돌릴 수 있다.

## 핵심 개념

### 구조 (`test_attach_creates_catalog_db_and_metadata_tables`)
- `ATTACH 'ducklake:/x/cat.ducklake' AS lake (DATA_PATH '/x/data/')` → 카탈로그 DuckDB 파일 + 같은 연결에 숨겨진 메타데이터 DB `__ducklake_metadata_lake`(`information_schema` 엔 안 나오지만 `select * from __ducklake_metadata_lake.ducklake_snapshot` 은 된다).
- 메타데이터 테이블(스펙 그대로): `ducklake_metadata`(version 1.1, data_path, encrypted), `ducklake_snapshot`/`ducklake_snapshot_changes`, `ducklake_schema`/`ducklake_table`/`ducklake_column`, `ducklake_data_file`/`ducklake_delete_file`, `ducklake_file_column_stats`/`ducklake_table_stats`/`ducklake_table_column_stats`, `ducklake_inlined_data_tables`, `ducklake_schema_versions`… 사용자용 함수는 `lake.snapshots()`, `lake.options()`, `ducklake_settings('lake')`, `ducklake_table_info('lake')`, `ducklake_list_files('lake','t')`.

### 모든 문장이 스냅샷 (`test_every_statement_is_a_snapshot_with_time_travel_and_changes`)
| 문장 | `ducklake_snapshot_changes.changes_made` |
|---|---|
| ATTACH(첫 생성) | `created_schema:"main"` |
| CREATE TABLE | `created_table:"main"."t"` |
| INSERT 5행 | `inlined_insert:1` |
| INSERT 100행 | `inserted_into_table:1` |
| UPDATE 1행(인라인) | `inlined_insert:1,inlined_delete:1` |
| DELETE 2행(파일) | `inlined_delete:1` |
- `t AT (VERSION => n)` / `AT (TIMESTAMP => ts)` 로 어느 스냅샷이든. `table_changes('t', 4, 5)` 는 `insert`/`update_preimage`/`update_postimage`/`delete` 행을, `table_insertions`/`table_deletions` 는 각각만 돌려준다 — **CDC 가 공짜**(Iceberg 엔 없고 Delta 는 CDF 를 켜야 한다).

### 데이터 인라인 (`test_small_writes_are_inlined_in_catalog_until_flushed`)
- 기본 `data_inlining_row_limit = 10`: 5행 INSERT 는 parquet 없이 `ducklake_inlined_data_<table_id>_<schema_version>` 테이블에 `_ducklake_row_id/_ducklake_begin_snapshot/_ducklake_end_snapshot` + 열 값으로 들어간다. UPDATE 는 옛 행의 end_snapshot 을 닫고 새 행을 넣는다(MVCC 그대로).
- 파일 안 행을 조금 지우는 것도 인라인 삭제(`ducklake_delete_file` 비어 있음). `Inlined Tables Read: 1` 이 스캔 노드에 보인다.
- `CALL ducklake_flush_inlined_data('lake')` 가 인라인 행을 parquet 으로, 인라인 삭제를 파일별 `-delete.parquet` 으로 내린다. 데이터 파일과 delete 파일은 id 공간을 공유한다.
- 데이터 파일은 **평범한 parquet**(field id 1, 2 포함) 이라 `read_parquet` 으로도 읽힌다. 삭제 뒤에도 원본 100행 그대로(merge-on-read).

### 파일 통계와 delete 파일 (`test_file_stats_prune_and_delete_files`)
- 파일마다 `record_count`, `row_id_start`(전역 row id), 열별 `min_value/max_value`(문자열), 테이블 전체 통계. `where id between 1500 and 1600` 은 `Total Files Read 1`(Iceberg manifest / Delta add.stats 와 같은 역할을 SQL 테이블이 한다).
- 500행 DELETE → `ducklake_delete_file`(data_file_id, delete_count 500) + `file_path, pos, _ducklake_internal_snapshot_id` 열의 delete parquet. 데이터 파일 수는 그대로.

### 스키마 진화 = 메타데이터만 (`test_schema_evolution_is_metadata_only`)
- ADD COLUMN w DEFAULT 7 → `ducklake_column.initial_default='7'`, 옛 파일 행을 읽을 때 채워 준다(파일 재작성 없음). RENAME 은 같은 `column_id` 의 새 행(begin/end snapshot), 타입은 **넓히기만**(`int32→int64` OK, `→varchar`/`→int32` 는 `only widening type promotions are allowed`).
- DROP 뒤 같은 이름으로 ADD 하면 새 `column_id` 라 옛 값은 NULL — Iceberg field id(10장) 와 같은 규칙. 옛 스냅샷은 옛 스키마(`schema_version`) 로 읽힌다(`AT (VERSION => 5)` 에서 w=7).

## 헷갈렸던 점 / 함정
- 카탈로그 파일을 다른 `duckdb.connect()` 로 열려고 하면 `already attached by database "__ducklake_metadata_lake"` — 같은 프로세스에선 숨겨진 DB 이름으로 조회한다.
- `data_file_id` 는 0 부터 시작하고 delete 파일과 번호를 나눠 쓴다. 테스트에서 절대 번호를 박을 때 주의.
- `table_insertions/table_deletions` 의 인자는 `(table_name, start, end)` 3개(스키마 없음).

## 오해 → 실제
- **오해**: 어떤 INSERT 든 parquet 파일을 하나 만든다.
  **실제**: 10행 이하는 카탈로그에 인라인되고 파일이 없다 (`test_small_writes_are_inlined_in_catalog_until_flushed`).
- **오해**: 파일 안 행을 지우면 바로 delete 파일이 생긴다.
  **실제**: 적은 삭제는 인라인되고 flush 때 delete 파일이 된다 (`test_small_writes_are_inlined_in_catalog_until_flushed`).
- **오해**: `data_file_id` 는 1 부터다.
  **실제**: 0 부터 (`test_file_stats_prune_and_delete_files`).

## 대응 테스트
- [tests/test_12_ducklake_basics.py](../tests/test_12_ducklake_basics.py)

## 참고
- DuckLake 소개/스펙: https://ducklake.select/ , 스펙 테이블 정의: https://ducklake.select/docs/stable/specification/tables/overview , 데이터 인라인: https://ducklake.select/docs/stable/duckdb/advanced_features/data_inlining
- DuckDB ducklake 확장 사용법: https://ducklake.select/docs/stable/duckdb/usage/connecting , 시간 여행/변경 조회: https://ducklake.select/docs/stable/duckdb/usage/time_travel , https://ducklake.select/docs/stable/duckdb/usage/change_data_feed
- 스키마 진화: https://ducklake.select/docs/stable/duckdb/usage/schema_evolution
- DuckLake 1.1 발표(DuckDB 2.0 필요): https://ducklake.select/2026/10/21/ducklake-11/
