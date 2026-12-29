# 14. DuckLake 카탈로그 선택과 동시성

**한 줄 요약**: DuckLake 의 동시성은 **카탈로그 DB 의 동시성** 이다. 같은 확장·같은 데이터 포맷이라도 카탈로그를 DuckDB 파일로 두면 한 프로세스만 붙을 수 있고(파일 잠금), SQLite 로 두면 여러 프로세스가 쓸 수 있지만 롤백 저널 모드에선 한쪽의 열린 읽기 트랜잭션이 다른 쪽의 커밋을 `database is locked` 로 막으며(`META_JOURNAL_MODE 'WAL'` 로 해결), PostgreSQL 로 두면 열린 트랜잭션과 남의 커밋이 공존하는 진짜 다중 writer 가 된다. 충돌 규칙은 셋 다 같다: append 는 전부 커밋, 같은 파일의 삭제는 뒤 커밋이 실패. 2.0.1 의 `iceberg_to_ducklake` 는 DuckLake 0.4 카탈로그만 받아 1.1 에선 못 쓴다.

## 핵심 개념

### DuckDB 파일 카탈로그 = 단일 프로세스 (`test_duckdb_file_catalog_is_single_process`)
- 한 프로세스가 ATTACH 해 둔 동안 다른 프로세스의 ATTACH 는 `Could not set lock on file ... Conflicting lock` 로 실패한다(DuckDB 파일의 writer 잠금, 08장 연결 모델 그대로). DETACH 하면 된다. 로컬 단독 작업이나 테스트용.

### SQLite 카탈로그 (`test_sqlite_catalog_cross_process`)
- `ATTACH 'ducklake:sqlite:cat.sqlite'`. 메타데이터 테이블은 `sqlite_master` 에 그대로 보인다.
- 두 프로세스의 동시 INSERT: 둘 다 커밋. 같은 파일에서의 동시 DELETE: 하나는 `another transaction has deleted from it`. 이미 붙여 둔 연결에 남의 커밋이 바로 보인다.
- **함정**: 내가 `BEGIN` 으로 읽기 트랜잭션을 열어 두면 다른 프로세스의 커밋이 `database is locked` 로 실패한다. 오류 메시지가 `META_JOURNAL_MODE 'WAL'` 을 권하고, 그렇게 만든 카탈로그(`pragma journal_mode = wal`) 에선 읽기 트랜잭션 중에도 남의 커밋이 성공하며 내 스냅샷은 그대로다.

### PostgreSQL 카탈로그 (`test_postgres_catalog_multi_writer`)
- `ATTACH 'ducklake:postgres:<dsn>' (DATA_PATH ..., METADATA_SCHEMA 'x')` — 한 DB 에 스키마로 여러 레이크를 나눌 수 있다. 메타데이터는 `information_schema.tables` 에서 보이는 평범한 테이블이라 psycopg 로 `ducklake_snapshot_changes` 를 직접 읽을 수 있다.
- 동시 INSERT 둘 다 커밋, 동시 DELETE 충돌 하나, 그리고 **열린 읽기 트랜잭션이 남의 커밋을 막지 않는다**(MVCC). 트랜잭션 안에선 내 스냅샷(1017), 커밋 뒤 새 값(1027).

### ATTACH 옵션 (`test_attach_options`)
- `SNAPSHOT_VERSION n` / `SNAPSHOT_TIME ts`(고정, 읽기 전용), `READ_ONLY`, `CREATE_IF_NOT_EXISTS false`(없으면 오류), `METADATA_SCHEMA`, `DUCKLAKE_VERSION '1.0'|'1.1'`(0.4 는 거부), `META_<옵션>` 은 카탈로그 DB 로 전달(`META_JOURNAL_MODE`). 모르는 옵션은 `Unsupported option`. 새 카탈로그엔 `DATA_PATH` 필수.

### Iceberg → DuckLake (`test_iceberg_to_ducklake_only_supports_0_4_so_copy_instead`)
- `CALL iceberg_to_ducklake('ice', 'mig')` 는 `only support version 0.4 currently, detected '1.1'` — 2.0.1 의 iceberg 확장이 DuckLake 1.1 을 아직 못 따라간다(메타데이터만 복사하는 설계라 스펙 버전에 묶인다).
- 대안 `CREATE TABLE mig.ev AS FROM ice.ns.ev`: positional delete 가 적용된 현재 상태(90행) 만 데이터 복사로 넘어오고 Iceberg 의 스냅샷 이력은 안 온다.

## 헷갈렸던 점 / 함정
- worker 프로세스에 `METADATA_SCHEMA` 를 안 넘기면 기본 스키마에 붙어 `Table t does not exist` 가 난다. ATTACH 옵션은 연결마다 전부 같아야 한다.
- 삭제 충돌 테스트에서 `id = 1` 이 3행(원본 + 10행 INSERT 두 번) 이라 성공한 DELETE 가 3행을 지운다.
- 파일 카탈로그 ATTACH 실패는 트랜잭션 밖에서 나므로 worker 가 ATTACH 도 try 안에 둬야 메시지를 잡는다.

## 오해 → 실제
- **오해**: SQLite 카탈로그면 프로세스 둘이 자유롭게 읽고 쓴다.
  **실제**: 기본 저널 모드에선 열린 읽기 트랜잭션이 남의 커밋을 막는다. WAL 로 만들어야 한다 (`test_sqlite_catalog_cross_process`).
- **오해**: `iceberg_to_ducklake` 로 10장의 REST 테이블을 바로 옮길 수 있다.
  **실제**: 0.4 전용이라 1.1 카탈로그에선 거부된다 (`test_iceberg_to_ducklake_only_supports_0_4_so_copy_instead`).
- **오해**: 다른 프로세스가 커밋한 변경은 다시 ATTACH 해야 보인다.
  **실제**: 다음 문장부터 바로 보인다(트랜잭션 안이면 내 스냅샷 유지) (`test_postgres_catalog_multi_writer`).

## 대응 테스트
- [tests/test_14_ducklake_catalogs_concurrency.py](../tests/test_14_ducklake_catalogs_concurrency.py) — PostgreSQL(`127.0.0.1:15470`)/Iceberg REST(`:18189`) 가 없으면 해당 테스트만 skip.

## 참고
- 카탈로그 선택: https://ducklake.select/docs/stable/duckdb/usage/choosing_a_catalog_database , 연결 문자열/옵션: https://ducklake.select/docs/stable/duckdb/usage/connecting
- 다중 클라이언트: https://ducklake.select/docs/stable/duckdb/usage/multiple_clients , 충돌 해결: https://ducklake.select/docs/stable/duckdb/advanced_features/conflict_resolution
- Iceberg 마이그레이션: https://ducklake.select/docs/stable/duckdb/guides/migrating_from_iceberg , SQLite WAL: https://www.sqlite.org/wal.html
