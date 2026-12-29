# DuckDB + DuckLake

한 줄 요약: DuckDB 는 **프로세스 안에서 도는 열 지향 분석 DB**(단일 파일, 서버 없음, 벡터 2048 행 단위 실행, 메모리를 넘으면 디스크로 흘림) 이고, 확장(httpfs/iceberg/delta/postgres) 으로 바깥 데이터를 제자리에서 읽는다. DuckLake(2025) 는 그 위에 얹은 **레이크하우스 포맷** 으로, Iceberg/Delta 가 메타데이터를 JSON/avro 파일 더미로 두는 것과 달리 **메타데이터를 SQL 데이터베이스(DuckDB/SQLite/PostgreSQL) 의 테이블에, 데이터는 Parquet 에** 둔다. 모든 장은 서버 없이 pytest 안에서 끝나고, 09/14장만 PostgreSQL 컨테이너 하나를 쓴다.

- 버전: duckdb 2.0.1 LTS (2026-10 "Cinnamon Teal"; 확장 ducklake(스펙 1.1)/iceberg/delta/httpfs/postgres_scanner/sqlite_scanner 는 2.0.1 저장소에서 설치), pyarrow 27, polars 2.2, pandas 3.1, deltalake 1.7 / pyiceberg 0.12 (10/11/15장 다른 포맷 비교), psycopg 3.3, moto 5.2 (08장 S3 mock) — `pyproject.toml`, uv.lock 으로 고정. Python 3.12
- 실행: `uv sync && uv run pytest`. 확장은 첫 실행 때 `~/.duckdb/extensions/` 로 받는다 (인터넷 필요, 그 뒤엔 오프라인). 09/14장 PostgreSQL(`127.0.0.1:15470`) 과 10/15장 Iceberg REST 카탈로그(`127.0.0.1:18189`) 는 `cp .env.example .env && scripts/up.sh` (반드시 `duckdb-ducklake/` 에서), 없으면 그 장만 skip. 내리기: `docker compose down -v`
- 공식 문서: DuckDB https://duckdb.org/docs/stable/ , 2.0 마이그레이션 https://duckdb.org/docs/stable/operations_manual/migration.html , DuckLake https://ducklake.select/docs/stable/ , DuckLake 스펙 https://ducklake.select/docs/stable/specification/introduction

## 목차 (00~15)

네 묶음으로 간다. **엔진** (00~04: 첫 쿼리·저장 포맷·벡터화 실행·옵티마이저·out-of-core) → **바깥 데이터** (05~09: 파일·Python/Arrow·DuckDB SQL·httpfs/S3·PostgreSQL) → **테이블 포맷 읽기** (10~11: Iceberg·Delta 확장) → **DuckLake** (12~15: 입문·쓰기 경로·카탈로그 교체/동시성·Iceberg/Delta 비교).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경과 첫 쿼리](notes/00-setup.md) | 서버 없는 DB(단일 바이너리·단일 파일), in-memory vs 파일, Python API 세 가지(`execute`/`sql` relation/DataFrame 을 FROM 에), 확장 메커니즘(INSTALL/LOAD/autoload, `duckdb_extensions()`, 정적 링크 vs 저장소), 기본 설정(`threads`/`memory_limit`/`temp_directory`) 과 `duckdb_settings()`, 2.0 변경점(PEG 파서, `~` 부분 매칭, 람다 문법, 트랜잭션 안 오류) | 서버가 없는데 "데이터베이스" 는 어디에 있나? | ✅ |
| 01 | [저장 포맷: 단일 파일, 블록, row group, WAL](notes/01-storage.md) | 파일 헤더(매직·storage version 69), 256 KiB 블록, `pragma_database_size`/`pragma_storage_info`, row group 122,880 행, 열별 압축 선택(bitpacking/dictionary/FSST/ALP/RLE, `force_compression`), WAL 과 CHECKPOINT, 삭제 뒤 파일 크기(블록 재사용·줄지 않음), `storage_compatibility_version`, `read_duckdb` | 100 만 행을 지우면 파일이 줄어드나? | ✅ |
| 02 | [벡터화 실행 모델](notes/02-vectorized-execution.md) | 벡터 2048 행과 DataChunk, 결과가 청크 단위로 흐르는 것(`fetch_record_batch`), 파이프라인/연산자 프로파일(`enable_profiling=json`, operator cardinality/timing), `threads` 와 row group 단위 병렬, Python UDF 의 행 단위(native) vs 벡터 단위(arrow) 속도, late materialization | Python UDF 를 쓰면 왜 수십 배 느린가? | ✅ |
| 03 | [옵티마이저와 통계](notes/03-optimizer.md) | EXPLAIN 에서 보이는 filter/projection pushdown, zonemap(min/max) 으로 row group 건너뛰기와 정렬의 효과, join order 와 통계, ART 인덱스(PK/UNIQUE/CREATE INDEX) 는 point lookup 에만, prepared statement, `enable_optimizer` off 비교, IN 리스트/TopN 변환 | 인덱스를 만들면 집계가 빨라지나? | ✅ |
| 04 | [out-of-core: memory_limit 과 spill](notes/04-out-of-core.md) | 작은 `memory_limit` 으로 큰 ORDER BY/GROUP BY/JOIN 을 돌려 `temp_directory` 에 흘리는 것(`duckdb_temporary_files()`), 스필 못 하는 연산의 OOM 오류, `preserve_insertion_order`, `max_temp_directory_size`, 2.0 `operator_memory_limit`/`max_execution_time`, `duckdb_memory()`, 결과를 스트리밍해 메모리 안 쌓기 | 메모리 256 MB 로 2 GB 를 정렬할 수 있나? | ✅ |
| 05 | [파일 읽기와 쓰기: CSV/Parquet/JSON](notes/05-files.md) | CSV sniffer(`sniff_csv`, 타입 추론, `ignore_errors`+`reject_*`), `read_parquet` 의 row group/열 프루닝(`parquet_metadata`, EXPLAIN ANALYZE), glob+`filename`, hive partitioning 자동 인식과 파티션 프루닝, `union_by_name`, `COPY TO`(PARTITION_BY/ROW_GROUP_SIZE/압축), JSON 자동 스키마와 VARIANT | DuckDB 는 parquet row group 을 pyarrow 와 똑같이 건너뛰나? | ✅ |
| 06 | [Python/Arrow 통합과 연결 모델](notes/06-python-arrow.md) | replacement scan(DataFrame/Arrow/polars 변수를 FROM 에), `register`, Arrow 로 나가는 zero-copy 와 `from_arrow` 의 lazy 읽기, `.df()`/`.pl()` 비용, relational API 체이닝, `fetch_record_batch` 스트리밍, 같은 프로세스 `cursor()`, 다중 프로세스(writer 하나 + `read_only` reader, 두 writer 는 lock 오류), 트랜잭션/MVCC 와 2.0 오류 무효화 | pandas DataFrame 을 FROM 에 쓰면 복사하나? | ✅ |
| 07 | [DuckDB 만의 SQL](notes/07-friendly-sql.md) | FROM-first, `EXCLUDE`/`REPLACE`, `GROUP BY ALL`, QUALIFY, `COLUMNS(*)`+람다(`lambda x:`), LIST/STRUCT/MAP/UNION 과 `unnest`, list comprehension, PIVOT/UNPIVOT, ASOF/POSITIONAL JOIN, 매크로(스칼라/테이블), 재귀 CTE, `$var`(2.0), VARIANT(2.0), MERGE INTO, 트리거(2.0) | ASOF JOIN 은 어떤 조인을 대체하나? | ✅ |
| 08 | [httpfs 와 객체 저장소](notes/08-httpfs-s3.md) | 로컬 HTTP 서버의 Range 요청 로그로 parquet 을 어떤 순서로 읽는지, `duckdb_external_file_cache()`, S3 호환(moto)+`CREATE SECRET`(ENDPOINT/URL_STYLE/USE_SSL), 2.0 에서 URL 파라미터 키 금지, `s3://` glob/`COPY TO` 멀티파트, `duckdb_secrets()`, HTTP 로깅(`CALL enable_logging('HTTP')`), async I/O 설정 | parquet 한 열을 S3 에서 읽을 때 HTTP 요청은 몇 번인가? | ✅ |
| 09 | [postgres/sqlite 확장: ATTACH 와 pushdown](notes/09-postgres-sqlite.md) | docker PostgreSQL 을 `ATTACH (TYPE postgres)`, `postgres_query`, EXPLAIN 으로 원격에 보내는 SQL(필터/프로젝션은 pushdown, 집계/조인은 로컬), 바이너리 COPY 병렬 읽기(`pg_pages_per_task`), 쓰기(INSERT/CTAS/COPY)와 트랜잭션, 타입 매핑, SQLite 파일 ATTACH(`sqlite_all_varchar`) | `WHERE` 는 PostgreSQL 에서 걸러지나, 가져와서 걸러지나? | ✅ |
| 10 | [Iceberg 확장](notes/10-iceberg.md) | pyiceberg 가 만든 테이블을 `iceberg_scan(metadata.json)` 로(version-hint 없음), `iceberg_snapshots`/`iceberg_metadata`, `snapshot_from_id`/`snapshot_from_timestamp` 타임 트래블, 열 ID 기반 읽기(이름 바꾼 뒤), 파티션/통계로 읽는 파일 수, 삭제 파일(merge-on-read) 읽기, `allow_moved_paths`, REST 카탈로그 ATTACH 는 문법만(iceberg 주제 11장 연계) | metadata.json 하나만 주면 DuckDB 가 Iceberg 테이블을 읽을 수 있나? | ✅ |
| 11 | [Delta 확장](notes/11-delta.md) | deltalake 가 만든 테이블을 `delta_scan`/`ATTACH (TYPE delta)`, `AT (VERSION =>)`, `delta_list_files`, 파티션/`add.stats` 프루닝, deletion vector 읽기, column mapping(`delta_column_mapping_policy`), DuckDB 쪽 쓰기(`CREATE TABLE (TYPE delta)`/INSERT/`COPY TO (FORMAT delta)`) 를 delta-rs 가 읽기, 미지원 UPDATE/DELETE, 멱등 append(`delta_set_transaction_version`) | DuckDB 가 쓴 Delta 테이블을 delta-rs 가 그대로 읽나? | ✅ |
| 12 | [DuckLake 입문: 카탈로그 = SQL, 데이터 = Parquet](notes/12-ducklake-basics.md) | `ATTACH 'ducklake:...' (DATA_PATH)`, CREATE/INSERT 가 만드는 것을 카탈로그 DB 를 직접 열어 SELECT(`ducklake_snapshot`/`ducklake_table`/`ducklake_column`/`ducklake_data_file`/`ducklake_file_column_stats`), parquet 파일 경로 규칙, 스냅샷 1 개 = 커밋 1 개, `snapshots()`, `AT (VERSION =>)`/`AT (TIMESTAMP =>)`, 스키마 진화는 메타데이터만(열의 begin/end snapshot), `options()`/스펙 버전 1.1 | DuckLake 의 "커밋" 은 파일 시스템에 무엇을 쓰나? | ✅ |
| 13 | [DuckLake 쓰기 경로: 인라이닝, 삭제, 파티션, 유지보수](notes/13-ducklake-writes.md) | data inlining(기본 10 행은 parquet 없이 카탈로그 테이블로, 한계 조정, `ducklake_flush_inlined_data`), DELETE/UPDATE 가 만드는 delete 파일(parquet) 과 재작성 안 함, `SET PARTITIONED BY`+`ducklake_file_partition_value` 와 프루닝, 통계 기반 파일 프루닝, `ducklake_merge_adjacent_files`, `ducklake_expire_snapshots`+`ducklake_cleanup_old_files`, `ducklake_rewrite_data_files`, `table_changes` CDF, `ENCRYPTED` | 행 하나를 UPDATE 하면 parquet 을 다시 쓰나? | ✅ |
| 14 | [DuckLake 카탈로그 교체와 동시성](notes/14-ducklake-catalogs-concurrency.md) | 같은 데이터 경로를 `ducklake:sqlite:`/`ducklake:postgres:`(docker) 카탈로그로, 메타데이터 스키마는 어느 DB 든 같음(psycopg 로 직접 조회), DuckDB 파일 카탈로그는 단일 writer vs PostgreSQL 다중 프로세스 동시 쓰기, 스냅샷 ID 충돌 → 재시도 vs 논리 충돌(같은 파일 delete) 중단, 스냅샷 격리, `iceberg_to_ducklake` 마이그레이션, `AUTOMATIC_MIGRATION` | 두 프로세스가 동시에 INSERT 하면 DuckLake 는 순서를 어떻게 정하나? | ⬜ |
| 15 | [DuckLake vs Iceberg vs Delta](notes/15-vs-iceberg-delta.md) | 같은 데이터·같은 연산(append N 번, 1 행 UPDATE, 열 추가, 타임 트래블) 을 세 포맷으로 만들어 커밋마다 생기는 파일 수/바이트, "현재 파일 목록" 을 얻는 비용(메타데이터 트리 vs 쿼리 하나), 작은 변경 인라이닝, 열 식별(ID/이름/매핑), 동시성 모델(조건부 PUT·락 vs DB 트랜잭션), 상호운용 표(DuckDB/pyiceberg/delta-rs/polars), 카탈로그 서비스 필요 여부와 약점 | 10,000 커밋 뒤 "현재 파일 목록" 을 얻는 비용이 세 포맷에서 어떻게 다른가? | ⬜ |

## 노트

| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경과 첫 쿼리](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [저장 포맷: 단일 파일, 블록, row group, WAL](notes/01-storage.md) | [test_01_storage.py](tests/test_01_storage.py) |
| 02 | [벡터화 실행 모델](notes/02-vectorized-execution.md) | [test_02_vectorized_execution.py](tests/test_02_vectorized_execution.py) |
| 03 | [옵티마이저와 통계](notes/03-optimizer.md) | [test_03_optimizer.py](tests/test_03_optimizer.py) |
| 04 | [out-of-core: memory_limit 과 spill](notes/04-out-of-core.md) | [test_04_out_of_core.py](tests/test_04_out_of_core.py) |
| 05 | [파일 읽기와 쓰기: CSV/Parquet/JSON](notes/05-files.md) | [test_05_files.py](tests/test_05_files.py) |
| 06 | [Python/Arrow 통합과 연결 모델](notes/06-python-arrow.md) | [test_06_python_arrow.py](tests/test_06_python_arrow.py) |
| 07 | [DuckDB 만의 SQL](notes/07-friendly-sql.md) | [test_07_friendly_sql.py](tests/test_07_friendly_sql.py) |
| 08 | [httpfs 와 객체 저장소](notes/08-httpfs-s3.md) | [test_08_httpfs_s3.py](tests/test_08_httpfs_s3.py) |
| 09 | [postgres/sqlite 확장: ATTACH 와 pushdown](notes/09-postgres-sqlite.md) | [test_09_postgres_sqlite.py](tests/test_09_postgres_sqlite.py) (PostgreSQL 은 `scripts/up.sh`) |
| 10 | [Iceberg 확장](notes/10-iceberg.md) | [test_10_iceberg.py](tests/test_10_iceberg.py) |
| 11 | [Delta 확장](notes/11-delta.md) | [test_11_delta.py](tests/test_11_delta.py) |
| 12 | [DuckLake 입문: 카탈로그 = SQL, 데이터 = Parquet](notes/12-ducklake-basics.md) | [test_12_ducklake_basics.py](tests/test_12_ducklake_basics.py) |
| 13 | [DuckLake 쓰기 경로: 인라이닝, 삭제, 파티션, 유지보수](notes/13-ducklake-writes.md) | [test_13_ducklake_writes.py](tests/test_13_ducklake_writes.py) |
| 14 | [DuckLake 카탈로그 교체와 동시성](notes/14-ducklake-catalogs-concurrency.md) | [test_14_ducklake_catalogs_concurrency.py](tests/test_14_ducklake_catalogs_concurrency.py) (PostgreSQL 부분은 docker) |
| 15 | [DuckLake vs Iceberg vs Delta](notes/15-vs-iceberg-delta.md) | [test_15_vs_iceberg_delta.py](tests/test_15_vs_iceberg_delta.py) |

## 공용 헬퍼
- `tests/conftest.py`: `con`(장마다 새 in-memory 연결), `rows(n, **extra)`(arrow 테이블), `q(con, sql)`(행 리스트), `explain(con, sql)`(물리 계획 문자열), `profile(con, sql)`(EXPLAIN ANALYZE JSON 을 dict 로), `elapsed(fn)`, `pg_dsn`(PostgreSQL 이 없으면 skip), `ducklake(con, tmp_path, catalog=)`.
- `docker-compose.yml` + `scripts/up.sh`: 09/14장용 PostgreSQL 19 (`learn-ducklake-pg`, `127.0.0.1:15470`, 비밀번호는 `.env` 의 `LEARN_DUCKLAKE_PG_PASSWORD`) 와 10/15장용 Apache Iceberg REST 픽스처(`learn-ducklake-icerest`, `127.0.0.1:18189`, 인증 없음, 웨어하우스는 `.duckdb-ducklake/iceberg-wh` 를 호스트와 같은 절대 경로로 마운트).
