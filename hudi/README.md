# Apache Hudi

한 줄 요약: 데이터 레이크 위에서 레코드 단위 upsert/delete 와 증분 읽기를 가능하게 하는 테이블 포맷 + 테이블 서비스(cleaning/compaction/clustering). 키 기반 인덱스로 "어느 파일에 그 레코드가 있는지" 를 찾아 갱신하는 것이 Delta/Iceberg 와 가장 다른 점.

- 버전: Hudi 1.2.0 (`hudi-spark4.1-bundle_2.13`, Maven Central 에서 받는다) + pyspark 4.1.1 + hudi-rs(Python `hudi`) 0.7.0 (`pyproject.toml`, uv.lock 으로 고정), Python 3.12, Java 17
- 설치/실행: `uv sync && uv run pytest`. 첫 실행 때 `tests/conftest.py` 가 `spark.jars.packages` 로 Hudi 번들 jar(약 80MB)를 받아 `~/.ivy2.5.2` 에 캐시한다.
- 테스트는 `local[2]` 마스터로 JVM 을 띄워 돌린다. 테이블은 pytest 임시 디렉터리에 만들고, warehouse/임시 파일은 `.spark/`(gitignore) 에 둔다.
- 함정 1: Hudi 번들의 parquet-avro 1.16 이 `parquet-variant` 를 요구하는데 Spark 4.1 배포본에는 없어 upsert 때 `NoClassDefFoundError` 가 난다. `conftest.py` 가 `org.apache.parquet:parquet-variant:1.16.0` 을 함께 받는다.
- 함정 2: Hudi 1.2.0 의 spark4.1 번들은 Spark 4.1.1(Jackson 2.20) 기준이다. pyspark 4.1.2+ 는 Jackson 2.21 이라 CDC 읽기/스트리밍 소스가 `Scala module 2.20.0 requires Jackson Databind version >= 2.20.0 and < 2.21.0` 으로 죽는다. 그래서 pyspark 4.1.1 로 고정.
- 공식 문서: https://hudi.apache.org/docs/overview/ , 설정 전체: https://hudi.apache.org/docs/configurations/

## 목차

세 묶음으로 간다. **포맷 이해** (01~04: 타임라인·쓰기 연산·COW/MOR·인덱스) → **데이터 다루기** (05~09: 메타데이터 테이블·파티션·SQL·스키마·증분/CDC) → **운영** (10~12: 테이블 서비스·동시성·복구와 다른 엔진).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 01 | [테이블 구조와 타임라인](notes/01-table-and-timeline.md) | base path 레이아웃, `.hoodie/`(hoodie.properties, timeline requested→inflight→commit), 파일 그룹/파일 슬라이스 이름 규칙, `_hoodie_*` 메타 컬럼, 필수 쓰기 옵션(table.name, recordkey, ordering/precombine, partitionpath), 테이블 버전 | 커밋 하나가 디스크에 어떤 파일로 남나? | ✅ |
| 02 | [쓰기 연산과 레코드 병합](notes/02-write-operations.md) | upsert/insert/bulk_insert/delete/insert_overwrite/insert_overwrite_table, 같은 키 두 번 쓰면, precombine(ordering field) 과 merge mode(EVENT_TIME_ORDERING vs COMMIT_TIME_ORDERING), SaveMode overwrite/append | 늦게 도착한 옛 레코드가 새 값을 덮나? | ✅ |
| 03 | [COW vs MOR](notes/03-cow-vs-mor.md) | copy-on-write 가 다시 쓰는 parquet, merge-on-read 의 `.log` 파일과 deltacommit, snapshot/read_optimized 쿼리 차이, inline compaction 뒤 레이아웃 | 한 행을 고치면 각 타입은 몇 바이트를 쓰나? | ✅ |
| 04 | [인덱스](notes/04-index.md) | 인덱스가 하는 일(키 → 파일 그룹), BLOOM/SIMPLE/GLOBAL_*/RECORD_INDEX/BUCKET, 글로벌 인덱스에서 파티션이 바뀐 레코드의 처리, 인덱스 타입별 파일 수 | 같은 키를 다른 파티션에 upsert 하면? | ✅ |
| 05 | [메타데이터 테이블과 data skipping](notes/05-metadata-table.md) | `.hoodie/metadata`(files/column_stats/partition_stats 파티션), 파일 목록 조회 vs 파일시스템 listing, `hoodie.enable.data.skipping` 으로 읽는 파일 수, secondary/expression index | 필터가 있으면 parquet 을 몇 개 여나? | ✅ |
| 06 | [파티셔닝과 키 생성기](notes/06-partition-keygen.md) | Simple/Complex/Timestamp/NonPartitioned 키 생성기, 복합 레코드 키, hive style 과 url encode, 파티션 컬럼 drop, `.hoodie_partition_metadata` | 파티션 경로의 값은 어디서 오나? | ✅ |
| 07 | [Spark SQL: DDL/DML 과 카탈로그](notes/07-spark-sql.md) | CREATE TABLE USING hudi(tblproperties primaryKey/preCombineField/type), CTAS, INSERT/UPDATE/DELETE/MERGE INTO, HoodieCatalog managed/external, `CALL show_commits` 프로시저 | SQL 로 만든 테이블과 DataFrame 으로 만든 테이블은 같은가? | ✅ |
| 08 | [스키마 진화](notes/08-schema-evolution.md) | 컬럼 추가/타입 승격의 자동 처리, 옛 파일을 읽을 때의 값, `hoodie.schema.on.read.enable` + ALTER TABLE 로 이름 변경/삭제, 호환 안 되는 변경의 예외 | 열을 지우면 옛 parquet 은 어떻게 되나? | ✅ |
| 09 | [증분 쿼리, CDC, 타임 트래블, 스트리밍](notes/09-incremental-cdc.md) | `query.type=incremental` + begin/end instant, `hoodie.table.cdc.enabled` 와 CDC 쿼리(op/before/after), `as.of.instant`, Structured Streaming 소스/싱크 | 어제 이후 바뀐 행만 읽으려면? | ✅ |
| 10 | [테이블 서비스: cleaning, compaction, clustering, archival](notes/10-table-services.md) | cleaner 정책(KEEP_LATEST_COMMITS/FILE_VERSIONS)과 타임 트래블 한계, MOR compaction 트리거, clustering 으로 작은 파일 합치기/정렬, timeline 아카이브(history) | 작은 파일 1,000 개는 누가 언제 합치나? | ✅ |
| 11 | [동시성 제어](notes/11-concurrency.md) | 단일 writer 기본, OCC(`optimistic_concurrency_control` + lock provider), 같은 파일 그룹 충돌 시 예외, 다른 파티션은 둘 다 성공, MOR non-blocking concurrency control | 두 writer 가 동시에 쓰면 누가 이기나? | ✅ |
| 12 | [복구와 다른 엔진 (hudi-rs)](notes/12-recovery-other-engines.md) | 실패 커밋의 자동 rollback, savepoint/restore 프로시저, 테이블 버전(6/8/9)과 호환, Python `hudi`(hudi-rs) 로 Spark 없이 읽기/쓰기 | 잘못 쓴 커밋을 되돌리려면? | ✅ |

## 노트
| # | 노트 | 테스트 |
|---|------|--------|
| 01 | [테이블 구조와 타임라인](notes/01-table-and-timeline.md) | [test_01_table_and_timeline.py](tests/test_01_table_and_timeline.py) |
| 02 | [쓰기 연산과 레코드 병합](notes/02-write-operations.md) | [test_02_write_operations.py](tests/test_02_write_operations.py) |
| 03 | [COW vs MOR](notes/03-cow-vs-mor.md) | [test_03_cow_vs_mor.py](tests/test_03_cow_vs_mor.py) |
| 04 | [인덱스](notes/04-index.md) | [test_04_index.py](tests/test_04_index.py) |
| 05 | [메타데이터 테이블과 data skipping](notes/05-metadata-table.md) | [test_05_metadata_table.py](tests/test_05_metadata_table.py) |
| 06 | [파티셔닝과 키 생성기](notes/06-partition-keygen.md) | [test_06_partition_keygen.py](tests/test_06_partition_keygen.py) |
| 07 | [Spark SQL: DDL/DML 과 카탈로그](notes/07-spark-sql.md) | [test_07_spark_sql.py](tests/test_07_spark_sql.py) |
| 08 | [스키마 진화](notes/08-schema-evolution.md) | [test_08_schema_evolution.py](tests/test_08_schema_evolution.py) |
| 09 | [증분 쿼리, CDC, 타임 트래블, 스트리밍](notes/09-incremental-cdc.md) | [test_09_incremental_cdc.py](tests/test_09_incremental_cdc.py) |
| 10 | [테이블 서비스: cleaning, compaction, clustering, archival](notes/10-table-services.md) | [test_10_table_services.py](tests/test_10_table_services.py) |
| 11 | [동시성 제어](notes/11-concurrency.md) | [test_11_concurrency.py](tests/test_11_concurrency.py) |
| 12 | [복구와 다른 엔진 (hudi-rs)](notes/12-recovery-other-engines.md) | [test_12_recovery_other_engines.py](tests/test_12_recovery_other_engines.py) |
