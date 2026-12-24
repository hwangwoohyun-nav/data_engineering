# Apache Iceberg (pyiceberg)

한 줄 요약: Iceberg 는 **"현재 metadata.json 이 어디인가"** 를 카탈로그가 가리키고, 그 아래로 스냅샷 → manifest list → manifest → 데이터 파일로 내려가는 **트리 구조의 테이블 포맷**이다. 로그를 재생하는 Delta 와 달리 메타데이터 하나만 읽으면 테이블 상태가 완성된다. Spark 없이 Python `pyiceberg` 로 배우고 마지막에 REST 카탈로그/S3/Spark 로 넓힌다.

- 버전: pyiceberg 0.12.0 (+ pyiceberg-core 0.10.1, 파티션 transform 쓰기용), pyarrow 27.0.0, duckdb 2.0.1, polars 2.2.0 (`pyproject.toml`, uv.lock 으로 고정), Python 3.12, Iceberg 테이블 포맷 v2
- 실행: `uv sync && uv run pytest` (00~10, 13 장은 임시 디렉터리에 sqlite 카탈로그 + 로컬 warehouse 를 만든다. 외부 서비스 없음)
- 공식 문서: https://py.iceberg.apache.org/ , 스펙: https://iceberg.apache.org/spec/

## 선택 의존성
- 11장(REST 카탈로그 + S3)은 `cp .env.example .env` 뒤 `docker compose up -d` 로 `apache/iceberg-rest-fixture` + RustFS(S3 호환) 를 띄운다. 없으면 skip. 자격 증명은 `.env`(`.env.example` 참고).
- 12장(Spark)은 `uv sync --group spark` 로 pyspark 4.1.4 를 설치하고 Java 17 과 11장의 docker compose 가 있어야 한다. 첫 실행 때 Maven 에서 `iceberg-spark-runtime` jar 를 받는다. 없으면 skip.

## 목차 (00~13 완료)

네 묶음으로 간다. **포맷 이해** (00~02: 카탈로그·메타데이터 트리·스냅샷) → **스키마와 파티션** (03~06: 열 ID·hidden partitioning·파티션 진화·통계) → **쓰기와 관리** (07~09: DML·동시성·스냅샷 관리) → **바깥과 연결** (10~13: 다른 엔진·REST/S3·Spark·Delta 비교).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경과 카탈로그](notes/00-setup.md) | pyiceberg 설치, `SqlCatalog`(sqlite) + 로컬 warehouse, 네임스페이스/테이블 생성, 카탈로그가 저장하는 것은 `metadata_location` 하나 | 카탈로그 없이 디렉터리만으로 테이블을 열 수 있나? | ✅ |
| 01 | [테이블 포맷 해부](notes/01-metadata-tree.md) | metadata.json → snapshot → manifest list(avro) → manifest(avro) → parquet 의 4층, append 한 번에 생기는 파일, 파일 이름 규칙, `metadata-log`/`snapshot-log` | append 두 번이면 manifest 는 몇 개가 되나? | ✅ |
| 02 | [스냅샷, 타임 트래블, 메타데이터 테이블](notes/02-snapshots.md) | `snapshots`/`history`/`refs`, `scan(snapshot_id=)`, `snapshot_as_of_timestamp`, snapshot `summary`(added-records 등), `inspect.*` 메타데이터 테이블 | 스냅샷마다 전체 파일 목록을 다시 쓰나? | ⬜ |
| 03 | [스키마 진화와 열 ID](notes/03-schema-evolution.md) | `update_schema` add/rename/drop/update/move, 열 ID 로 옛 parquet 읽기(이름 바꿔도 그대로), 타입 승격 허용/거부, `union_by_name` | 열 이름을 바꾸면 parquet 을 다시 쓰나? | ✅ |
| 04 | [파티셔닝과 hidden partitioning](notes/04-partitioning.md) | `PartitionSpec` transform(identity/bucket/truncate/day/month/year/hour), 파티션 열을 데이터에 두지 않음, 쓰기 시 파일 분배, 필터 → `plan_files` 수 | `ts >= '2026-01-02'` 필터가 day 파티션을 자동으로 쓰나? | ✅ |
| 05 | [파티션 진화](notes/05-partition-evolution.md) | `update_spec` add/remove field, 옛 파일은 옛 spec 그대로, 두 spec 혼재 스캔, `partitions` 메타데이터 테이블 | 파티션을 바꾸면 기존 데이터를 다시 쓰나? | ✅ |
| 06 | [통계, data skipping, 정렬](notes/06-stats-skipping.md) | manifest 의 열 lower/upper bound·null count, `plan_files` 로 파일 건너뛰기, `write.metadata.metrics.*`, sort order | 파티션이 없어도 파일을 건너뛰나? | ✅ |
| 07 | [쓰기: append / overwrite / delete / upsert](notes/07-writes.md) | copy-on-write, `overwrite(filter)`, `dynamic_partition_overwrite`, `delete(filter)` 파일 단위 vs 행 단위 비용, `upsert` 결과 | 한 행을 지우면 몇 바이트를 다시 쓰나? | ✅ |
| 08 | [트랜잭션과 낙관적 동시성](notes/08-concurrency.md) | `transaction()` 으로 여러 작업을 한 metadata.json 에, 오래된 `Table` 객체의 커밋 → 자동 재시도(rebase) vs `commit.retry.num-retries=0` 의 `CommitFailedException`, 겹치는 delete 의 `ValidationException`, 두 프로세스 동시 append | 두 프로세스가 같은 테이블에 동시에 append 하면? | ✅ |
| 09 | [스냅샷 관리: expire, tag/branch, rollback](notes/09-snapshot-management.md) | `maintenance.expire_snapshots`, 만료 뒤 데이터 파일/manifest 삭제 여부, `manage_snapshots` tag/branch, `use_ref`, `rollback_to_snapshot`, `write.metadata.*` 정리 속성 | expire 하면 데이터 파일도 지워지나? | ✅ |
| 10 | [다른 엔진에서 읽기](notes/10-other-engines.md) | `StaticTable`(카탈로그 없이 metadata.json), DuckDB iceberg 확장, polars `scan_iceberg`, pandas, `incremental_append_scan` | 카탈로그 없이 metadata.json 만으로 읽을 수 있나? | ✅ |
| 11 | [REST 카탈로그와 S3](notes/11-rest-s3.md) | docker 로 `iceberg-rest-fixture` + RustFS(S3), `rest` 카탈로그 + `s3` FileIO, 두 클라이언트가 같은 테이블을 보는 원리, `.env` 자격 증명 | sqlite 카탈로그와 REST 카탈로그는 무엇이 다른가? | ✅ |
| 12 | [Spark 연계](notes/12-spark.md) | `iceberg-spark-runtime`, Spark SQL 로 같은 테이블 읽고 쓰기, `MERGE INTO`, merge-on-read delete 파일을 pyiceberg 가 읽기, Spark 카탈로그 캐시, compaction/expire 프로시저 | pyiceberg 로 만든 테이블을 Spark 가 그대로 읽나? | ✅ |
| 13 | [Delta Lake 와 비교](notes/13-vs-delta.md) | 같은 데이터를 두 포맷으로 쓰고 메타데이터 구조·파일 수·기능 비교: 로그 재생 vs 스냅샷 트리, 열 이름 vs 열 ID, 파티션 진화 | Delta 는 10,000 커밋이면 로그를 다 읽는데 Iceberg 는? | ✅ |

## 노트

| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경과 카탈로그](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [테이블 포맷 해부](notes/01-metadata-tree.md) | [test_01_metadata_tree.py](tests/test_01_metadata_tree.py) |
| 02 | [스냅샷, 타임 트래블, 메타데이터 테이블](notes/02-snapshots.md) | [test_02_snapshots.py](tests/test_02_snapshots.py) |
| 03 | [스키마 진화와 열 ID](notes/03-schema-evolution.md) | [test_03_schema_evolution.py](tests/test_03_schema_evolution.py) |
| 04 | [파티셔닝과 hidden partitioning](notes/04-partitioning.md) | [test_04_partitioning.py](tests/test_04_partitioning.py) |
| 05 | [파티션 진화](notes/05-partition-evolution.md) | [test_05_partition_evolution.py](tests/test_05_partition_evolution.py) |
| 06 | [통계, data skipping, 정렬](notes/06-stats-skipping.md) | [test_06_stats_skipping.py](tests/test_06_stats_skipping.py) |
| 07 | [쓰기: append / overwrite / delete / upsert](notes/07-writes.md) | [test_07_writes.py](tests/test_07_writes.py) |
| 08 | [트랜잭션과 낙관적 동시성](notes/08-concurrency.md) | [test_08_concurrency.py](tests/test_08_concurrency.py) |
| 09 | [스냅샷 관리: expire, tag/branch, rollback](notes/09-snapshot-management.md) | [test_09_snapshot_management.py](tests/test_09_snapshot_management.py) |
| 10 | [다른 엔진에서 읽기](notes/10-other-engines.md) | [test_10_other_engines.py](tests/test_10_other_engines.py) |
| 11 | [REST 카탈로그와 S3](notes/11-rest-s3.md) | [test_11_rest_s3.py](tests/test_11_rest_s3.py) (`docker compose up -d`) |
| 12 | [Spark 연계](notes/12-spark.md) | [test_12_spark.py](tests/test_12_spark.py) (`uv sync --group spark` + docker compose) |
| 13 | [Delta Lake 와 비교](notes/13-vs-delta.md) | [test_13_vs_delta.py](tests/test_13_vs_delta.py) |
