# Delta Lake (delta-rs)

Delta Lake 테이블 포맷을 Spark 없이 Python `deltalake`(delta-rs) 로 배운다. 포맷(parquet + `_delta_log`)은 Spark/Databricks 와 같다.

- 버전: deltalake 1.7.0, pyarrow 27.0.0 (`pyproject.toml`, uv.lock 으로 고정), Python 3.12
- 실행: `uv sync && uv run pytest` (모든 테스트는 임시 디렉터리에 테이블을 만든다. 12장 전까지는 외부 저장소 없음)

## 선택 의존성
- 15장(delta-spark)은 `uv sync --group spark` 로 pyspark 4.3 + delta-spark 4.5 를 설치하고 java 17+ 가 있어야 한다. 없으면 skip.
- 13장(S3)은 kind 클러스터 `kind-learn` 과 `.env`(`.env.example` 참고)가 필요하다. 없으면 skip.

## 목차 (계획)

세 묶음으로 간다. **포맷 이해** (01~03: 로그·체크포인트·동시성) → **데이터 다루기** (04~10: 파티션·스키마·DML·최적화·CDF) → **바깥과 연결** (11~14: 다른 엔진·객체 저장소·Airflow·Spark).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 01 | [Delta 테이블 = Parquet + 트랜잭션 로그](notes/01-table-and-log.md) | `_delta_log` 액션(protocol/metaData/add/remove/commitInfo), 쓰기 모드, 타임 트래블, 스키마 강제 | overwrite 하면 파일이 지워지나? | ✅ |
| 02 | [체크포인트와 로그 정리](notes/02-checkpoint.md) | `_last_checkpoint`, parquet 체크포인트, `create_checkpoint`, `cleanup_metadata`, `compact_logs` | 버전 10,000 이면 로그 10,000 개를 읽나? | ✅ |
| 03 | [동시 쓰기와 낙관적 동시성 제어](notes/03-concurrency.md) | 두 writer 의 충돌(`CommitFailedError`), 재시도, append/overwrite/delete 조합별 충돌 여부 | 두 프로세스가 같은 버전을 쓰면? | ✅ |
| 04 | [파티션과 data skipping](notes/04-partition-skipping.md) | `partition_by`, `partitionValues`, 파티션 필터, `add.stats` 로 파일 건너뛰기, 파티션 과다 함정 | 필터가 있으면 parquet 을 몇 개 여나? | ✅ |
| 05 | [스키마 진화와 제약](notes/05-schema-evolution.md) | `schema_mode="merge"/"overwrite"`, 타입 승격, `alter.add_columns`, `alter.add_constraint`, 열 이름 바꾸기(column mapping) | 열을 추가하면 옛 파일은? | ✅ |
| 06 | [UPDATE / DELETE / MERGE](notes/06-dml.md) | `update`, `delete(predicate)`, `merge` upsert·SCD2, copy-on-write 가 다시 쓰는 파일 수 | 한 행을 지우면 몇 바이트를 다시 쓰나? | ✅ |
| 07 | [Deletion Vector](notes/07-deletion-vectors.md) | `delta.enableDeletionVectors`, 삭제 시 파일 재작성 대신 DV 파일, 읽기 비용, protocol feature | DV 가 켜지면 06 의 답이 어떻게 바뀌나? | ✅ (delta-rs 는 읽기만) |
| 08 | [조건부 overwrite 와 멱등 쓰기](notes/08-idempotent-writes.md) | `predicate`(replaceWhere) overwrite, `commit_properties`/app transaction 으로 재실행 안전, 파티션 단위 재적재 | 같은 배치를 두 번 돌리면? | ✅ |
| 09 | [OPTIMIZE: compaction 과 Z-order](notes/09-optimize.md) | 작은 파일 문제, `optimize.compact`, `optimize.z_order`, `target_file_size`, 전후 파일 수·skipping 비교 | 1,000 개 작은 파일은 왜 느린가? | ✅ |
| 10 | [VACUUM, retention, restore](notes/10-vacuum-restore.md) | `vacuum(dry_run)`, `retention_hours`, `enforce_retention_duration`, 타임 트래블과의 트레이드오프, `restore` | vacuum 뒤 버전 0 을 읽으면? | ✅ |
| 11 | [Change Data Feed](notes/11-cdf.md) | `delta.enableChangeDataFeed`, `load_cdf`, `_change_type`/`_commit_version`, 증분 처리 | 어제 이후 바뀐 행만 읽으려면? | ✅ |
| 12 | [다른 엔진에서 읽기](notes/12-other-engines.md) | polars `scan_delta`, DuckDB delta 확장, pandas; 한 테이블을 여러 엔진이 읽는 이유(포맷 공유) | 엔진마다 결과/타입이 같은가? | ✅ |
| 13 | [객체 저장소 (S3 호환)](notes/13-object-store.md) | kind 에 RustFS(S3 호환) 를 띄우고 `storage_options` 로 쓰기, S3 의 커밋 원자성(conditional put, DynamoDB 락은 폐지), `.env` 로 자격 증명 | 로컬 디스크와 S3 는 무엇이 다른가? | ✅ (MinIO 대신 RustFS) |
| 14 | [Airflow 와 연결](notes/14-airflow.md) | Airflow DAG 가 Delta 에 append → Asset 이벤트 → 소비 DAG 가 CDF 로 증분 읽기 (airflow 05/11 장 재사용) | 파이프라인 끝에서 Delta 는 어떤 역할인가? | ✅ |
| 15 | [(선택) delta-spark 와 비교](notes/15-delta-spark.md) | 같은 테이블을 PySpark 로 읽기/쓰기, protocol/feature 호환성, 어느 쪽이 무엇을 못 하나 | delta-rs 로 쓴 테이블을 Spark 가 읽나? | ✅ |

## 노트
| # | 노트 | 테스트 |
|---|------|--------|
| 01 | [Delta 테이블 = Parquet + 트랜잭션 로그](notes/01-table-and-log.md) | [test_01_table_and_log.py](tests/test_01_table_and_log.py) |
| 02 | [체크포인트와 로그 정리](notes/02-checkpoint.md) | [test_02_checkpoint.py](tests/test_02_checkpoint.py) |
| 03 | [동시 쓰기와 낙관적 동시성 제어](notes/03-concurrency.md) | [test_03_concurrency.py](tests/test_03_concurrency.py) |
| 04 | [파티션과 data skipping](notes/04-partition-skipping.md) | [test_04_partition_skipping.py](tests/test_04_partition_skipping.py) |
| 05 | [스키마 진화와 제약](notes/05-schema-evolution.md) | [test_05_schema_evolution.py](tests/test_05_schema_evolution.py) |
| 06 | [UPDATE / DELETE / MERGE](notes/06-dml.md) | [test_06_dml.py](tests/test_06_dml.py) |
| 07 | [Deletion Vector](notes/07-deletion-vectors.md) | [test_07_deletion_vectors.py](tests/test_07_deletion_vectors.py) |
| 08 | [조건부 overwrite 와 멱등 쓰기](notes/08-idempotent-writes.md) | [test_08_idempotent_writes.py](tests/test_08_idempotent_writes.py) |
| 09 | [OPTIMIZE: compaction 과 Z-order](notes/09-optimize.md) | [test_09_optimize.py](tests/test_09_optimize.py) |
| 10 | [VACUUM, retention, restore](notes/10-vacuum-restore.md) | [test_10_vacuum_restore.py](tests/test_10_vacuum_restore.py) |
| 11 | [Change Data Feed](notes/11-cdf.md) | [test_11_cdf.py](tests/test_11_cdf.py) |
| 12 | [다른 엔진에서 읽기](notes/12-other-engines.md) | [test_12_other_engines.py](tests/test_12_other_engines.py) |
| 13 | [객체 저장소 (S3 호환)](notes/13-object-store.md) | [test_13_object_store.py](tests/test_13_object_store.py) |
| 14 | [Airflow 와 연결](notes/14-airflow.md) | [airflow/tests/test_13_delta_pipeline.py](../airflow/tests/test_13_delta_pipeline.py) |
| 15 | [(선택) delta-spark 와 비교](notes/15-delta-spark.md) | [test_15_delta_spark.py](tests/test_15_delta_spark.py) (`uv sync --group spark`) |
