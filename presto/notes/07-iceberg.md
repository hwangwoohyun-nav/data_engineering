# 07. Iceberg 커넥터

**한 줄 요약**: Iceberg 테이블은 "현재 스냅샷이 가리키는 파일 목록" 이다. Presto 의 `DELETE`/`UPDATE` 는 기본 merge-on-read 라 parquet 을 다시 쓰지 않고 **delete 파일을 추가** 하며, 모든 변경이 스냅샷으로 남아 `FOR VERSION AS OF` 시간 여행·`rollback_to_snapshot`·`expire_snapshots` 가 된다. 같은 metadata.json 을 pyiceberg 가 그대로 읽는다.

## 핵심 개념
- **구성**: `connector.name=iceberg`, `iceberg.catalog.type=hive` + `hive.metastore.uri`, S3 는 Hive 커넥터와 같은 `hive.s3.*`. 테이블 정의(메타데이터 파일 위치) 만 HMS 에 있고 나머지는 전부 S3 의 `metadata/` 에 있다.
- **S3 레이아웃**: `<table>/data/*.parquet` + `<table>/metadata/00000-<uuid>.metadata.json`(테이블 상태), `snap-<id>-*.avro`(매니페스트 목록), `<uuid>-m0.avro`(매니페스트). 커밋마다 metadata.json 번호가 올라간다 (`00001-`, `00002-`...).
- **기본 속성** (`SHOW CREATE TABLE`): `format-version=2`, `write.format.default=PARQUET`, `write.delete.mode=merge-on-read`, `write.update.mode=merge-on-read`. 포맷은 `format = 'ORC'` 로 바꿀 수 있다.
- **메타데이터 테이블**: `"t$snapshots"`(snapshot_id, parent_id, operation, summary JSON — `added-records`, `added-position-deletes`, `presto_query_id` 등), `"t$history"`, `"t$files"`, `"t$partitions"`, `"t$manifests"`, `"t$properties"`, `"t$changelog"`.
- **merge-on-read**: `DELETE ... WHERE regionkey = 1` 은 원본 parquet 을 그대로 두고 `data/delete_file_<uuid>.parquet`(position delete) 를 추가한다. 스냅샷 operation 은 `delete`, summary 에 `added-position-deletes: 5`. `UPDATE` 는 delete 파일 + 새 행이 든 data 파일을 추가하고 operation 은 `overwrite`. **`$files` 엔 data 파일(content=0) 만 나오고 delete 파일은 안 나온다**. `$partitions` 의 `row_count` 도 삭제를 빼지 않는다 (25 + 1 = 26).
- **시간 여행**: `FOR VERSION AS OF <snapshot_id>` (= `FOR SYSTEM_VERSION AS OF`), `FOR SYSTEM_VERSION BEFORE <id>`, `FOR TIMESTAMP AS OF <timestamp>`. `CALL iceberg.system.rollback_to_snapshot(schema, table, id)` 는 현재 스냅샷 포인터를 되돌리는 **새 스냅샷** 을 만든다 (스냅샷 수가 줄지 않는다). `expire_snapshots(schema, table, older_than, retain_last)` 가 실제로 지우며, 지운 스냅샷으로의 시간 여행은 실패한다.
- **스키마 진화**: `ADD COLUMN`/`RENAME COLUMN` 은 메타데이터만 바꾼다. 옛 파일의 새 열은 NULL. **롤백은 데이터(스냅샷) 만 되돌리고 스키마는 그대로** 다 (스키마 변경은 스냅샷이 아니라 metadata.json 의 schema 이력).
- **숨은 파티셔닝**: `partitioning = ARRAY['day(ts)', 'bucket(cat, 4)']`. 파티션 열이 테이블 열에 추가되지 않고(`DESCRIBE` 에 없음) 파일은 `data/ts_day=2024-01-01/cat_bucket=2/` 아래에 생긴다. `"t$partitions"` 는 `ts_day` 열로 보여준다. `WHERE ts >= ...` 는 `EXPLAIN (TYPE IO)` 에 `columnConstraints` 가 비어 있어도 실제로 파일을 건너뛴다 (`rawInputPositions` 로 확인: 1 vs 3).
- **changelog**: `"t$changelog"` 는 operation/ordinal/snapshotid/rowdata 로 행 변경을 보여주지만, **첫 스냅샷 이후의 변경만** 이고(스냅샷이 하나뿐이면 `not a parent ancestor` 에러) delete 파일이 있으면 `Delete files are currently not supported in changelog scans` 로 실패한다.
- **format-version 1**: 행 단위 `DELETE` 불가(파티션 전체만), `UPDATE` 불가. Hive 카탈로그에서 `SHOW TABLES` 엔 보이지만 읽으면 `Not a Hive table`.
- **pyiceberg**: HMS 포트를 열지 않아도 `StaticTable.from_metadata('s3://.../metadata/0000N-*.metadata.json', properties={'s3.endpoint': ...})` 로 읽을 수 있다. position delete 도 적용돼 Presto 와 같은 20 행이 나온다.

## 헷갈렸던 점 / 함정
- 시간 여행 구문이 Trino 의 `FOR VERSION AS OF` 와 같지만, Presto 는 `BEFORE` 와 `SYSTEM_VERSION`/`SYSTEM_TIME` 별칭도 있다.
- `expire_snapshots` 의 `older_than` 은 기본 5 일 전이라 방금 만든 스냅샷은 안 지워진다. 테스트는 미래 시각 + `retain_last=1` 을 줬다.
- `$manifests` 에는 `content` 열이 없다 (`path`, `length`, `partition_spec_id`, `added_snapshot_id`, ...).

## 오해 → 실제
- **오해**: `$files` 에 delete 파일이 `content=1` 로 같이 나온다.
  **실제**: data 파일만 나온다. delete 파일은 S3 목록과 `$snapshots.summary` 로만 확인된다 (`test_delete_and_update_are_merge_on_read`).
- **오해**: 숨은 파티션 프루닝은 `EXPLAIN (TYPE IO)` 의 `columnConstraints` 에 보인다.
  **실제**: 비어 있다. 프루닝은 되지만(읽은 행 1 vs 3) EXPLAIN IO 로는 안 보인다 (`test_hidden_partitioning_prunes_files`).
- **오해**: `$changelog` 는 모든 스냅샷의 변경을 보여준다.
  **실제**: 첫 스냅샷은 제외되고(스냅샷 하나면 에러), delete 파일이 있으면 실패한다 (`test_changelog_lists_changes_after_the_first_snapshot`).
- 맞은 예측: DELETE 가 parquet 을 다시 쓰지 않음(delete 파일 추가), 롤백이 새 스냅샷을 만듦, 롤백해도 스키마는 유지, v1 은 행 삭제 불가.

## 대응 테스트
- [tests/test_07_iceberg.py](../tests/test_07_iceberg.py)

## 참고
- Iceberg 커넥터: https://prestodb.io/docs/current/connector/iceberg.html (테이블 속성, 메타데이터 테이블, DELETE/UPDATE, Time Travel, 절차)
- Iceberg 스펙 — position delete: https://iceberg.apache.org/spec/#position-delete-files
- pyiceberg StaticTable: https://py.iceberg.apache.org/api/#static-table
