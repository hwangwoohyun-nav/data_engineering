# 11. Iceberg 테이블 (Hive 4 내장)

**한 줄 요약**: Hive 4 는 `STORED BY ICEBERG` 로 Iceberg v2 테이블을 만들고 UPDATE/DELETE/MERGE(기본 merge-on-read), 메타데이터 테이블, 타임 트래블, 브랜치/태그, 파티션·스키마 진화, `CONVERT TO ICEBERG`(파일 복사 없는 인플레이스 마이그레이션) 를 지원한다. pyiceberg 0.12 의 HiveCatalog 는 HMS 4.2 가 없앤 Thrift 메서드를 써서 못 쓰고, 메타데이터 파일을 직접 읽는 것은 Hive 가 넣는 열 통계 blob 때문에 `hive.iceberg.stats.source=metastore` 일 때만 된다.

## 핵심 개념
- **생성**: `CREATE TABLE t (…) PARTITIONED BY (dt STRING) STORED BY ICEBERG [LOCATION …]`. `Table Type: EXTERNAL_TABLE`(Iceberg 는 늘 external, ACID 는 Iceberg 자체가 담당), SerDe `HiveIcebergSerDe`, TBLPROPERTIES 에 `table_type=ICEBERG`, `format-version=2`, `metadata_location`, `current-snapshot-id`, `write.update/delete/merge.mode=merge-on-read`. 디렉터리는 `data/`(Hive 식 `dt=…` 하위), `metadata/`(`0000N-….metadata.json`, manifest avro), `stats/`(Hive 열 통계 puffin), `temp/`. `DESCRIBE FORMATTED` 에 `# Partition Transform Information` 절.
- **메타데이터 테이블**: `db.t.snapshots`(snapshot_id, parent_id, operation, summary), `.files`(content 0=데이터, `partition` 은 예약어라 백틱, record_count), `.delete_files`, `.manifests`, `.refs`, `.history`, `.metadata_log_entries`, `.partitions`. **반드시 `db.t.xxx` 세 부분** 으로 쓴다. `history.made_current_at` 같은 timestamp-with-local-tz 열은 impyla 가 못 받으므로 `cast(… AS string)` (`… GMT`).
- **MOR vs COW**: 기본 MOR 에서 UPDATE 는 position delete 파일(`-pos-deletes.parquet`, content=1) + 새 데이터 파일을 더하고 옛 파일은 남긴다 (snapshot operation `overwrite`). `write.update.mode/delete.mode=copy-on-write` 로 바꾸면 영향받는 파일을 다시 써서 교체하고 delete 파일이 늘지 않는다.
- **타임 트래블**: `SELECT … FROM t FOR SYSTEM_VERSION AS OF <snapshot_id | '브랜치' | '태그'>`, `FOR SYSTEM_TIME AS OF '<ts>'`(미래 = 현재, 첫 스냅샷 이전은 에러). `ALTER TABLE t EXECUTE ROLLBACK(<snapshot_id>)` 은 포인터만 옮기고 스냅샷은 남긴다. `EXECUTE EXPIRE_SNAPSHOTS('<ts>')` 로 지운다.
- **브랜치/태그**: `ALTER TABLE t CREATE BRANCH b1` / `CREATE TAG v1`, 브랜치 읽기·쓰기는 **`db.t.branch_b1`** (db 없이 `t.branch_b1` 은 `t` 를 db 로 본다). main 은 영향 없음. `DROP BRANCH/TAG`. `.refs` 에 나온다.
- **진화**: `ALTER TABLE t SET PARTITION SPEC (dt, bucket(4, id))` 뒤 새 파일만 새 레이아웃(`dt=…/id_bucket_4=…`), 옛 파일은 옛 레이아웃인 채 같이 읽힌다. `ADD COLUMNS`, `CHANGE COLUMN v label STRING`(이름 변경) 도 field id 기반이라 옛 파일을 그대로 읽는다. metadata.json 의 `schemas`/`partition-specs` 에 이력이 쌓인다.
- **마이그레이션**: `ALTER TABLE plain CONVERT TO ICEBERG` 는 기존 Parquet/ORC/Avro 파일을 **복사하지 않고** 그대로 가리킨다 (`.files` 의 `file_path` 가 원래 `000000_0`). `MIGRATED_TO_ICEBERG=true`, 옛 파일엔 field id 가 없어 `schema.name-mapping.default` 로 읽는다. 두 번은 안 된다.
- **pyiceberg**: `load_catalog(type="hive", uri="thrift://…:9083")` 의 `list_namespaces` 는 되지만 `load_table` 은 `Invalid method name: 'get_table'` (10장과 같은 이유). 대신 HMS 에서 `metadata_location` 을 얻어 `StaticTable.from_metadata(path)` 로 읽는다. 단 기본 `hive.iceberg.stats.source=iceberg` 면 metadata.json `statistics` 에 `ColumnStatisticsObj` blob 이 들어가 pyiceberg 가 `ValidationError` 를 낸다 → `SET hive.iceberg.stats.source=metastore` 로 만든 테이블은 읽힌다.

## 헷갈렸던 점 / 함정
- 호스트 pyiceberg 가 `file:` 경로를 읽으려면 컨테이너와 호스트 경로가 같아야 한다. compose 가 `.hive/data` 를 `/opt/hive/data` 와 **호스트의 절대 경로** 두 곳에 마운트하고, 테스트는 `HOST_DATA/custom/<db>/<t>` 를 LOCATION 으로 준다.
- `DESCRIBE FORMATTED` 의 TBLPROPERTIES 값은 따옴표가 `\"` 로 이스케이프돼 있어 JSON 으로 바로 못 읽는다.
- Hive 4.2.1 의 Iceberg 는 1.9.1 (`current-snapshot-summary` 의 `iceberg-version`).

## 오해 → 실제
- **오해**: pyiceberg HiveCatalog 로 Hive 가 만든 Iceberg 테이블을 바로 읽는다.
  **실제**: HMS 4.2 에 `get_table` 이 없어 실패하고, 메타데이터 파일 직접 읽기도 Hive 통계 blob 때문에 기본 설정에선 실패. `test_pyiceberg_cannot_use_hms4_catalog_but_can_read_metadata_file`.
- **오해**: 테이블 디렉터리는 `data/`, `metadata/` 둘이다.
  **실제**: `stats/`, `temp/` 도 생긴다. `test_create_iceberg_table_layout`.
- **오해**: 브랜치 쓰기는 `t.branch_b1`.
  **실제**: `db.t.branch_b1` (세 부분). `test_branches_and_tags`.
- (맞은 예측) MOR 기본과 delete 파일, ROLLBACK 은 스냅샷 유지, CONVERT 는 파일 복사 없음, 파티션 진화 뒤 옛 파일 레이아웃 유지, 이름 변경 뒤 옛 파일 읽힘.

## 대응 테스트
- [tests/test_11_iceberg.py](../tests/test_11_iceberg.py)

## 참고
- Hive Iceberg 통합: https://cwiki.apache.org/confluence/display/Hive/Hive+Iceberg+Integration , Iceberg 쪽 Hive 문서: https://iceberg.apache.org/docs/latest/hive/
- 브랜치/태그: https://iceberg.apache.org/docs/latest/branching/ , 메타데이터 테이블: https://iceberg.apache.org/docs/latest/spark-queries/#inspecting-tables
- pyiceberg Hive catalog: https://py.iceberg.apache.org/configuration/#hive-catalog , StaticTable: https://py.iceberg.apache.org/api/#static-table
