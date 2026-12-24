# 07. Iceberg 커넥터

**한 줄 요약**: Iceberg 테이블은 **메타데이터 JSON → 매니페스트 리스트(snap-*.avro) → 매니페스트 → 데이터/delete 파일** 의 트리이고, 모든 변경은 새 스냅샷이다. Trino 의 DELETE/UPDATE 는 기본(format v2) **merge-on-read** 라 데이터 파일을 다시 쓰지 않고 delete 파일을 더하며, 스키마 변경도 파일을 건드리지 않는다. 카탈로그를 공유하면 pyiceberg 와 같은 테이블을 양방향으로 쓴다.

## 핵심 개념
- **파일 구조**: CTAS 하나로 `metadata/*.metadata.json`(현재 스키마·스냅샷 목록), `metadata/snap-*.avro`(매니페스트 리스트)와 매니페스트 avro, `metadata/*.stats`(Puffin 통계), `data/*.parquet` 가 생긴다. 테이블 위치엔 uuid 가 붙는다(같은 이름 재생성 대비). `$snapshots`, `$manifests`, `$history`, `$refs`, `$properties`, `$files`, `$partitions` 메타데이터 테이블로 안을 본다 (`test_table_is_metadata_json_plus_manifests_plus_parquet`).
- **merge-on-read DML**: `DELETE ... WHERE nationkey = 1` 은 데이터 파일을 그대로 두고 **positional delete 파일(content=1, 1행)** 을 추가한다. `UPDATE` 는 delete 파일 + 새 데이터 파일(overwrite 스냅샷). 읽을 때 합쳐지므로 결과는 맞지만 파일이 는다. `ALTER TABLE ... EXECUTE optimize` 가 delete 를 적용해 데이터 파일 하나로 다시 쓴다. `expire_snapshots(retention_threshold => '0s')` 는 기본 최소 보존 7일에 막히고(`INVALID_PROCEDURE_ARGUMENT`), 세션 속성 `iceberg.expire_snapshots_min_retention = '0s'` 로 풀 수 있다 (`test_delete_and_update_are_merge_on_read_then_optimize`).
- **타임 트래블과 롤백**: `FOR VERSION AS OF <snapshot_id>`, `FOR TIMESTAMP AS OF <ts>`. `ALTER TABLE t EXECUTE rollback_to_snapshot(<id>)` 은 현재 포인터만 옮기고 스냅샷은 남긴다(`$history` 에 기록) (`test_time_travel_and_rollback`).
- **스키마 진화는 메타데이터만**: ADD/RENAME/DROP COLUMN 뒤에도 `$files` 가 그대로다. 열은 이름이 아니라 **id** 로 매핑되므로 이름을 바꿔도 옛 파일을 읽고, 새 열은 옛 행에서 NULL 이다 (`test_schema_evolution_does_not_rewrite_files`).
- **숨은 파티션**: `partitioning = ARRAY['month(ts)', 'bucket(id, 2)']` 처럼 **변환**으로 파티션을 정의한다. 디렉터리는 `ts_month=2024-01/id_bucket=0/` 로 생기고, 사용자는 파티션 열을 모른 채 `WHERE ts >= ...`, `WHERE id = 3` 만 써도 pruning 된다(`processedRows`). `$partitions` 의 `partition.ts_month` 는 1970-01 부터 센 달 수(648 = 2024-01) (`test_hidden_partitioning_with_transforms`).
- **MERGE**: `MERGE INTO ... WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT` 로 upsert (`test_merge_upsert`).
- **같은 메타스토어, 다른 커넥터**: Iceberg 테이블은 HMS 에 `table_type=ICEBERG` 로 등록되어 `hive` 카탈로그의 `SHOW TABLES` 엔 보이지만 읽으면 `UNSUPPORTED_TABLE_TYPE`("Cannot query Iceberg table") 다 (`test_hive_connector_refuses_iceberg_table_in_same_metastore`). 둘 다 쓰려면 `lakehouse` 커넥터.
- **JDBC 카탈로그 공유**: `iceberg_jdbc` 카탈로그(`iceberg.catalog.type=jdbc`, PostgreSQL 의 `iceberg_tables`)와 pyiceberg `SqlCatalog` 가 같은 테이블을 본다. Trino CTAS → pyiceberg 읽기/append → Trino 가 새 스냅샷을 보고, pyiceberg 가 만든 테이블도 Trino 가 읽는다. 메타데이터 테이블은 Trino 가 만들지 않으므로 pyiceberg 의 `create_tables()` 로 먼저 만든다. pyiceberg 스냅샷엔 `engine-name` 이 없다 (`test_pyiceberg_shares_the_jdbc_catalog`).

## 헷갈렸던 점 / 함정
- **pyiceberg 의 Hive 카탈로그는 HMS 4 와 안 맞는다**: `get_table` 을 호출하는데 Hive 4 는 `get_table_req` 만 있어 `Invalid method name: 'get_table'`. 그래서 HMS 대신 JDBC 카탈로그를 공유했다 (HMS 포트 19083 은 열어 두었다).
- **HMS 4 의 열 타입 호환성 검사**: Iceberg 테이블의 DROP COLUMN 이 `ICEBERG_COMMIT_ERROR`("columns have types incompatible with the existing columns in their respective positions") 로 실패했다. HMS 가 열 **위치**로 타입을 비교하기 때문. `metastore.disallow.incompatible.col.type.changes=false` 를 HMS 에 넣어 껐다.
- `$partitions` 의 `partition` 은 row 타입이라 파이썬에선 tuple 로 온다. SQL 에서 `partition.ts_month` 로 꺼내는 게 편하다.
- `bucket(id, 2)` 는 해시라 id 1,2 가 같은 bucket(0) 에 갈 수 있다. 파티션 수를 단정하지 말 것.

## 오해 → 실제
- **오해**: CTAS 가 만드는 파일은 metadata.json, 매니페스트, parquet 세 종류다.
  **실제**: Puffin 통계 파일(`metadata/*.stats`)도 함께 쓴다. (`test_table_is_metadata_json_plus_manifests_plus_parquet`)
- **오해**: pyiceberg 는 Hive 카탈로그로 같은 HMS 의 테이블을 바로 읽는다.
  **실제**: HMS 4.x 와는 thrift 메서드가 달라 실패한다. JDBC(또는 REST) 카탈로그로 공유해야 한다. (`test_pyiceberg_shares_the_jdbc_catalog`)
- **오해**: Hive 커넥터로 Iceberg 테이블을 읽으면 사용자 오류(TrinoUserError)다.
  **실제**: `TrinoExternalError` / `UNSUPPORTED_TABLE_TYPE`. (`test_hive_connector_refuses_iceberg_table_in_same_metastore`)
- **예측 (맞음)**: DELETE 는 parquet 을 다시 쓰지 않고 delete 파일을 더한다, `expire_snapshots` 는 기본 보존 기간에 막힌다.

## 대응 테스트
- [tests/test_07_iceberg.py](../tests/test_07_iceberg.py)

## 참고
- Iceberg 커넥터: https://trino.io/docs/current/connector/iceberg.html (메타데이터 테이블, `optimize`/`expire_snapshots`/`rollback_to_snapshot`, 파티션 변환, JDBC 카탈로그)
- Iceberg 스펙(스냅샷/매니페스트/delete 파일): https://iceberg.apache.org/spec/
- pyiceberg SQL 카탈로그: https://py.iceberg.apache.org/configuration/#sql-catalog
