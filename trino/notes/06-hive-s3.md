# 06. Hive 커넥터와 객체 저장소

**한 줄 요약**: Hive 커넥터에서 **테이블 "정의"(열, 포맷, 위치, 파티션 목록)는 Hive Metastore 에, "데이터" 는 S3 의 디렉터리와 파일**에 있다. 파일 목록은 쿼리 때마다 S3 에서 읽으므로 다른 도구가 쓴 파일이 바로 보이지만, **파티션 디렉터리는 메타스토어에 등록해야** 보인다.

## 핵심 개념
- **환경**: `CREATE SCHEMA hive.s WITH (location = 's3://learn-lake/s/')`. 메타스토어(HMS 4.2.1, Derby 백엔드)도 S3 위치를 확인하므로 HMS 컨테이너에 hadoop-aws + AWS SDK v2 번들(`jars/download.sh`, 558MB) 과 `fs.s3.impl`/`fs.s3a.endpoint` 설정이 필요했다. Trino 쪽은 네이티브 S3(`fs.s3.enabled`, 00장).
- **CTAS = 파일 쓰기 + 메타스토어 등록**: `nation` 25행이 parquet 파일 하나(`<query_id>_<uuid>`, `created_by = parquet-mr-trino version 484`)로 쓰인다. 484 의 기본 포맷은 PARQUET. 숨은 열 `$path`, `$file_size`, `$file_modified_time` 으로 어느 파일에서 온 행인지 추적한다 (`test_ctas_writes_parquet_under_schema_location`).
- **파티션 = 디렉터리**: `partitioned_by = ARRAY['regionkey']` 면 `regionkey=0/` … 디렉터리 5개가 생기고 **파티션 열은 parquet 안에 없다**(디렉터리 이름이 값). `WHERE regionkey = 1` 은 그 디렉터리만 읽는다(`processedRows = 5`, pruning). `"t$partitions"` 로 파티션 목록. 기존 파티션에 INSERT 는 기본 APPEND, `hive.insert_existing_partitions_behavior = 'OVERWRITE'` 세션 속성이면 파티션 단위 교체 (`test_partitioned_table_is_directories`).
- **외부 테이블**: pyarrow 로 쓴 parquet 디렉터리에 `CREATE TABLE ... WITH (external_location = ..., format = 'PARQUET')` 로 정의만 얹는다. 파일을 하나 더 쓰면 **바로 보인다**(파일 목록은 쿼리 때 S3 listing). 열은 이름으로 맞추고 테이블에만 있는 열은 NULL. `DROP TABLE` 은 정의만 지우고 파일은 남는다 (`test_external_table_over_files_written_by_pyarrow`).
- **외부 파티션은 등록이 필요**: `k=1/`, `k=2/` 디렉터리가 있어도 `count(*) = 0`. `CALL hive.system.sync_partition_metadata(schema, table, 'ADD')` 가 S3 를 훑어 메타스토어에 넣어야 보인다. 새 디렉터리도 다시 sync 전엔 안 보인다. `register_partition` 절차는 기본 꺼져 있다(`hive.allow-register-partition-procedure`) (`test_partitions_of_external_table_need_sync`).
- **메타스토어가 아는 것과 모르는 것**: `"t$properties"` 로 테이블 속성을 본다. Hive 4 에선 "관리 테이블 = ACID" 라 Trino 는 **EXTERNAL + `external.table.purge=TRUE`** 로 만든다(그래서 SHOW CREATE 가 `external_location` 으로 보이면서도 DROP 이 데이터를 지운다). `trino_query_id`, `trino_version` 도 남긴다. CTAS 는 행 수 통계(`SHOW STATS`)를 바로 쓴다. S3 에서 파일을 지워도 테이블은 남고 비어 보인다 (`test_metastore_knows_definition_not_files`).

## 헷갈렸던 점 / 함정
- HMS 이미지(`apache/hive:standalone-metastore-4.2.1`)엔 `hadoop-aws` 는 있지만 **AWS SDK 번들이 없다**. 없으면 S3 위치를 만드는 순간 `NoClassDefFoundError: software/amazon/awssdk/...` 로 HMS 핸들러 스레드가 죽고 Trino 엔 "Socket is closed by peer" 로 보인다.
- Trino 는 `s3://` 스킴을 쓰고 Hadoop 은 `s3a://` 라 HMS 에 `fs.s3.impl=S3AFileSystem` 을 줘야 한다.
- `compose up --wait` 가 포트 충돌로 실패했을 때 HMS 컨테이너가 SIGTERM(143) 으로 같이 내려가 있었다. `docker compose ps` 로 전부 살아 있는지 확인한다.
- HMS 로그의 `NoClassDefFoundError: org/apache/hadoop/yarn/util/SystemClock` 은 compaction/housekeeping 스레드 것이라 무시해도 된다.

## 오해 → 실제
- **오해**: 스키마에 location 을 준 CTAS 테이블은 "관리 테이블" 로 등록된다.
  **실제**: HMS 4 에선 EXTERNAL + `external.table.purge=TRUE` 로 등록된다. 동작은 관리 테이블(DROP 이 데이터 삭제)과 같다. (`test_metastore_knows_definition_not_files`)
- **오해**: `register_partition` 으로 파티션 하나를 바로 등록할 수 있다.
  **실제**: 기본 `PERMISSION_DENIED`("register_partition procedure is disabled"). `sync_partition_metadata` 를 쓴다. (`test_partitions_of_external_table_need_sync`)
- **오해**: parquet `created_by` 에 "Trino" 가 들어간다.
  **실제**: `parquet-mr-trino version 484` (소문자). (`test_ctas_writes_parquet_under_schema_location`)
- **예측 (맞음)**: CTAS 는 parquet 파일 하나, 외부 테이블은 pyarrow 파일을 바로 읽음, 파티션은 sync 전엔 안 보임.

## 대응 테스트
- [tests/test_06_hive_s3.py](../tests/test_06_hive_s3.py)

## 참고
- Hive 커넥터: https://trino.io/docs/current/connector/hive.html (테이블 속성, 절차 `sync_partition_metadata`/`register_partition`, 숨은 열)
- 메타스토어: https://trino.io/docs/current/object-storage/metastores.html , S3: https://trino.io/docs/current/object-storage/file-system-s3.html
- Hive 4 standalone metastore 이미지: https://hub.docker.com/r/apache/hive , Hadoop S3A: https://hadoop.apache.org/docs/r3.4.1/hadoop-aws/tools/hadoop-aws/index.html
