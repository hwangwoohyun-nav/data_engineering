# 06. Hive 커넥터와 S3

**한 줄 요약**: Hive 커넥터(`hive-hadoop2`)에서 "테이블" 은 **메타스토어의 정의 + S3 의 파일 디렉터리** 다. CTAS 는 스키마 location 아래에 ORC 파일을 쓰고, 파티션은 `col=값/` 디렉터리이며, 외부 테이블은 파일을 쓰면 바로 보이지만 파티션은 `sync_partition_metadata` 로 등록해야 보인다. 삭제는 파티션 단위만 되고 UPDATE 는 없다.

## 핵심 개념
- **구성**: `connector.name=hive-hadoop2`, `hive.metastore.uri=thrift://...:9083`, S3 는 `hive.s3.endpoint`/`hive.s3.path-style-access`/`hive.s3.aws-access-key` 등 `hive.s3.*` (Trino 의 `hive.s3.*` 와 이름은 같지만 커넥터 이름이 다르다). 외부 테이블에 쓰려면 `hive.non-managed-table-writes-enabled=true`, DROP 하려면 `hive.allow-drop-table=true`.
- **HMS 도 S3 를 본다**: `CREATE SCHEMA ... WITH (location = 's3://...')` 에서 메타스토어가 그 경로를 검증/생성하므로 HMS 컨테이너에 `hadoop-aws` + **AWS SDK v2 번들 jar** 가 있어야 한다. 공식 `apache/hive:standalone-metastore-4.2.1` 이미지엔 hadoop-aws 는 있지만 SDK 번들이 없어 `NoClassDefFoundError: software/amazon/awssdk/core/exception/SdkException` 으로 `create_database` 가 죽는다 (Presto 쪽엔 `Socket is closed by peer` 로만 보인다). `scripts/fetch-hms-jars.sh` 가 받아서 마운트한다.
- **CTAS**: 기본 포맷 ORC(`hive.storage-format`), 파일 이름은 `<query_id>_<uuid>`. `"$path"`/`"$file_size"`/`"$file_modified_time"` 숨은 열로 행이 어느 파일에서 왔는지 본다. `"t$properties"` 로 메타스토어 속성(`numrows`, `presto_version`, `presto_query_id`, ...) 을 본다.
- **HMS 4 에선 전부 EXTERNAL**: Presto 가 만든 "관리" 테이블도 메타스토어엔 `external=TRUE, external.table.purge=TRUE` 로 등록된다 (Hive 4 는 관리 테이블 = ACID 이므로). 그래서 `SHOW CREATE TABLE` 이 `external_location` 을 보여주면서도 `DROP TABLE` 은 데이터를 지운다. 사용자가 `external_location` 으로 만든 테이블은 DROP 해도 파일이 남는다.
- **파티션 = 디렉터리**: `partitioned_by = ARRAY['regionkey']` 로 만들면 `regionkey=0/`, `regionkey=1/` 아래에 파일이 생기고 (파티션 열은 파일 안에 없다), `"t$partitions"` 로 목록을 본다. `EXPLAIN (TYPE IO)` 의 `columnConstraints` 로 파티션 프루닝 조건이 내려갔는지, `"$path"` 로 실제로 그 디렉터리만 읽었는지 확인한다.
- **DML 한계**: `DELETE` 는 **파티션 전체를 지우는 조건** 만 된다 (`DELETE ... WHERE regionkey = 4` → 디렉터리 삭제). 행 조건은 `NOT_SUPPORTED: only supports delete where one or more partitions are deleted entirely`. `UPDATE` 는 `does not support update`. 행 단위 갱신이 필요하면 Iceberg(07장).
- **외부 테이블**: pyarrow 로 쓴 parquet 디렉터리에 `WITH (format = 'PARQUET', external_location = 's3://...')` 로 정의를 얹는다. **디렉터리가 미리 있어야** 만들 수 있다 (`External location is not a valid file system URI`). 파일을 하나 더 쓰면 다음 쿼리에 바로 보인다 (쿼리 때 S3 listing). INSERT 도 된다 (파일이 추가됨). DROP 은 정의만 지운다.
- **외부 파티션은 등록 필요**: `country=KR/` 디렉터리가 있어도 `count(*) = 0`. `CALL hive.system.sync_partition_metadata(schema, table, 'ADD'|'DROP'|'FULL')` 가 S3 를 훑어 메타스토어에 넣는다. 나중에 추가한 디렉터리도 다시 sync 전엔 안 보인다.
- **DROP SCHEMA** 는 비어 있어야 한다 (`SCHEMA_NOT_EMPTY`). 외부 테이블이 남긴 파일은 스키마를 지워도 S3 에 남는다.

## 헷갈렸던 점 / 함정
- HMS 가 멈췄을 때 Presto 의 에러는 `Failed connecting to Hive metastore` 또는 `Socket is closed by peer` 뿐이다. 원인은 HMS 로그(`docker logs learn-presto-hms`) 에서 찾아야 한다.
- HMS 로그의 `NoClassDefFoundError: org/apache/hadoop/yarn/util/SystemClock` 는 compactor/housekeeping 스레드만 못 뜨는 것이라 무시해도 된다. S3 쪽 `SdkException` 이 진짜 문제다.
- `SHOW STATS FOR` 는 CTAS 직후 행 수(25) 만 있고 열 통계는 NULL 이다. `ANALYZE` 는 09장.

## 오해 → 실제
- **오해**: CTAS 로 만든 테이블은 메타스토어에 `MANAGED_TABLE` 로 등록되고 `SHOW CREATE TABLE` 엔 `external_location` 이 안 나온다.
  **실제**: HMS 4 라 `external=TRUE` + `external.table.purge=TRUE` 로 등록되고 `SHOW CREATE TABLE` 에 `external_location` 이 찍힌다. 동작(DROP 이 데이터 삭제) 은 관리 테이블과 같다 (`test_ctas_writes_orc_files_under_schema_location`, `test_drop_deletes_data_only_for_tables_presto_created`).
- **오해**: `external_location` 은 아직 없는 경로여도 된다 (만들면서 디렉터리를 생성).
  **실제**: `INVALID_TABLE_PROPERTY: External location is not a valid file system URI`. 디렉터리(파일) 가 먼저 있어야 한다 (`test_external_table_over_parquet_written_by_pyarrow`).
- 맞은 예측: 기본 ORC, 파티션 = 디렉터리, 파티션 단위 DELETE 만, 외부 파티션은 sync 필요, 외부 테이블 DROP 은 파일을 남김.

## 대응 테스트
- [tests/test_06_hive_s3.py](../tests/test_06_hive_s3.py)

## 참고
- Hive 커넥터: https://prestodb.io/docs/current/connector/hive.html (테이블 속성 `format`/`partitioned_by`/`external_location`, 절차 `sync_partition_metadata`, 숨은 열 `$path`)
- Amazon S3 설정(`hive.s3.*`): https://prestodb.io/docs/current/connector/hive.html#amazon-s3-configuration
- Hive 4 의 외부 테이블 purge: https://cwiki.apache.org/confluence/display/Hive/Managed+vs.+External+Tables
