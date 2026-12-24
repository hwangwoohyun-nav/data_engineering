# 12. Spark 연계

한 줄 요약: pyiceberg 로 만든 테이블은 Spark 가 **그대로** 읽고 쓴다 — 같은 REST 카탈로그와 S3 를 보기만 하면 된다. 차이는 엔진의 능력이다: Spark 는 merge-on-read(delete 파일), `MERGE INTO`, 정렬 쓰기, compaction·expire·orphan 정리 프로시저를 갖고, pyiceberg 는 copy-on-write 쓰기와 읽기에 집중한다.

## 환경

- `uv sync --group spark` (pyspark 4.1.4), Java 17, 11장의 docker compose. Spark 가 Maven 에서 `iceberg-spark-runtime-4.1_2.13:1.11.0` + `iceberg-aws-bundle:1.11.0` 을 받는다 (`.spark/ivy`, gitignore, 첫 실행 ~100MB).
- Spark 설정: `spark.sql.extensions=...IcebergSparkSessionExtensions`, `spark.sql.catalog.rest=org.apache.iceberg.spark.SparkCatalog`, `.type=rest`, `.uri`, `.io-impl=org.apache.iceberg.aws.s3.S3FileIO`, `.s3.endpoint`, `.s3.path-style-access=true`, `.s3.access-key-id/secret-access-key`, `.client.region`. 테스트는 같은 카탈로그를 `rest`(`cache-enabled=false`) 와 `cached`(기본값) 두 이름으로 등록한다.
- pyspark 4.3 이 아니라 4.1 인 이유: Iceberg 1.11 의 Spark runtime 은 4.1 까지다. 런타임 jar 와 pyspark 의 minor 버전을 맞춘다.

## 핵심 개념

- **타입 매핑**: pyiceberg `TimestampType` = Spark `timestamp_ntz`. 파티션 `day(ts)` 는 `DESCRIBE` 에 `days(ts)` 로 보이고 `ts >= TIMESTAMP_NTZ '...'` 필터로 pruning 된다. 메타데이터 테이블은 `rest.ns.t.files / .snapshots / .history / .delete_files`, 타임 트래블은 `VERSION AS OF <snapshot-id>`.
- **summary 에 `spark.app.id`**: Spark 커밋은 스냅샷 summary 에 app id 를 남긴다. 누가 썼는지 구분된다.
- **merge-on-read**: 테이블 속성 `write.delete.mode / write.update.mode / write.merge.mode = merge-on-read` 면 Spark `DELETE/UPDATE/MERGE` 가 데이터 파일을 다시 쓰지 않고 **position delete 파일**(`content=1`, `...-deletes.parquet`, 데이터 파일 경로 + 행 번호) 을 쓴다. 같은 데이터 파일을 겨냥한 delete 가 다시 생기면 Spark 1.11 은 하나로 합쳐 다시 쓴다 (record_count 2 인 파일 하나). pyiceberg 는 읽을 때 delete 파일을 적용해 정확한 행을 돌려준다 (`inspect.delete_files()`).
- **delete 파일이 있는 테이블에 pyiceberg 가 쓰면**: append 는 당연히 되고, `delete(filter)` 도 된다 — 기존 delete 를 적용한 뒤 파일을 copy-on-write 로 다시 쓴다. 그러나 옛 position delete 파일은 manifest 에 그대로 남아 **이미 없는 데이터 파일을 가리키는 dangling delete** 가 된다. 결과는 맞지만 쓰레기다. `rewrite_position_delete_files` 는 이를 안 건드리고, `rewrite_data_files(options => map('rewrite-all','true','remove-dangling-deletes','true'))` 가 새 스냅샷에서 뺀다.
- **Spark 카탈로그 캐시**: `spark.sql.catalog.<name>.cache-enabled` 기본 true, 만료 30초. 다른 writer(pyiceberg) 가 커밋해도 Spark 는 캐시된 metadata 로 옛 행을 돌려준다. `REFRESH TABLE` 이나 `cache-enabled=false`. 여러 엔진이 한 테이블을 쓰면 이게 첫 번째 함정.
- **프로시저** (`CALL rest.system.<proc>(table => 'ns.t', ...)`)
  - `rewrite_data_files(options => map('min-input-files','2'))`: 작은 파일 5개 → 1개, operation `replace`, 데이터는 그대로.
  - `expire_snapshots(older_than => TIMESTAMP ..., retain_last => 1)`: 참조되지 않는 **파일까지 S3 에서 지운다** (`deleted_data_files_count`). 09장 pyiceberg 는 metadata 만 지우던 것과 대비.
  - `rewrite_position_delete_files`, `remove_orphan_files` 도 있다.
- **정렬 쓰기**: `ALTER TABLE ... WRITE ORDERED BY id` 뒤 Spark INSERT 는 정렬해서 쓰고 파일의 `sort_order_id=1` 을 찍는다 (06장 pyiceberg 는 정렬 안 함).

## 실습 순서

1. pyiceberg 가 day 파티션 테이블을 쓰고 Spark 가 count/pruning/DESCRIBE.
2. Spark INSERT → pyiceberg refresh 전후, summary 의 spark.app.id.
3. MoR 테이블에 Spark DELETE/MERGE → delete 파일 모양과 pyiceberg 읽기.
4. 그 테이블에 pyiceberg delete → dangling delete, 프로시저로 정리.
5. cached 카탈로그로 오래된 결과 재현, REFRESH TABLE.
6. rewrite_data_files, expire_snapshots(S3 파일 삭제), WRITE ORDERED BY, VERSION AS OF.

## 헷갈렸던 점 / 함정

- 캐시 때문에 처음엔 "pyiceberg 가 delete 파일 있는 테이블에 쓰면 Spark 가 다른 데이터를 본다" 고 오해할 뻔했다. 캐시를 끄니 완전히 일치했다. 교차 엔진 테스트에선 캐시를 먼저 끈다.
- `rewrite_data_files` 는 바꿀 게 없으면 커밋을 안 만든다 (`min-input-files` 이하). dangling 제거도 그 커밋에 실려 가므로 `rewrite-all=true` 로 강제해야 했다. 프로시저 결과의 `removed_delete_files_count` 는 0 이었지만 manifest 에서는 빠졌다.
- 프로시저 결과 행의 열 수가 버전마다 다르다 (`rewrite_data_files` 는 5열). 튜플 언패킹 전에 한 번 출력해 보는 게 안전하다.
- Spark 세션 기동 + jar 해석에 ~5초, 모듈 전체 ~12초. 세션은 module 스코프 하나로 공유한다.

## 오해 → 실제

- 오해: delete 파일이 있는 테이블에 pyiceberg 로 행을 지우면 거부된다. → 실제: 된다. 기존 delete 를 적용한 뒤 copy-on-write. 다만 옛 delete 파일이 dangling 으로 남는다.
- 오해: `MERGE INTO` 의 update 는 delete 파일을 하나 더 만든다 (총 2개). → 실제: 같은 데이터 파일의 delete 는 하나로 합쳐 다시 쓴다 (파일 1개, record_count 2).
- 오해: `rewrite_position_delete_files` 가 dangling delete 를 치운다. → 실제: 안 치운다. `rewrite_data_files(remove-dangling-deletes)` 가 치운다.
- (맞은 예측) Spark 는 pyiceberg 테이블을 그대로 읽는다. expire_snapshots 프로시저는 S3 파일을 지운다. rewrite_data_files 로 5 → 1.

## 스스로 답해볼 질문

- pyiceberg 로 만든 테이블을 Spark 가 그대로 읽나? → 읽고 쓴다. 포맷·카탈로그가 공유되므로 "어느 도구로 만들었나" 는 의미가 없다.
- merge-on-read 는 무엇을 바꾸나? → 쓰기 비용(파일 재작성) 을 읽기 비용(delete 파일 적용) 으로 옮긴다. 주기적으로 compaction 해서 다시 되돌려야 한다.
- 운영에서 pyiceberg 와 Spark 의 역할 분담은? → pyiceberg: 가벼운 적재·조회·메타데이터 점검. Spark: 대량 DML, MERGE, compaction/expire/orphan 같은 유지보수.

## 대응 테스트

- [tests/test_12_spark.py](../tests/test_12_spark.py) (`uv sync --group spark`, docker compose)

## 참고

- Iceberg Spark 시작: https://iceberg.apache.org/docs/latest/spark-getting-started/
- Spark 프로시저 (rewrite_data_files, expire_snapshots, remove_orphan_files, rewrite_position_delete_files): https://iceberg.apache.org/docs/latest/spark-procedures/
- Spark 쓰기 (write.delete.mode 등): https://iceberg.apache.org/docs/latest/spark-writes/
- Spark 설정 (cache-enabled): https://iceberg.apache.org/docs/latest/spark-configuration/
- 스펙 — Position delete files: https://iceberg.apache.org/spec/#position-delete-files
