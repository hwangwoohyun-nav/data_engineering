# 12. 다른 엔진과 메타스토어 공유: Spark

**한 줄 요약**: Spark 는 `enableHiveSupport()` + `hive.metastore.uris` 로 같은 HMS 를 보지만, Spark 4 내장 Hive 2.3.10 클라이언트는 HMS 4.2 가 없앤 `get_table` 을 불러 테이블을 못 가져온다. Hive 4.2.1 jar 를 `spark.sql.hive.metastore.jars=path` 로 주면(Java 21 필요) 양쪽이 서로 만든 텍스트/ORC/Parquet/파티션 테이블을 읽는다. 단 **Hive ACID 테이블은 Spark 가 못 읽고**(0행 또는 에러), 버킷은 서로 호환되지 않으며, 통계도 엔진마다 따로 쓴다.

## 핵심 개념
- **연결**: `spark.hadoop.hive.metastore.uris=thrift://host:9083`, `spark.sql.hive.metastore.version=4.1.0`(Spark 4.1 이 아는 최신 shim; 4.2.1 jar 로도 동작), `spark.sql.hive.metastore.jars=path` + `spark.sql.hive.metastore.jars.path=<hive/lib/*.jar>`. 기본(`builtin`, Hive 2.3.10) 은 `SHOW DATABASES` 는 되고 `SELECT` 는 `Invalid method name: 'get_table'`.
- **Spark 가 Hive 테이블을 읽을 때**: ORC/Parquet 는 `spark.sql.hive.convertMetastoreOrc/Parquet=true`(기본) 로 Hive SerDe 대신 **네이티브 리더**(`FileScan orc`, `PartitionFilters` 로 프루닝). 텍스트는 `Scan hive … LazySimpleSerDe`. `convertMetastoreOrc=false` 면 ORC 도 `Scan hive`.
- **Spark 가 만든 테이블을 Hive 가 볼 때**: `USING parquet`/기본 CTAS 는 HMS 에 Hive 호환 SerDe(`MapredParquetInputFormat`/`ParquetHiveSerDe`) 로 등록되고 `spark.sql.sources.provider`, `spark.sql.sources.schema`, `spark.sql.partitionProvider=catalog` 같은 Spark 전용 속성이 붙는다. 파티션도 HMS 에 등록돼 `SHOW PARTITIONS` 가 보인다. `STORED AS ORC` 는 Spark 속성 없는 보통 Hive 테이블. **HMS 의 EXTERNAL 번역은 Spark 가 만든 테이블에도** 적용된다 (`TRANSLATED_TO_EXTERNAL`).
- **버킷 비호환**: Spark `bucketBy(2, "id")` 테이블은 Hive 에 `Num Buckets: -1` 로 보이고(`spark.sql.sources.schema.numBuckets=2` 는 속성일 뿐) 파일 이름도 `part-0000N-…` 이라 Hive 는 그냥 읽는다. 반대로 Hive `CLUSTERED BY` 테이블은 Spark 가 버킷을 안 쓰고(`Exchange` 발생) **INSERT 도 막지 않아** 버킷 규칙을 안 따르는 `part-…orc` 파일이 섞인다 → Hive 의 TABLESAMPLE/bucket join 가정이 깨진다. Spark 자신의 버킷은 `GROUP BY id` 같은 데서만 `Bucketed: true` 로 쓰고 단순 필터는 `disabled by query planner`.
- **ACID**: full ACID(ORC, `delta_*/bucket_00000_0`) 는 네이티브 리더가 하위 디렉터리를 안 봐 **조용히 0행**, Hive SerDe 경로(`convertMetastoreOrc=false`) 는 `ORC split generation failed`. insert_only 텍스트 테이블도 `delta_… is a directory, which is not supported` 로 실패. Spark 로 읽으려면 Hive 쪽에서 비-ACID/Iceberg 로 바꾸거나 Hive Warehouse Connector 가 필요하다.
- **통계**: Hive INSERT 는 `numRows`/`COLUMN_STATS_ACCURATE` 를 쓰고, Spark INSERT 는 `numFiles` 만 갱신하며 `COLUMN_STATS_ACCURATE` 를 지운다(행 수는 낡은 채). Spark `ANALYZE` 는 `spark.sql.statistics.numRows` 만 쓰고 Hive 의 `numRows` 는 안 바꾼다. 엔진마다 따로 ANALYZE.
- **위치**: ACID(managed) 테이블은 DB 의 `MANAGEDLOCATION`, 나머지는 `LOCATION` 아래. `CREATE DATABASE … LOCATION … MANAGEDLOCATION …` 로 둘 다 호스트 경로에 두면 Spark(호스트) 와 HS2(컨테이너, 같은 경로로 마운트) 가 같은 파일을 본다.

## 헷갈렸던 점 / 함정
- **경로에 `.`/`_` 로 시작하는 디렉터리가 끼면 ACID 테이블이 0행으로 읽힌다** (Hive 가 숨김 경로 필터를 전체 경로에 적용). `.hive/data/...` 아래 MANAGEDLOCATION 을 줬더니 Hive 자신도 0행이었다. 그래서 호스트 쪽은 `hive/data`(→ `.hive/data` 심링크) 경로를 쓰고, 로컬 모드 웨어하우스도 `<topic>/data/warehouse` 로 바꿨다. 비-ACID 테이블은 영향 없다.
- Hive 4.2.1 jar 는 Java 21 로 컴파일돼 있어 Spark 도 Java 21(`JAVA_HOME=.hive/jre`) 로 띄워야 한다 (17 이면 `UnsupportedClassVersionError`).
- `SparkSession.builder.config("hive.metastore.uris", …)` 는 "Ignoring non-Spark config property" 경고가 나도 동작하지만 `spark.hadoop.` 접두어가 정석.

## 오해 → 실제
- **오해**: Spark 4 기본 Hive 클라이언트로 HMS 4.2 테이블을 읽는다.
  **실제**: `Invalid method name: 'get_table'`. Hive 4 jar + Java 21 필요. `test_builtin_hive_client_cannot_talk_to_hms_4`.
- **오해**: Spark 는 Hive 버킷 테이블에 INSERT 를 거부한다.
  **실제**: 거부 없이 버킷 규칙을 어긴 파일을 쓴다. `test_hive_bucketed_table_from_spark`.
- **오해**: ACID 테이블을 읽으면 에러가 난다.
  **실제**: 네이티브 리더는 에러 없이 0행 (SerDe 경로만 에러). `test_spark_cannot_read_full_acid_tables`.
- **오해**: Spark `ANALYZE` 가 Hive 의 `numRows` 도 갱신한다.
  **실제**: `spark.sql.statistics.numRows` 만. `test_stats_written_by_each_engine`.
- (맞은 예측) 네이티브 ORC/Parquet 리더와 파티션 프루닝, Spark 테이블의 `spark.sql.sources.*` 속성과 Hive 호환 SerDe, EXTERNAL 번역 적용, Spark 버킷은 Hive 에 -1.

## 대응 테스트
- [tests/test_12_spark.py](../tests/test_12_spark.py) (`uv sync --group spark`, `scripts/hive-local.sh fetch` 로 받은 Hive 4.2.1 jar + Java 21 이 없으면 skip)

## 참고
- Spark Hive 연동/메타스토어 버전: https://spark.apache.org/docs/latest/sql-data-sources-hive-tables.html
- Spark 버킷: https://spark.apache.org/docs/latest/sql-performance-tuning.html , Hive ACID 와 Spark: https://cwiki.apache.org/confluence/display/Hive/Hive+Transactions#HiveTransactions-Limitations
- HMS 번역(`MetastoreDefaultTransformer`): https://cwiki.apache.org/confluence/display/Hive/Managed+vs.+External+Tables
