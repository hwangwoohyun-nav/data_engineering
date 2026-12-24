# 04. Unity Catalog 와 엔진 연결: 한 카탈로그를 Spark·DuckDB·delta-rs 가 같이 쓴다

**한 줄 요약**: UC 에 등록된 Delta 테이블은 어떤 엔진이든 "카탈로그에서 위치(와 자격 증명)를 받아 `_delta_log` 를 직접 읽는" 식으로 연다. delta-rs 로 쓴 테이블을 Spark(unitycatalog-spark 커넥터)와 DuckDB(uc_catalog 확장)가 읽고, Spark 가 커밋한 버전을 다른 엔진이 바로 본다. 스키마의 진실은 카탈로그가 아니라 `_delta_log` 다.

## 핵심 개념
- **경로를 맞춘다**: 테스트의 `UCServer` 는 호스트 디렉터리를 컨테이너 안 **같은 절대 경로**에 마운트한다(`-v DIR:DIR`). `file://` storage_location 을 서버·Spark·DuckDB·delta-rs 가 모두 열 수 있어야 하기 때문. (`/data` 로 마운트하면 호스트 엔진이 못 연다.)
- **Spark 연결**: `spark.jars.packages=io.unitycatalog:unitycatalog-spark_4.3_2.13:0.8.0,io.delta:delta-spark_2.13:4.5.0` — 커넥터 artifact 이름에 **Spark 마이너 버전**이 들어간다(`_4.3_2.13`; 버전 없는 `unitycatalog-spark_2.13` 은 Maven 에 없다). 설정: `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension`, `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`(없으면 Delta DDL 이 `DELTA_CONFIGURE_SPARK_SESSION_WITH_EXTENSION_AND_CATALOG` 로 거부), `spark.sql.catalog.learn=io.unitycatalog.spark.UCSingleCatalog`, `spark.sql.catalog.learn.uri=http://…`, `.token`, `spark.sql.defaultCatalog=learn`. 그러면 `SHOW TABLES IN learn.s`, `SELECT * FROM learn.s.t1`, `CREATE TABLE … USING delta LOCATION`, `INSERT`, `DROP TABLE` 이 UC 를 거친다.
- **DuckDB 연결**: `INSTALL uc_catalog; INSTALL delta; LOAD …; CREATE SECRET (TYPE UC, TOKEN 'none', ENDPOINT 'http://…'); ATTACH 'learn' AS learn (TYPE UC_CATALOG);` → `information_schema.tables` 에 UC 테이블이 보이고 `SELECT * FROM learn.s.t1` 이 된다. 쓰기는 아직 없다(읽기 전용).
- **delta-rs**: 카탈로그 REST 로 `storage_location` 을 받아 `DeltaTable(path)` 로 연다. 커넥터 없이 "카탈로그 = 위치 조회 서비스" 라는 본질이 가장 잘 보인다.
- **커밋 공유**: Spark `INSERT INTO learn.s.t1` 뒤 delta-rs 의 `version()` 이 0→1, DuckDB 의 `count(*)` 가 4. 모두 같은 `_delta_log` 를 읽으므로 엔진 간 캐시 없이 즉시 일관.
- **MANAGED vs EXTERNAL**: 위치 없는 `CREATE TABLE` 은 `None of catalog, schema or storage-root.tables server property has managed location configured` 로 실패(03장과 같은 이유). EXTERNAL 을 `DROP TABLE` 하면 카탈로그 항목만 사라지고 `_delta_log` 는 남는다.

## 헷갈렸던 점 / 함정
- 첫 실행은 Maven 에서 jar 를 받느라 몇 분 걸린다. ivy 캐시는 `.databricks/ivy`(gitignore).
- `spark.ui.showConsoleProgress=false` 를 안 주면 진행 막대가 stdout 을 덮어 로그 줄이 합쳐진다.
- 카탈로그를 거치지 않고 파일을 바꾸면(delta-rs 로 컬럼 추가) 카탈로그의 `columns` 는 그대로 2개, Spark 는 3개를 본다. 거버넌스(컬럼 권한, lineage) 는 카탈로그가 아는 스키마 기준이므로 Databricks 에서는 외부 도구로 UC 테이블 파일을 직접 고치지 않는다.

## 오해 → 실제
- **오해**: Spark 가 UC 를 통해 `CREATE TABLE` 하면 컬럼 메타데이터도 카탈로그에 등록된다.
  **실제**: OSS 커넥터는 `columns: []` 로 등록한다(위치·포맷만). 스키마는 엔진이 `_delta_log` 에서 읽는다. (`test_spark_writes_through_the_catalog_and_other_engines_see_the_commit`)
- **오해**: 커넥터 artifact 는 `unitycatalog-spark_2.13:0.8.0` 이다.
  **실제**: `unitycatalog-spark_4.3_2.13:0.8.0` 처럼 Spark 버전이 이름에 들어간다. (Spark fixture)
- **오해**: Delta 테이블을 UC 카탈로그로만 쓰면 `spark_catalog` 설정은 필요 없다.
  **실제**: `DeltaCatalog` 를 `spark_catalog` 에 걸지 않으면 Delta DDL 전부가 거부된다. (같은 fixture, 첫 실행 실패로 확인)

## 스스로 답해볼 질문
1. S3 위치였다면 각 엔진은 자격 증명을 어디서 받나? (03장 temporary-table-credentials — DuckDB 의 `TYPE UC` secret 이 이걸 쓴다)
2. 두 엔진이 동시에 같은 테이블에 커밋하면 누가 이기나? delta-rs 13장(동시성) 의 답이 그대로 적용되는 이유는?
3. Databricks 안에서는 `spark.table("cat.sch.t")` 만으로 되는 것이 여기선 설정 5줄이다. Databricks 런타임이 대신 해 주는 것은?

## 대응 테스트
- [tests/test_04_uc_engines.py](../tests/test_04_uc_engines.py)

## 참고
- UC OSS + Spark 연동: https://docs.unitycatalog.io/integrations/unity-catalog-spark/
- UC OSS + DuckDB: https://docs.unitycatalog.io/integrations/unity-catalog-duckdb/
- DuckDB uc_catalog 확장: https://duckdb.org/docs/stable/core_extensions/uc_catalog
- unitycatalog-spark (Maven): https://central.sonatype.com/artifact/io.unitycatalog/unitycatalog-spark_4.3_2.13
- Delta Lake 와 Spark 설정: https://docs.delta.io/latest/quick-start.html#python
