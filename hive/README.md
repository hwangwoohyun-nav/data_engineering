# Apache Hive

한 줄 요약: 파일(HDFS/객체 저장소/로컬)을 **테이블처럼 보이게 하는 메타데이터 계층(Metastore) + SQL 을 분산 잡으로 바꾸는 실행 계층(HiveServer2 + Tez)**. 요즘은 Hive 로 쿼리하는 일보다 Spark/Trino/Iceberg 가 **Hive Metastore 를 공용 카탈로그로 쓰는** 일이 많아서, "테이블이 메타스토어에 어떻게 기록되고 파일이 어떻게 놓이는지" 를 중심으로 배운다.

- 버전: 서버 Hive 4.2.1 (`apache/hive:4.2.1`, Hadoop 3.4.1 + Tez 0.10.5 local mode), 메타스토어 백엔드 PostgreSQL 15, 클라이언트 impyla 0.24.0 (기본) · PyHive 0.7.0 (비교) · pymetastore 0.4.2 (HMS Thrift) · pyarrow 27 (`pyproject.toml`, uv.lock 으로 고정), Python 3.12
- 띄우기 (둘 중 하나, 포트는 같다):
  - docker: `cp .env.example .env && docker compose up -d --wait` (HiveServer2 `127.0.0.1:10000`, Web UI `:10002`, HMS `:9083`, PostgreSQL `:15434`). 내리기 `docker compose down -v`.
  - 데이터는 두 모드 모두 `.hive/data`(웨어하우스/스테이징). 호스트의 `hive/data` 는 거기로 가는 심링크(자동 생성)이고 compose 가 컨테이너에도 같은 절대 경로로 마운트해 pyiceberg/Spark(11~12장) 가 같은 `file:` 경로를 읽는다. 경로에 `.`/`_` 로 시작하는 디렉터리가 끼면 ACID 테이블이 0행으로 읽히므로 LOCATION 은 `hive/data/...` 로 준다.
  - 12장(Spark) 은 `uv sync --group spark` 와 `scripts/hive-local.sh fetch`(Hive 4.2.1 jar + Java 21) 가 필요하다.
  - 14장은 `uv sync --group airflow`(Airflow 3.4.1 + Hive provider) 가 필요하고, dbt-hive 는 impyla 버전 충돌 때문에 `dbt_project/` 의 별도 venv 에서 `uv run --project dbt_project dbt …` 로 돈다 (테스트가 자동 sync).
  - 로컬 프로세스: `scripts/hive-local.sh fetch && scripts/hive-local.sh up` — 공식 이미지(1.6GB)를 받을 수 없을 때. 공식 이미지가 하는 일(Hadoop/Hive/Tez 배포판 + `entrypoint.sh`)을 `.hive/`(gitignore) 에서 그대로 재현한다. PostgreSQL 만 compose 의 `postgres` 서비스를 쓴다. 내리기 `scripts/hive-local.sh down`.
- 테스트: `uv sync && uv run pytest` (HiveServer2 가 없으면 skip). 모듈마다 `learn_NN_<uuid>` 데이터베이스를 만들고 끝나면 지운다.
- ACID(`hive.txn.manager=DbTxnManager`, `hive.support.concurrency=true`) 는 공식 이미지 기본이 꺼져 있어 서버 설정(compose `SERVICE_OPTS`, `etc/hive-site.local.xml`)에서 켰다 (01장).
- impyla 는 `cursor()` 마다 새 HS2 세션을 연다. `SET` 과 쿼리는 같은 cursor 로 보내야 한다 (`conftest.run()` 이 연결당 cursor 하나를 재사용).
- 저장소는 HDFS 가 아니라 **로컬 파일시스템**이다 (`.hive/data/warehouse`). 테스트가 Hive 가 쓴 파일을 직접 열어 본다. HDFS 고유 동작(블록, 복제)은 다루지 않는다.
- 공식 문서: https://hive.apache.org/docs/latest/ , 언어 매뉴얼: https://cwiki.apache.org/confluence/display/Hive/LanguageManual , 설정: https://cwiki.apache.org/confluence/display/Hive/Configuration+Properties , docker 이미지: https://hub.docker.com/r/apache/hive

## 목차 (계획)

네 묶음으로 간다. **구조** (00~03: 구성 요소, 테이블과 파일, 포맷/SerDe, 타입) → **데이터 넣고 나누기** (04~06: 적재, 파티션/버킷, ACID) → **쿼리와 실행** (07~09: HiveQL, 실행 계획/통계, 함수/뷰) → **메타스토어와 바깥** (10~14: HMS 내부, Iceberg, Spark 공유, HS2 운영, dbt/Airflow).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경: HiveServer2 + Metastore + PostgreSQL](notes/00-setup.md) | 세 프로세스의 역할과 포트(Thrift 10000/9083, Web UI 10002), docker compose 와 로컬 스크립트, impyla 로 `SELECT version()`, `SET` 으로 실행 엔진이 Tez local mode 인 것, 웨어하우스 디렉터리, `.env` | HiveServer2 와 Metastore 는 각각 무엇을 하나? | ✅ |
| 01 | [데이터베이스, 테이블, 웨어하우스 레이아웃](notes/01-tables-layout.md) | `CREATE DATABASE [LOCATION]` 과 `.db` 디렉터리, managed vs external, `DESCRIBE FORMATTED`(Location/Table Type/InputFormat/SerDe/파라미터), `DROP TABLE` 이 데이터를 지우는 경우와 `PURGE`, `SHOW CREATE TABLE`, Hive 4 에서 managed 테이블 기본이 ACID 인지 | 테이블 하나는 어디에 무엇으로 저장되나? | ✅ |
| 02 | [파일 포맷과 SerDe](notes/02-file-formats.md) | TEXTFILE 기본(`\001` 구분자, `ROW FORMAT DELIMITED`), `STORED AS ORC/PARQUET/AVRO`, OpenCSVSerde 와 JsonSerDe, 같은 데이터의 파일 크기, pyarrow 로 ORC/Parquet 파일을 Hive 없이 읽기, 압축 설정 | OpenCSVSerde 테이블의 INT 열은 정말 INT 인가? | ✅ |
| 03 | [타입과 복합 타입](notes/03-types.md) | 원시 타입(INT/BIGINT/DECIMAL/STRING/VARCHAR/CHAR/TIMESTAMP/DATE/BINARY), 암묵 변환과 `CAST`, `CHAR` 패딩, ARRAY/MAP/STRUCT 생성·접근, `LATERAL VIEW explode/posexplode`, `named_struct`, 복합 타입이 클라이언트에 오는 모양(JSON 문자열), impyla vs PyHive 의 차이 | STRUCT 열은 Python 에 어떻게 오나? | ✅ |
| 04 | [데이터 적재: LOAD, INSERT, CTAS](notes/04-loading.md) | `LOAD DATA [LOCAL] INPATH`(이동 vs 복사, OVERWRITE), `INSERT INTO/OVERWRITE ... SELECT`, `INSERT ... VALUES` 가 만드는 파일, multi-insert(`FROM ... INSERT ... INSERT ...`), CTAS, 외부 테이블 디렉터리에 파일만 두기 | LOAD DATA 는 파일을 옮기나 복사하나? | ✅ |
| 05 | [파티셔닝과 버킷팅](notes/05-partition-bucket.md) | static/dynamic partition, `hive.exec.dynamic.partition.mode`, `k=v` 디렉터리, `SHOW PARTITIONS`, `ALTER TABLE ADD/DROP PARTITION`, `MSCK REPAIR TABLE`, 파티션 프루닝을 `EXPLAIN` 으로, `CLUSTERED BY ... INTO n BUCKETS` 가 만드는 파일 수, `TABLESAMPLE(BUCKET ...)` | 파티션 열 값은 데이터 파일 안에 있나? | ✅ |
| 06 | [ACID 트랜잭션 테이블](notes/06-acid.md) | `transactional=true`(ORC 필수), `delta_*/base_*` 디렉터리와 `_orc_acid_version`, UPDATE/DELETE/MERGE, insert-only 테이블, `SHOW TRANSACTIONS/LOCKS`, major/minor compaction(`ALTER TABLE ... COMPACT`, `SHOW COMPACTIONS`), 외부 테이블은 불가, 행 ID(`ROW__ID`) | UPDATE 하면 ORC 파일을 고쳐 쓰나? | ✅ |
| 07 | [HiveQL: 조인, 집계, 정렬](notes/07-hiveql.md) | 조인 종류와 `hive.auto.convert.join`(MapJoin 을 EXPLAIN 으로), LEFT SEMI JOIN, `ORDER BY` vs `SORT BY`/`DISTRIBUTE BY`/`CLUSTER BY`, `GROUPING SETS/ROLLUP/CUBE`, window 함수, CTE, `UNION`, `LIMIT`/OFFSET, 서브쿼리 | SORT BY 는 전체 정렬인가? | ✅ |
| 08 | [실행 계획과 통계](notes/08-explain-stats.md) | `EXPLAIN` 의 Tez DAG(vertex/edge, Map/Reducer), `EXPLAIN CBO`/`EXPLAIN VECTORIZATION`, `hive.fetch.task.conversion`(Tez 없이 바로 읽기), `ANALYZE TABLE ... COMPUTE STATISTICS [FOR COLUMNS]` 와 numRows/rawDataSize, `hive.compute.query.using.stats` 로 `count(*)` 가 파일을 안 읽는 경우, PPD, `EXPLAIN ANALYZE/CBO/VECTORIZATION`, `SET`/`RESET` | count(*) 가 파일을 읽지 않는 때는? | ✅ |
| 09 | [함수, UDF, 뷰](notes/09-functions-views.md) | `SHOW FUNCTIONS`/`DESCRIBE FUNCTION EXTENDED`, 문자열·날짜·JSON(`get_json_object`/`json_tuple`)·`regexp_extract`, `CREATE TEMPORARY MACRO`, `TRANSFORM ... USING` 으로 외부 스크립트, `CREATE FUNCTION`(db.이름), VIEW(메타스토어에 SQL 로 저장) 와 MATERIALIZED VIEW(rewrite/REBUILD), 결과 캐시 | 뷰는 어디에 저장되나? | ✅ |
| 10 | [Metastore: Thrift API 와 백엔드 DB](notes/10-metastore.md) | HMS 가 저장하는 것, pymetastore 로 `get_table`/`get_partitions`/`get_fields`, PostgreSQL 의 `DBS/TBLS/SDS/COLUMNS_V2/PARTITIONS/TABLE_PARAMS/SERDES` 를 psycopg 로, `schematool`/`VERSION` 테이블, 메타스토어와 파일이 어긋날 때(파일 지움·`ALTER TABLE SET LOCATION`), HMS 없이 HS2 가 못 하는 것 | 메타스토어 DB 에는 뭐가 들어 있나? | ✅ |
| 11 | [Iceberg 테이블 (Hive 4 내장)](notes/11-iceberg.md) | `STORED BY ICEBERG`, 메타데이터 테이블(`db.t.snapshots/files/history`), 타임 트래블(`FOR SYSTEM_VERSION/SYSTEM_TIME AS OF`), 브랜치/태그, UPDATE/DELETE(COW/MOR), `ALTER TABLE ... CONVERT TO ICEBERG`(인플레이스 마이그레이션), 파티션/스키마 진화, pyiceberg 로 같은 테이블 읽기(HMS 4 와 호환 문제) (iceberg 주제 연결) | Hive 테이블을 Iceberg 로 바꾸면 파일이 복사되나? | ✅ |
| 12 | [다른 엔진과 메타스토어 공유: Spark](notes/12-spark.md) | pyspark `enableHiveSupport()` + `hive.metastore.uris` 로 Hive 가 만든 텍스트/ORC/Parquet/파티션 테이블 읽기, Spark 가 만든 테이블(`spark.sql.sources.provider`) 을 Hive 에서 읽기, 버킷 호환성, ACID 테이블은 Spark 가 못 읽음, 통계 분리, Spark 4 내장 클라이언트는 HMS 4.2 와 비호환 (spark/trino 주제 연결) | Spark 가 만든 테이블을 Hive 가 읽으려면? | ✅ |
| 13 | [HiveServer2 운영: 세션, 설정, 로그, 인증](notes/13-hs2-ops.md) | 세션별 `SET` 과 `hive.conf.restricted.list`, 동시 세션과 `hive.server2.thrift.max.worker.threads`, 실행 중 쿼리 로그(impyla `get_log()`), Web UI `:10002` 와 `/jmx`, `KILL QUERY`, `hive.server2.authentication`(NONE/NOSASL/CUSTOM/LDAP) 과 클라이언트 설정, SQL 표준 권한(`hive.security.authorization.enabled`), `SHOW CONF` | 오래 걸리는 쿼리의 진행 상황을 어떻게 보나? | ✅ |
| 14 | [dbt-hive 와 Airflow 연계](notes/14-dbt-airflow.md) | `dbt-hive`(impyla 기반) 프로파일, materialization 별로 dbt 가 내는 HiveQL(table/incremental), Airflow `apache-airflow-providers-apache-hive` 의 `HiveServer2Hook`/`HiveMetastoreHook` (dbt/airflow 주제 연결) | dbt 가 Hive 에 보내는 SQL 은 무엇인가? | ✅ |

## 노트

| 번호 | 노트 | 테스트 |
|---|---|---|
| 00 | [환경: HiveServer2 + Metastore + PostgreSQL](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [데이터베이스, 테이블, 웨어하우스 레이아웃](notes/01-tables-layout.md) | [test_01_tables_layout.py](tests/test_01_tables_layout.py) |
| 02 | [파일 포맷과 SerDe](notes/02-file-formats.md) | [test_02_file_formats.py](tests/test_02_file_formats.py) |
| 03 | [타입과 복합 타입](notes/03-types.md) | [test_03_types.py](tests/test_03_types.py) |
| 04 | [데이터 적재: LOAD, INSERT, CTAS](notes/04-loading.md) | [test_04_loading.py](tests/test_04_loading.py) |
| 05 | [파티셔닝과 버킷팅](notes/05-partition-bucket.md) | [test_05_partition_bucket.py](tests/test_05_partition_bucket.py) |
| 06 | [ACID 트랜잭션 테이블](notes/06-acid.md) | [test_06_acid.py](tests/test_06_acid.py) |
| 07 | [HiveQL: 조인, 집계, 정렬](notes/07-hiveql.md) | [test_07_hiveql.py](tests/test_07_hiveql.py) |
| 08 | [실행 계획과 통계](notes/08-explain-stats.md) | [test_08_explain_stats.py](tests/test_08_explain_stats.py) |
| 09 | [함수, UDF, 뷰](notes/09-functions-views.md) | [test_09_functions_views.py](tests/test_09_functions_views.py) |
| 10 | [Metastore: Thrift API 와 백엔드 DB](notes/10-metastore.md) | [test_10_metastore.py](tests/test_10_metastore.py) |
| 11 | [Iceberg 테이블 (Hive 4 내장)](notes/11-iceberg.md) | [test_11_iceberg.py](tests/test_11_iceberg.py) |
| 12 | [다른 엔진과 메타스토어 공유: Spark](notes/12-spark.md) | [test_12_spark.py](tests/test_12_spark.py) |
| 13 | [HiveServer2 운영: 세션, 설정, 로그, 인증](notes/13-hs2-ops.md) | [test_13_hs2_ops.py](tests/test_13_hs2_ops.py) |
| 14 | [dbt-hive 와 Airflow 연계](notes/14-dbt-airflow.md) | [test_14_dbt_airflow.py](tests/test_14_dbt_airflow.py) |
