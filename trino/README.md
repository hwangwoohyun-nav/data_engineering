# Trino

한 줄 요약: 데이터를 옮기지 않고 **여러 저장소(S3 의 Iceberg/Delta/Hive, PostgreSQL, …)를 한 SQL 로 조회하는 분산 MPP 쿼리 엔진**. 레이크하우스의 "읽는 쪽 입구" 라서 배운다 (dbt/airflow/deltalake 주제와 이어진다).

- 버전: 서버 `trinodb/trino:484` (`docker-compose.yml` 로 고정), 클라이언트 `trino 0.341.0` (`pyproject.toml`/uv.lock 으로 고정), Hive Metastore `apache/hive:standalone-metastore-4.2.1`, PostgreSQL 16, RustFS 1.1.0 (S3 호환), Python 3.12
- 띄우기: `cp .env.example .env && jars/download.sh && etc/secure/setup.sh && docker compose up -d --wait` (jar 는 HMS 용 AWS SDK 번들, 처음 한 번) (coordinator `127.0.0.1:18180` = Web UI, worker 1대, HMS, PostgreSQL `127.0.0.1:15432`, S3 `127.0.0.1:19010`, 11장 보안 노드 `127.0.0.1:18444` HTTPS). 12장 FTE 클러스터는 `docker compose --profile fte up -d --wait` 로 따로 (`127.0.0.1:18183`). 내리기: `docker compose down -v`
- 테스트: `uv sync && uv run pytest` (Trino 가 없으면 skip). 테스트는 `learn_` 접두어 + uuid 로 스키마/테이블을 만들고 끝나면 지운다.
- 13장은 `uv sync --group dbt`, 14장은 airflow 주제에서 실행한다.
- 공식 문서: https://trino.io/docs/current/ , Python 클라이언트: https://github.com/trinodb/trino-python-client

## 목차

네 묶음으로 간다. **기본 모델** (00~04: 노드·실행 모델·카탈로그·SQL·클라이언트) → **데이터 소스** (05~08: 페더레이션·Hive·Iceberg·Delta) → **성능·자원·보안·운영** (09~12) → **바깥과 연결** (13~14: dbt·Airflow).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경: coordinator + worker + 메타스토어](notes/00-setup.md) | docker compose 로 coordinator/worker 분리, HMS·PostgreSQL·S3, `system.runtime.nodes`, Python 클라이언트로 `SELECT` 왕복 | 쿼리는 어느 노드가 실행하나? | ✅ |
| 01 | [쿼리 실행 모델: stage, task, split](notes/01-execution-model.md) | `EXPLAIN`(logical/distributed), `EXPLAIN ANALYZE`, `system.runtime.queries/tasks`, 쿼리 상태 전이(QUEUED→PLANNING→RUNNING→FINISHED), 취소 | 테이블 하나를 읽는 쿼리가 task 몇 개로 쪼개지나? | ✅ |
| 02 | [카탈로그, 스키마, 커넥터](notes/02-catalogs.md) | 3단 이름 `catalog.schema.table`, tpch/memory/system/jmx, `information_schema`, `USE`, 동적 `CREATE CATALOG`, 커넥터마다 다른 지원 범위 | 카탈로그를 추가하려면 재시작해야 하나? | ✅ |
| 03 | [SQL 방언과 타입 시스템](notes/03-sql-types.md) | 암묵적 변환 없음, `decimal`/`double`, `varchar(n)`, `timestamp(p)`/time zone, array/map/row + lambda, `UNNEST`, `approx_distinct`, `GROUPING SETS`, `try` | `'1' + 1` 은 되나? | ✅ |
| 04 | [Python 클라이언트](notes/04-python-client.md) | DB-API, 결과를 HTTP 로 나눠 받는 구조(`fetchone` 과 폴링), `cursor.stats`, 세션 속성, prepared statement/파라미터, 예외 타입/에러 코드, SQLAlchemy | `fetchall` 전에 쿼리는 어디까지 실행되나? | ✅ |
| 05 | [페더레이션과 pushdown](notes/05-federation.md) | PostgreSQL 커넥터, predicate/limit/aggregation pushdown 을 `EXPLAIN` 으로 확인, tpch × PostgreSQL 조인, `INSERT` 쓰기, 타입 매핑 | `WHERE` 는 PostgreSQL 이 거르나 Trino 가 거르나? | ✅ |
| 06 | [Hive 커넥터와 객체 저장소](notes/06-hive-s3.md) | HMS + S3(RustFS), `CREATE SCHEMA WITH (location)`, CTAS parquet, 파티션 테이블, pyarrow 가 쓴 파일을 `external_location` 으로 읽기, `sync_partition_metadata`, `$path` 숨은 컬럼 | 메타스토어엔 뭐가 있고 S3 엔 뭐가 있나? | ✅ |
| 07 | [Iceberg 커넥터](notes/07-iceberg.md) | CTAS, `UPDATE/DELETE/MERGE`, `$snapshots/$history/$files`, `FOR VERSION AS OF`, 스키마 진화, 숨은 파티션(변환), `optimize`/`expire_snapshots`, pyiceberg 로 같은 테이블 읽기 | `DELETE` 하면 parquet 을 다시 쓰나? | ✅ |
| 08 | [Delta Lake 커넥터 (deltalake 주제 연결)](notes/08-delta.md) | `register_table` 로 delta-rs 가 쓴 테이블 읽기, Trino DML 뒤 delta-rs 로 읽기, `$history`, 프로토콜/deletion vector, 타임 트래블 | 한 테이블을 두 엔진이 번갈아 써도 되나? | ✅ |
| 09 | [통계와 비용 기반 최적화](notes/09-cbo.md) | `ANALYZE`/`SHOW STATS`, 조인 분배(REPLICATED vs PARTITIONED)와 `join_distribution_type`, 조인 순서, 동적 필터링, 통계가 없을 때 | 통계가 없으면 조인 계획이 어떻게 바뀌나? | ✅ |
| 10 | [메모리와 리소스 그룹](notes/10-memory-resource-groups.md) | `query.max-memory` 초과 오류, `query_max_memory` 세션 속성, 리소스 그룹(hardConcurrencyLimit=1 → QUEUED), `query_max_execution_time`, `system.runtime.queries` 의 큐 상태 | 큐에 걸린 쿼리는 어떤 상태인가? |✅ |
| 11 | [보안: 인증과 접근 제어](notes/11-security.md) | 비밀번호 파일 인증, file 기반 system access control(catalog/schema/table 권한), 컬럼 마스크, 행 필터, 세션 속성 제한 (별도 single-node `learn-trino-secure`) | bob 이 `SELECT *` 하면 마스킹된 값이 오나 에러가 나나? |✅ |
| 12 | [운영: 장애 허용 실행과 모니터링](notes/12-fte-monitoring.md) | `retry_policy=TASK`(S3 exchange manager) 로 worker 를 죽여도 완료, REST `/v1/query`, `kill_query`, JMX 카탈로그, worker graceful shutdown | worker 가 죽으면 실행 중인 쿼리는? |✅ |
| 13 | [dbt-trino 연계](notes/13-dbt.md) | dbt 주제의 모델을 trino 어댑터 + Iceberg 로, materialization 별로 dbt 가 내는 SQL(view/table/incremental merge), `dbt build` | dbt 모델이 Iceberg 테이블로 만들어지나? |✅ |
| 14 | [Airflow 연계](notes/14-airflow.md) | `apache-airflow-providers-trino`: `TrinoHook`, `SQLExecuteQueryOperator`, 결과를 XCom 으로, `dag.test()` (airflow 주제에 둔다) | Airflow 는 Trino 를 어떻게 호출하나? |✅ |

## 노트

| 번호 | 노트 | 테스트 |
|---|---|---|
| 00 | [환경: coordinator + worker + 메타스토어](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [쿼리 실행 모델: stage, task, split](notes/01-execution-model.md) | [test_01_execution_model.py](tests/test_01_execution_model.py) |
| 02 | [카탈로그, 스키마, 커넥터](notes/02-catalogs.md) | [test_02_catalogs.py](tests/test_02_catalogs.py) |
| 03 | [SQL 방언과 타입 시스템](notes/03-sql-types.md) | [test_03_sql_types.py](tests/test_03_sql_types.py) |
| 04 | [Python 클라이언트](notes/04-python-client.md) | [test_04_python_client.py](tests/test_04_python_client.py) |
| 05 | [페더레이션과 pushdown](notes/05-federation.md) | [test_05_federation.py](tests/test_05_federation.py) |
| 06 | [Hive 커넥터와 객체 저장소](notes/06-hive-s3.md) | [test_06_hive_s3.py](tests/test_06_hive_s3.py) |
| 07 | [Iceberg 커넥터](notes/07-iceberg.md) | [test_07_iceberg.py](tests/test_07_iceberg.py) |
| 08 | [Delta Lake 커넥터 (deltalake 주제 연결)](notes/08-delta.md) | [test_08_delta.py](tests/test_08_delta.py) |
| 09 | [통계와 비용 기반 최적화](notes/09-cbo.md) | [test_09_cbo.py](tests/test_09_cbo.py) |
| 10 | [메모리와 리소스 그룹](notes/10-memory-resource-groups.md) | [test_10_memory_resource_groups.py](tests/test_10_memory_resource_groups.py) |
| 11 | [보안: 인증과 접근 제어](notes/11-security.md) | [test_11_security.py](tests/test_11_security.py) |
| 12 | [운영: 장애 허용 실행과 모니터링](notes/12-fte-monitoring.md) | [test_12_fte_monitoring.py](tests/test_12_fte_monitoring.py) |
| 13 | [dbt-trino 연계](notes/13-dbt.md) | [test_13_dbt.py](tests/test_13_dbt.py) |
| 14 | [Airflow 연계](notes/14-airflow.md) | [../airflow/tests/test_15_trino_pipeline.py](../airflow/tests/test_15_trino_pipeline.py) (airflow venv) |
