# Presto (PrestoDB)

한 줄 요약: Facebook(Meta) 에서 만든 **분산 MPP SQL 쿼리 엔진의 원조**. 데이터를 옮기지 않고 Hive/Iceberg/Delta(S3)·PostgreSQL 등을 한 SQL 로 조회한다. 2019~2020 년 Trino 와 갈라진 뒤 **Presto C++(Prestissimo, Velox 기반 네이티브 워커)** 로 가고 있어, Trino 와 무엇이 같고 무엇이 달라졌는지를 함께 배운다 (trino 주제와 짝).

- 버전: 서버 `prestodb/presto:0.300` (Java coordinator/worker, `docker-compose.yml` 로 고정), 네이티브 워커 `prestodb/presto-native:0.300` (11장), 클라이언트 `presto-python-client 0.8.4` (모듈 `prestodb`, `pyproject.toml`/uv.lock 으로 고정), Hive Metastore `apache/hive:standalone-metastore-4.2.1`, PostgreSQL 16, RustFS 1.1.0 (S3 호환), Python 3.12
- 띄우기: `cp .env.example .env && scripts/fetch-hms-jars.sh && docker compose up -d --wait` (jar 는 HMS 용 AWS SDK 번들 560MB, 처음 한 번 `.presto/jars/` 에 받는다) (coordinator `127.0.0.1:18090` = Web UI, Java worker 1대, HMS, PostgreSQL `127.0.0.1:15433`, S3 `127.0.0.1:19002`). 내리기: `docker compose down -v`
  - 11장: `docker compose --profile native up -d` (Presto C++ worker), 12장: `--profile secure` (비밀번호 인증 단일 노드), 14장: `--profile compare` (Trino 단일 노드)
- 테스트: `uv sync && uv run pytest` (Presto 가 없으면 skip). 테스트는 `learn_` 접두어 + uuid 로 스키마/테이블을 만들고 끝나면 지운다.
- 공식 문서: https://prestodb.io/docs/current/ (문서 소스: https://github.com/prestodb/presto/tree/0.300/presto-docs/src/main/sphinx), Python 클라이언트: https://github.com/prestodb/presto-python-client

## 목차 (계획)

네 묶음으로 간다. **기본 모델** (00~04: 노드·실행 모델·카탈로그·SQL·클라이언트/REST) → **데이터 소스** (05~08: 페더레이션·Hive·Iceberg·Delta) → **성능·자원·네이티브·보안·운영** (09~13) → **Trino 와 비교** (14).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경: coordinator + worker + 메타스토어](notes/00-setup.md) | docker compose 로 Java coordinator/worker 분리(`discovery-server.enabled`), HMS·PostgreSQL·S3, `system.runtime.nodes`, `prestodb` 클라이언트로 `SELECT` 왕복, Presto/Trino 갈림의 배경 | 쿼리는 어느 노드가 실행하나? | ✅ |
| 01 | [쿼리 실행 모델: stage, task, split](notes/01-execution-model.md) | `EXPLAIN` (LOGICAL/DISTRIBUTED/IO/VALIDATE), `EXPLAIN ANALYZE`, `system.runtime.queries/tasks`, 쿼리 상태 전이(QUEUED→PLANNING→RUNNING→FINISHED), 취소 | 테이블 하나를 읽는 쿼리가 task 몇 개로 쪼개지나? | ✅ |
| 02 | [카탈로그, 스키마, 커넥터](notes/02-catalogs.md) | 3단 이름 `catalog.schema.table`, tpch/memory/system/jmx, `information_schema`, `USE`, 카탈로그는 파일(`etc/catalog`)이라 재시작 필요(Trino 의 `CREATE CATALOG` 없음), `system.metadata.catalogs`, 커넥터마다 다른 지원 범위 | 카탈로그를 추가하려면 재시작해야 하나? | ✅ |
| 03 | [SQL 방언과 타입 시스템](notes/03-sql-types.md) | 암묵적 변환 없음, `decimal` 자릿수/`double`, `varchar(n)` 절단, `timestamp` 는 ms 고정, `legacy_timestamp_with_timezone`, array/map/row + lambda, `UNNEST`, JSON, `approx_distinct`, `GROUPING SETS`, `TRY`, NaN, 중첩 값은 JSON 문자열로 도착 | `'1' + 1` 은 되나? | ✅ |
| 04 | [Python 클라이언트와 REST 프로토콜](notes/04-client-protocol.md) | DB-API(`prestodb.dbapi`), `execute` 가 `nextUri` 를 끝까지 폴링해 버퍼링, `cursor.stats`, 세션 속성과 `X-Presto-Set-Session`, 파라미터는 `PREPARE/EXECUTE/DEALLOCATE` 3 왕복, 예외(`PrestoUserError` 는 `DatabaseError` 가 아님), `requests` 로 `/v1/statement` 직접 호출, 트랜잭션 | `fetchall` 전에 쿼리는 어디까지 실행되나? | ✅ |
| 05 | [페더레이션과 pushdown](notes/05-federation.md) | PostgreSQL 커넥터, 어떤 술어가 내려가는지 PostgreSQL 로그(쿼리 id 주석)로 확인, LIMIT/집계/LIKE 는 안 내려감, tpch × PostgreSQL 조인, 타입 매핑(미지원 열은 숨김), CTAS/INSERT 와 DELETE/UPDATE 불가, `allow-drop-table` | `WHERE` 는 PostgreSQL 이 거르나 Presto 가 거르나? | ✅ |
| 06 | [Hive 커넥터와 S3](notes/06-hive-s3.md) | `hive-hadoop2` + `hive.s3.*`, HMS 도 S3 를 봄(AWS SDK 번들 jar 필요), CTAS 기본 ORC 와 `$path`, 파티션 = 디렉터리와 `EXPLAIN (TYPE IO)` 프루닝, 파티션 단위 DELETE 만, pyarrow 파일 위 외부 테이블(디렉터리가 먼저 있어야), `sync_partition_metadata`, HMS 4 는 전부 EXTERNAL+purge | 메타스토어가 아는 것과 S3 에 있는 것은 어떻게 다른가? | ✅ |
| 07 | [Iceberg 커넥터](notes/07-iceberg.md) | data/metadata 레이아웃, `$snapshots/$files/$history/$partitions`, merge-on-read DELETE/UPDATE 는 delete 파일 추가(`$files` 엔 안 보임), `FOR VERSION AS OF`/`BEFORE`/`TIMESTAMP`, `rollback_to_snapshot` 은 새 스냅샷·스키마는 유지, `expire_snapshots`, 숨은 파티셔닝 프루닝은 `rawInputPositions` 로 확인, `$changelog` 한계, v1 한계, pyiceberg `StaticTable` | `DELETE` 하면 parquet 을 다시 쓰나? | ✅ |
| 08 | [Delta Lake 커넥터](notes/08-delta.md) | 읽기 전용, delta-rs 가 쓴 테이블을 `"$path$"` 로 바로 읽기 또는 `external_location` 등록(열 정의 무시, 스키마는 Hive 커넥터로), `@vN`/`@t`(초 단위, 첫~마지막 커밋 사이만), 파티션 프루닝, INSERT/DELETE/CTAS 전부 NOT_SUPPORTED, DROP 은 파일 유지 | Presto 는 Delta 에 쓸 수 있나? | ✅ |
| 09 | [통계와 CBO](notes/09-statistics-cbo.md) | `SHOW STATS` 의 출처(tpch 내장, Hive 는 ANALYZE/쓰기 시 수집, Iceberg 는 매니페스트 + ANALYZE 로 NDV), `EXPLAIN` Estimates 의 `?` 와 NDV 기반 필터 추정, `join_distribution_type`/`join_max_broadcast_table_size` 로 REPLICATED↔PARTITIONED, `join_reordering_strategy=NONE` 의 CrossJoin, `SHOW STATS FOR (SELECT …)` 제약 | 통계가 없으면 옵티마이저는 뭘 근거로 조인을 고르나? | ✅ |
| 10 | [메모리, spill, 리소스 그룹](notes/10-memory-spill-resource-groups.md) | general pool 과 JMX, `query_max_memory_per_node` 초과 오류의 Top Consumers, 시간/CPU 한도, spill 은 경로 config + 풀 임계(0.3 으로 낮춤) 가 전제이고 211MB spill 해도 PagesIndex 때문에 죽음, 리소스 그룹 `global.queue`(1 실행 + 2 큐, 4번째 `QUERY_QUEUE_FULL`), 큐는 `/v1/queryState` 로만 보임 | 큐에 걸린 쿼리는 어떤 상태인가? | ✅ |
| 11 | [Presto C++ 워커](notes/11-native-worker.md) | `--profile native` 별도 클러스터(18091), coordinator 4줄 설정과 `presto.version` 일치, 워커 Hive 커넥터 이름 `hive`, tpch 는 `column-naming=STANDARD` 필요, `char(n)` 미지원·`varchar(n)` 길이 무시, Java 에서 OOM 나던 DISTINCT/정렬 완주, Hive 쓰기는 Parquet 만, 공유 HMS 로 상호 읽기 | 같은 SQL 이 C++ 워커에서 뭐가 달라지나? | ✅ |
| 12 | [보안](notes/12-security.md) | `--profile secure`(HTTPS 18092) 의 PASSWORD 인증 + keystore, PBKDF2 비밀번호 파일을 python 으로 생성, 401 과 `SSLError`, principal 규칙 없으면 alice 로그인으로 user=bob 가능, catalog `all/read-only/none` 과 schema `owner`, rules.json/password.db 1초 refresh | 로그인한 사람과 쿼리를 실행하는 user 는 같은가? | ✅ |
| 13 | [운영](notes/13-operations.md) | REST `/v1/info`·`/v1/cluster`·`/v1/node`·`/v1/query`(POST 는 등록만, nextUri 를 따라가야 제출), jmx 카탈로그(`QueryManager` 는 coordinator 만), 워커 `PUT /v1/info/state SHUTTING_DOWN` → 실행 쿼리 완료 후 grace-period 뒤 exit 0, `docker kill` → max-error-duration 재시도 뒤 `TOO_MANY_REQUESTS_FAILED`, `/v1/node/failed` | 워커를 내리면 돌던 쿼리는 어떻게 되나? | ✅ |
| 14 | [Trino 와 비교](notes/14-trino-comparison.md) | `--profile compare`(Trino 484, 18093) 와 같은 HMS/S3: 헤더 `X-Presto-*`/`X-Trino-*` 라 클라이언트 교차 불가, timestamp 정밀도·`WITH FUNCTION`·`EXECUTE optimize` 차이, prestodb 클라이언트는 문자열 그대로, Hive/Iceberg v2 테이블은 양쪽 DML 상호 운용, Delta 는 Presto 읽기 전용(`@v0` vs `FOR VERSION AS OF`), PostgreSQL 집계 푸시다운은 Trino 만 | 같은 테이블을 두 엔진이 번갈아 고쳐도 되나? | ✅ |

## 노트

| 번호 | 노트 | 테스트 |
|---|---|---|
| 00 | [환경: coordinator + worker + 메타스토어](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [쿼리 실행 모델: stage, task, split](notes/01-execution-model.md) | [test_01_execution_model.py](tests/test_01_execution_model.py) |
| 02 | [카탈로그, 스키마, 커넥터](notes/02-catalogs.md) | [test_02_catalogs.py](tests/test_02_catalogs.py) |
| 03 | [SQL 방언과 타입 시스템](notes/03-sql-types.md) | [test_03_sql_types.py](tests/test_03_sql_types.py) |
| 04 | [Python 클라이언트와 REST 프로토콜](notes/04-client-protocol.md) | [test_04_client_protocol.py](tests/test_04_client_protocol.py) |
| 05 | [페더레이션과 pushdown](notes/05-federation.md) | [test_05_federation.py](tests/test_05_federation.py) |
| 06 | [Hive 커넥터와 S3](notes/06-hive-s3.md) | [test_06_hive_s3.py](tests/test_06_hive_s3.py) |
| 07 | [Iceberg 커넥터](notes/07-iceberg.md) | [test_07_iceberg.py](tests/test_07_iceberg.py) |
| 08 | [Delta Lake 커넥터](notes/08-delta.md) | [test_08_delta.py](tests/test_08_delta.py) |
| 09 | [통계와 CBO](notes/09-statistics-cbo.md) | [test_09_statistics_cbo.py](tests/test_09_statistics_cbo.py) |
| 10 | [메모리, spill, 리소스 그룹](notes/10-memory-spill-resource-groups.md) | [test_10_memory_spill_resource_groups.py](tests/test_10_memory_spill_resource_groups.py) |
| 11 | [Presto C++ 워커](notes/11-native-worker.md) | [test_11_native_worker.py](tests/test_11_native_worker.py) |
| 12 | [보안](notes/12-security.md) | [test_12_security.py](tests/test_12_security.py) |
| 13 | [운영](notes/13-operations.md) | [test_13_operations.py](tests/test_13_operations.py) |
| 14 | [Trino 와 비교](notes/14-trino-comparison.md) | [test_14_trino_comparison.py](tests/test_14_trino_comparison.py) |
