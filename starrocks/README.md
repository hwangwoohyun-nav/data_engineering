# StarRocks

한 줄 요약: StarRocks 는 **MySQL 프로토콜로 말하는 MPP 분석 DB** 다. FE(메타데이터·플래닝) 와 BE(저장·실행) 로 나뉘고, 컬럼 저장 + 벡터화 실행 + CBO 로 "적재는 Kafka/S3 에서, 조회는 BI 에서" 를 한 엔진으로 받는다. 테이블 **키 모델(Duplicate/Aggregate/Unique/Primary Key)** 이 쓰기 의미를 결정한다는 점이 일반 DB 와 가장 다르다. 데이터 레이크 위에 올리는 **shared-data** 모드와 외부 카탈로그까지 배운다.

- 버전: 서버 `starrocks/allin1-ubuntu:4.1.9` (FE 1 + BE 1 + feproxy 한 컨테이너, `docker-compose.yml` 로 고정), S3 호환 저장소 `rustfs/rustfs:1.1.0`, 클라이언트 `pymysql 1.2.4` / `requests` / `pyarrow 27` / `boto3` / `sqlalchemy 2.1` + `starrocks 1.3.5` dialect (`pyproject.toml`/uv.lock 으로 고정), Python 3.12
- 서버 띄우기: `cp .env.example .env && docker compose up -d --wait` (MySQL `127.0.0.1:19030` root/비밀번호 없음, HTTP(feproxy) `http://127.0.0.1:18030`, RustFS S3 `http://127.0.0.1:19000`, Iceberg REST 카탈로그 `http://127.0.0.1:18182`, Arrow Flight SQL `grpc://127.0.0.1:19408`). FE/BE 설정은 `conf/` 를 바인드 마운트한다. 내리기: `docker compose down -v && rm -rf .starrocks`
  - FE 는 meta 디렉터리 여유 공간이 5GB 미만이면 기동을 거부한다. 그래서 FE meta/BE storage 는 docker 볼륨이 아니라 `./.starrocks/`(gitignore) 바인드 마운트다.
  - 11장(Routine Load)은 kafka 주제의 브로커(`kafka/docker-compose.yml`, 네트워크 `kafka_default`)를 같이 띄워야 한다. 없으면 그 장만 skip.
  - 14장(shared-data)은 `scripts/shared-data-up.sh`(= `docker compose -f docker-compose.shared-data.yml up -d --wait` + 마운트 디렉터리/je.properties 준비) 로 두 번째 컨테이너(MySQL `127.0.0.1:19031`)를 띄운다. 없으면 skip. 내리기: `docker compose -f docker-compose.shared-data.yml down` 뒤 `.starrocks/sd-*` 는 컨테이너 안에서 지운다(root 소유).
- 테스트: `uv sync && uv run pytest` (서버가 없으면 skip). 모듈마다 `learn_<장>_<uuid>` 데이터베이스를 만들고 끝나면 DROP 한다.
- 공식 문서: https://docs.starrocks.io/docs/introduction/StarRocks_intro/ , SQL 레퍼런스: https://docs.starrocks.io/docs/sql-reference/ , allin1 이미지: https://github.com/StarRocks/starrocks/blob/main/docker/dockerfiles/allin1/allin1-HOWTO.md

## 목차

여섯 묶음으로 간다. **기본 모델** (00~02: 아키텍처, 키 모델, 파티션/버킷) → **적재** (03~05: INSERT/Stream Load, FILES()+S3, Primary Key 갱신) → **쿼리 성능** (06~08: 실행 계획/통계, 인덱스/프루닝, Materialized View) → **데이터와 트랜잭션** (09~10: 반정형 타입, 트랜잭션/원자성) → **바깥과 연결** (11~13: Kafka Routine Load, Iceberg 외부 카탈로그, Python/Arrow Flight) → **아키텍처와 운영** (14~15: shared-data, RBAC/리소스 그룹/운영 뷰).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경: FE/BE 와 MySQL 프로토콜](notes/00-setup.md) | allin1 컨테이너 구조(FE·BE·feproxy·director), `SHOW FRONTENDS/BACKENDS`, MySQL 클라이언트(pymysql)로 접속, `information_schema`, 첫 테이블 만들고 조회 | MySQL 과 무엇이 같고 무엇이 다른가? | ✅ |
| 01 | [테이블 키 모델 4종](notes/01-table-models.md) | Duplicate / Aggregate / Unique / Primary Key, 같은 키를 두 번 넣으면 각각 어떻게 되나, `SHOW CREATE TABLE` 기본값, 모델별 허용 연산(UPDATE/DELETE) | 같은 키를 두 번 INSERT 하면 행이 몇 개가 되나? | ✅ |
| 02 | [파티션과 버킷](notes/02-partition-bucket.md) | RANGE/LIST/표현식 파티션, HASH vs RANDOM 분산, tablet 수(`SHOW TABLETS`), 동적 파티션/자동 파티션 생성, `SHOW PARTITIONS`, 파티션이 없는 테이블의 실체 | 파티션 열로 필터하면 스캔 범위가 줄어드나? | ✅ |
| 03 | [적재 1: INSERT 와 Stream Load](notes/03-insert-stream-load.md) | `INSERT INTO VALUES/SELECT`, Stream Load HTTP(csv/json), label 로 멱등(같은 label 재전송 → `Label Already Exists`), `max_filter_ratio` 와 오류 행, `SHOW LOAD`/`information_schema.loads` | 같은 label 로 두 번 보내면 중복 행이 생기나? | ✅ |
| 04 | [적재 2: FILES() 와 S3](notes/04-files-s3.md) | RustFS 에 parquet/csv 올리고 `SELECT FROM FILES()` 로 스키마 추론/조회, `INSERT INTO ... SELECT FROM FILES()`, `CREATE TABLE AS SELECT`, 언로드 `INSERT INTO FILES()`, Broker Load | 파일을 테이블로 만들지 않고 바로 조회할 수 있나? | ✅ |
| 05 | [Primary Key 테이블 심화](notes/05-primary-key.md) | `UPDATE`/`DELETE`, Stream Load `partial_update`(열 일부만 갱신), `__op` 열로 upsert/delete, 조건부 갱신(`merge_condition`), persistent index, DELETE 가 실제로 지우나(delete vector) | 열 두 개만 보내면 나머지 열은 어떻게 되나? | ✅ |
| 06 | [쿼리 실행과 통계](notes/06-query-plan.md) | `EXPLAIN`/`EXPLAIN VERBOSE`/`EXPLAIN COSTS`, CBO 와 `ANALYZE TABLE`(통계 유무에 따른 조인 순서), 쿼리 프로파일(`SET enable_profile`, `ANALYZE PROFILE`), 파이프라인 병렬도(`pipeline_dop`) | 통계가 없으면 조인 순서가 달라지나? | ✅ |
| 07 | [인덱스와 프루닝](notes/07-indexes-pruning.md) | 정렬 키(prefix index)·zone map·bloom filter·bitmap index·inverted index, `EXPLAIN VERBOSE` 로 파티션/버킷/tablet 프루닝 확인, 쿼리 프로파일로 읽은 행 수 비교 | 정렬 키가 아닌 열로 필터하면 전부 읽나? | ✅ |
| 08 | [Materialized View](notes/08-materialized-views.md) | 동기 MV(rollup) vs 비동기 MV, 자동 쿼리 재작성(`EXPLAIN` 에 MV 가 나오나), `REFRESH MATERIALIZED VIEW`, 파티션 단위 리프레시, 기반 테이블이 바뀌면 stale 처리 | MV 를 안 쓰는 쿼리도 MV 로 바뀌나? | ✅ |
| 09 | [반정형 데이터: JSON, ARRAY, MAP, STRUCT](notes/09-semi-structured.md) | JSON 타입과 `->`/`get_json_*`/`json_query`, ARRAY 함수와 `UNNEST`(lateral join), MAP/STRUCT, 생성 열(generated column) 로 JSON 열 추출, 타입 캐스트 | JSON 열에서 필드를 꺼내는 쿼리가 빨라지려면? | ✅ |
| 10 | [트랜잭션과 원자성](notes/10-transactions.md) | INSERT 의 원자성(중간에 실패하면 0행), Stream Load 트랜잭션 인터페이스(`begin/prepare/commit/rollback`), 다중 문 트랜잭션(`BEGIN WORK ... COMMIT`), `SHOW TRANSACTION`, label 상태 전이 | 두 테이블에 넣는 INSERT 두 개를 하나로 묶을 수 있나? | ✅ |
| 11 | [Routine Load: Kafka 연속 적재](notes/11-routine-load.md) | `CREATE ROUTINE LOAD` 로 Kafka 토픽을 계속 읽기, `SHOW ROUTINE LOAD` 상태/진행 오프셋, 잘못된 행과 `max_error_number`, PAUSE/RESUME/STOP, 오프셋이 어디에 저장되나(consumer group 커밋 안 씀) | 브로커를 잠깐 내렸다 올리면 중복 없이 이어 읽나? | ✅ |
| 12 | [외부 카탈로그: Iceberg 와 데이터 레이크](notes/12-external-catalog.md) | `CREATE EXTERNAL CATALOG`(Iceberg REST + RustFS), 외부 테이블 조회/`INSERT`, 내부 테이블과 조인, `SHOW CATALOGS`/`SET CATALOG`, 통계/캐시, pyiceberg 로 쓴 테이블을 StarRocks 가 읽기 | 외부 테이블은 데이터를 복사하나? | ✅ |
| 13 | [Python 연계: SQLAlchemy, pandas, Arrow Flight SQL](notes/13-python.md) | `starrocks` SQLAlchemy dialect(URL, 타입 반영), pandas `read_sql`/대량 적재는 Stream Load 로, Arrow Flight SQL(`arrow_flight_port`) 로 열 지향 결과 받기와 MySQL 프로토콜 비교 | Arrow Flight 로 받으면 무엇이 달라지나? | ✅ |
| 14 | [shared-data 모드](notes/14-shared-data.md) | `RUN_MODE=shared_data` 두 번째 컨테이너, `CREATE STORAGE VOLUME`(RustFS), 데이터가 S3 에 어떤 파일로 놓이나, 로컬 디스크는 캐시(`datacache`), shared-nothing 과 DDL/적재 차이, CN 노드 | 데이터 파일은 어디에 있고 BE 디스크엔 뭐가 남나? | ✅ |
| 15 | [운영: RBAC, 리소스 그룹, 시스템 뷰](notes/15-operations.md) | 사용자/역할/`GRANT`(권한 없는 조회 거부), 리소스 그룹과 분류자(`SHOW RESOURCE GROUPS`), 세션/전역 변수(`query_timeout`, `query_mem_limit`), `SHOW PROC`/`information_schema` 로 tablet·compaction·백엔드 상태, 백업 개념 | 역할을 받으면 바로 권한이 생기나? | ✅ |

## 노트
| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경: FE/BE 와 MySQL 프로토콜](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [테이블 키 모델 4종](notes/01-table-models.md) | [test_01_table_models.py](tests/test_01_table_models.py) |
| 02 | [파티션과 버킷](notes/02-partition-bucket.md) | [test_02_partition_bucket.py](tests/test_02_partition_bucket.py) |
| 03 | [적재 1: INSERT 와 Stream Load](notes/03-insert-stream-load.md) | [test_03_insert_stream_load.py](tests/test_03_insert_stream_load.py) |
| 04 | [적재 2: FILES() 와 S3](notes/04-files-s3.md) | [test_04_files_s3.py](tests/test_04_files_s3.py) (RustFS + .env 필요) |
| 05 | [Primary Key 테이블 심화](notes/05-primary-key.md) | [test_05_primary_key.py](tests/test_05_primary_key.py) |
| 06 | [쿼리 실행과 통계](notes/06-query-plan.md) | [test_06_query_plan.py](tests/test_06_query_plan.py) |
| 07 | [인덱스와 프루닝](notes/07-indexes-pruning.md) | [test_07_indexes_pruning.py](tests/test_07_indexes_pruning.py) |
| 08 | [Materialized View](notes/08-materialized-views.md) | [test_08_materialized_views.py](tests/test_08_materialized_views.py) |
| 09 | [반정형 데이터: JSON, ARRAY, MAP, STRUCT](notes/09-semi-structured.md) | [test_09_semi_structured.py](tests/test_09_semi_structured.py) |
| 10 | [트랜잭션과 원자성](notes/10-transactions.md) | [test_10_transactions.py](tests/test_10_transactions.py) |
| 11 | [Routine Load: Kafka 를 상주 잡으로 소비](notes/11-routine-load.md) | [test_11_routine_load.py](tests/test_11_routine_load.py) |
| 12 | [외부 카탈로그: Iceberg 와 데이터 레이크](notes/12-external-catalog.md) | [test_12_external_catalog.py](tests/test_12_external_catalog.py) |
| 13 | [Python 연계: SQLAlchemy, pandas, Arrow Flight SQL](notes/13-python.md) | [test_13_python.py](tests/test_13_python.py) |
| 14 | [shared-data 모드: 저장과 계산의 분리](notes/14-shared-data.md) | [test_14_shared_data.py](tests/test_14_shared_data.py) |
| 15 | [운영: RBAC, 리소스 그룹, 시스템 뷰](notes/15-operations.md) | [test_15_operations.py](tests/test_15_operations.py) |
