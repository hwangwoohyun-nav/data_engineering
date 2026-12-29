# data_engineering 학습 기록

새 라이브러리/플랫폼을 배우며 남기는 기록. 주제마다 **노트(왜 그런지)** 와 **테스트(실제로 그렇다는 증거)** 를 번호로 1:1 대응시켜 둔다.
정리 규칙은 [CLAUDE.md](CLAUDE.md)에 있다.

## 주제

| 주제 | 내용 | 상태 |
|---|---|---|
| [airflow](airflow/README.md) | Apache Airflow 3.4: DAG/TaskFlow, XCom, dag.test(), 스케줄/logical_date/catchup, 재시도/trigger_rule/분기, Sensor/Connection, Asset 스케줄링, 동적 매핑, Connection/Variable/Hook, TaskGroup/Params, pool/동시성, KubernetesPodOperator, deferrable/triggerer, DAG 테스트/CI, Delta 연계(13), dbt 연계 cosmos(14) | 14까지 |
| [spark](spark/README.md) | Apache Spark 4.3 (PySpark): SparkSession/실행 모델, DataFrame/ANSI, I/O, 조인/집계/window, SQL/카탈로그, 파티션/셔플, 캐시, UDF(Arrow), 옵티마이저/AQE, Structured Streaming, 테스트 전략, spark-submit/Connect/k8s | 01~12 노트+테스트 완료 |
| [k8s](k8s/README.md) | Kubernetes 기초 (kind 로컬 클러스터): Pod/Deployment/Service, ConfigMap/Secret, Ingress, Volume/PVC, Namespace/RBAC/Quota, Probes/Resources/HPA, StatefulSet/DaemonSet/Job/CronJob, Helm, 종합 3-tier 앱 | 00~09 노트+테스트 완료 |
| [argocd](argocd/README.md) | Argo CD 3.6.7 (kind + 클러스터 안 Gitea): Application/sync 상태 모델, 자동 sync/prune/selfHeal, health/diff/ignoreDifferences, Kustomize/Helm/다중 소스, sync wave/훅, AppProject/sync window, ApplicationSet, App of Apps/삭제 의미론, 리비전/롤백, RBAC/계정/토큰, 저장소·클러스터 자격 증명, 알림/Git webhook, 운영(추적 방식/메트릭/export), 종합 dev/prod 배포 | 00~14 노트+테스트 완료 |
| [deltalake](deltalake/) | Delta Lake 포맷 (delta-rs 1.7): parquet + 트랜잭션 로그, 버전/타임 트래블, 체크포인트, 동시성, 파티션/skipping, 스키마 진화/제약, DML, Deletion Vector, 멱등 쓰기, OPTIMIZE/Z-order, VACUUM/restore, CDF, polars/DuckDB/pandas, S3(RustFS on kind), Airflow 연결, delta-spark 비교 | 15/15 완료 |
| [flink](flink/README.md) | Apache Flink 2.4 (PyFlink): 실행 모델, DataStream, Table/SQL, 시간/워터마크, 윈도우, 상태, 체크포인트, 조인, 커넥터, UDF, 테스트, k8s 배포 | 완료 |
| [databricks](databricks/README.md) | Databricks: 인증, SDK/REST, Unity Catalog(OSS), Asset Bundles, Jobs, Lakeflow 파이프라인, MLflow, 워크스페이스 실습 | 09까지 (09 는 계정 없어 skip) |
| [dbt](dbt/README.md) | dbt-core 1.12 + DuckDB: 프로젝트/모델/ref, sources/seeds, materialization/incremental, 데이터·단위 테스트, Jinja/macro, DAG 선택/state, snapshot, 환경 설정, hooks/아티팩트, contracts/versions, docs, Airflow 연계(cosmos), dbt-spark/Delta | 01~14 완료 |
| [kafka](kafka/README.md) | Apache Kafka 4.4 (KRaft) + confluent-kafka 2.16: 토픽/파티션/오프셋, producer, consumer group, 커밋/전달 보장, 복제/ISR, acks/멱등, 트랜잭션, 리밸런스, 보존/compaction, Schema Registry, lag/운영, 성능, Spark 연계 | 00~13 노트+테스트 완료 |
| [hudi](hudi/README.md) | Apache Hudi 1.2 (Spark 4.1 번들 + hudi-rs): 타임라인/파일 그룹, 쓰기 연산/병합, COW vs MOR, 인덱스, 메타데이터 테이블/skipping, 파티션/키 생성기, Spark SQL DML, 스키마 진화, 증분/CDC/스트리밍, 테이블 서비스, 동시성, 복구/hudi-rs | 01~12 노트+테스트 완료 |
| [iceberg](iceberg/README.md) | Apache Iceberg (pyiceberg 0.12): 카탈로그/metadata.json, 메타데이터 트리(스냅샷·manifest), 타임 트래블, 스키마 진화(열 ID), hidden partitioning/파티션 진화, 통계/skipping, append/overwrite/delete/upsert, 동시성, expire/tag/branch, DuckDB/polars, REST 카탈로그+S3, Spark 연계, Delta 비교 | 00~13 노트+테스트 완료 |
| [terraform](terraform/README.md) | Terraform 1.17: init/plan/apply 워크플로, 변수/출력, 의존성/lifecycle, 표현식/반복, 모듈, 상태 관리/import, 백엔드(S3 on moto)/workspace, 프로바이더 lock/Docker, Kubernetes/Helm(kind), 검증/`terraform test`, AWS(moto), 운영 패턴, ephemeral/write-only/action/query | 00~13 노트+테스트 완료 |
| [hadoop](hadoop/README.md) | Apache Hadoop 3.5 (docker, NN+DN×3+RM+NM×2): 데몬 역할/설정, 블록·복제, CLI/WebHDFS, 쓰기 의미론, 장애/재복제, 권한·쿼터·스냅샷, YARN 구조/Capacity Scheduler/자원 요청, MapReduce 실행 모델, Streaming(Python), 입력 포맷/압축, Parquet+Spark, NN 운영, DistCp/S3A | 00~14 완료 |
| [trino](trino/README.md) | Trino 484: 실행 모델(stage/task/split), 카탈로그/커넥터, SQL 타입, Python 클라이언트, PostgreSQL 페더레이션/pushdown, Hive·Iceberg·Delta on S3, CBO/통계, 메모리/리소스 그룹, 인증/접근 제어, 장애 허용 실행, dbt-trino, Airflow 연계 | 00~14 완료 |
| [presto](presto/README.md) | Presto(PrestoDB) 0.300 + presto-python-client 0.8.4: 실행 모델(stage/task/split), 카탈로그/커넥터, SQL 타입, Python 클라이언트/REST 프로토콜, PostgreSQL 페더레이션/pushdown, Hive·Iceberg·Delta on S3, CBO/통계/HBO, 메모리/spill/리소스 그룹, Presto C++(Prestissimo) 네이티브 워커, 인증/접근 제어, 운영/장애, Trino 와 비교 | 00~14 완료 |
| [snowflake](snowflake/README.md) | Snowflake (커넥터 4.8 · Snowpark 1.60 · CLI 3.36 · dbt-snowflake 1.12, 서버는 fakesnow 에뮬레이터): 연결/세션 컨텍스트, 커서/바인딩, 타입, 스테이지/COPY, 반정형(VARIANT/FLATTEN), SQL 방언, 테이블 종류/메타데이터, DML/트랜잭션, Snowpark, CLI/REST API, dbt 연계, 실 계정 전용(웨어하우스/Time Travel/Stream/Task/RBAC) | 00~11 완료, 12 는 `.env`(실 계정) 필요 |
| [elasticsearch](elasticsearch/README.md) | Elasticsearch 9.6 + elasticsearch-py: 문서 CRUD/refresh, 매핑, 분석기(nori), 쿼리 DSL, BM25/relevance, 페이지네이션(PIT), 집계, 샤드/복제, bulk/세그먼트, alias/reindex/template, data stream/ILM, 벡터 검색, ES\|QL, 스냅샷/운영, Kafka 연계 | 00~15 노트+테스트 완료 |
| [hive](hive/README.md) | Apache Hive 4.2.1 (HiveServer2 + Metastore + PostgreSQL, Tez local mode; impyla/PyHive/pymetastore): 구성 요소, 테이블/웨어하우스 레이아웃, 파일 포맷/SerDe, 타입, 적재, 파티션/버킷, ACID, HiveQL, 실행 계획/통계, 함수/뷰, Metastore 내부, Iceberg, Spark 공유, HS2 운영, dbt/Airflow 연계 | 00~14 |
| [starrocks](starrocks/README.md) | StarRocks 4.1.9 (allin1 docker + RustFS; pymysql/SQLAlchemy/pyiceberg/ADBC): 아키텍처/MySQL 프로토콜, 테이블 키 모델 4종, 파티션/버킷, INSERT/Stream Load, FILES()/S3, Primary Key 심화, 쿼리 계획/통계, 인덱스/프루닝, 동기·비동기 MV, JSON/ARRAY/MAP/STRUCT, 트랜잭션, Routine Load(Kafka), Iceberg 외부 카탈로그, Python 연계(Arrow Flight SQL), shared-data 모드, RBAC/리소스 그룹/시스템 뷰 | 00~15 노트+테스트 완료 |
| [clickhouse](clickhouse/README.md) | ClickHouse 26.12 (docker 단일 노드 + Keeper/2 노드 클러스터 + RustFS + Iceberg REST; clickhouse-connect/clickhouse-driver): 아키텍처/HTTP·네이티브, MergeTree 파트/머지/희소 인덱스, 정렬 키·파티션·프루닝, 타입/함수, INSERT 경로(async/파일/S3), 엔진 패밀리(Replacing/Summing/Aggregating/Collapsing), 머지/mutation/경량 삭제, MV, 스킵 인덱스, 실행/EXPLAIN/설정, 조인/딕셔너리, JSON/Dynamic/Variant, 코덱/TTL, S3/Iceberg 레이크, Kafka 엔진, 복제/분산(ReplicatedMergeTree/Distributed), 운영(RBAC/quota/백업/Prometheus) + StarRocks 비교 | 00~17 노트+테스트 완료 |
| [postgres](postgres/README.md) | PostgreSQL 19.0 + psycopg 3.3 (docker: primary + 물리 standby + 논리 구독자): 프로세스/설정/카탈로그, 페이지·튜플·TOAST, MVCC, VACUUM, WAL/복구, 격리·잠금, 인덱스 종류, EXPLAIN/플래너/통계, 파티셔닝, 타입, 메모리/I/O, 스트리밍 복제, 논리 복제(Debezium 선행), 함수/트리거/NOTIFY/MERGE, 운영/백업/PITR/권한, 데이터 엔지니어 종합 | 00~15 |
| [prometheus-grafana](prometheus-grafana/README.md) | Prometheus 3.17 + Grafana 13.4 (docker: Prometheus main/remote/agent, Alertmanager, Pushgateway, node/blackbox exporter; prometheus-client/HTTP API): 서버·설정·API, 데이터 모델/노출 포맷, 스크레이프·SD·relabel, PromQL(기초/시간 함수/히스토그램), 규칙과 Alertmanager, TSDB/카디널리티/백필, Pushgateway/exporter, Grafana 프로비저닝/인증, 대시보드 JSON, /api/ds/query·표현식, Unified Alerting, federation/remote write/agent/OTLP, Kubernetes SD/Operator | 00~15 노트+테스트 완료 |
| [rabbitmq](rabbitmq/README.md) | RabbitMQ 4.4.2 (docker 단일 노드 + 3 노드 클러스터; pika 1.5/rstream/paho-mqtt + 관리 API): AMQP 0-9-1 모델(연결·채널·exchange·queue·binding), exchange 종류, 큐/메시지 속성, consumer/ack/prefetch, publisher confirm, quorum queue, DLX/TTL/길이 제한, Streams, 우선순위/single active consumer, vhost/권한/정책, 클러스터/HA, 운영/알람/Prometheus, AMQP 1.0/MQTT, Shovel/Federation/Kafka 비교 | 00~14 노트+테스트 완료 |
| [kafka-connect](kafka-connect/README.md) | Kafka Connect 4.4 + Debezium 3.8 (docker: Connect 워커 + Apicurio Registry + 원천 PostgreSQL 19/MySQL 9.7 + 싱크 PG; requests/confluent-kafka/psycopg/pymysql): Connect 모델(커넥터·태스크·워커·내부 토픽·REST), PostgreSQL 커넥터(슬롯/publication/스냅샷→스트리밍/엔벨로프), 컨버터/Avro, 스냅샷 모드/증분 스냅샷, 오프셋/복구, 타입/스키마 변경, SMT, MySQL 커넥터(binlog/GTID/schema history), JDBC sink, 전달 보장/exactly-once, 오류/DLQ/heartbeat, 다중 워커/메트릭, Outbox, Debezium Server | 00~14 노트+테스트 완료 |
| [dagster](dagster/README.md) | Dagster 1.13.35 (dg 프로젝트, DuckDB/dbt 연계; 서버 없이 ephemeral 인스턴스로 테스트): 프로젝트 구조/dg CLI/Definitions, asset/IO manager/resource/config, op·graph·job, partition/backfill, schedule/sensor/선언적 자동화, asset check, 인스턴스·이벤트 로그, executor/동시성/daemon, 웹서버·GraphQL, Pipes, dbt, Components | 00~15 |
| [minio](minio/README.md) | MinIO RELEASE.2025-10-15 (마지막 커뮤니티 릴리스를 소스 빌드한 docker 단일 노드 + 4 드라이브 + 4 노드 클러스터 + 복제 site2 + RustFS 비교; minio-py 7.2/boto3/mc): 소스 빌드/xl-single, 객체 모델/xl.meta, multipart·조건부 요청·presigned, 복사/삭제/mc, 버저닝, Object Lock, ILM/티어링, IAM/서비스 계정, 버킷 정책/STS/SSE, 이벤트 알림(webhook/Kafka), erasure coding/heal, 분산 클러스터/장애/확장, 버킷·사이트 복제, 운영/메트릭/감사/쿼터, pyarrow/DuckDB/polars/pyiceberg 연계, RustFS 비교 | 00~15 |
| [prefect](prefect/README.md) | Prefect 3.9.9 (로컬 서버 SQLite; prefect-docker/kubernetes/dbt): 아키텍처/설정/프로필, flow·task·서브플로우, 상태 모델, 재시도/타임아웃/훅, 결과 영속화, 캐싱, 동시성(task runner/futures/limit), 런타임/로깅/아티팩트, 트랜잭션, 배포/스케줄(serve·deploy·prefect.yaml), work pool/worker, Block/Variable/Secret, 이벤트/자동화/배포 트리거/pause·suspend, Asset 계보, Docker/Kubernetes 워커(kind), 백그라운드 태스크(delay/serve)·테스트 도구, prefect-dbt/Airflow 비교 | 00~16 노트+테스트 완료 |
| [opensearch](opensearch/README.md) | OpenSearch 3.10 + opensearch-py 3.2 (docker 단일 노드 + 3 노드 클러스터, 보안 플러그인 on): 보안/클라이언트, 문서 CRUD/refresh, 매핑(flat_object/match_only_text/derived), 분석기(nori), 쿼리 DSL, BM25/search pipeline, PIT/페이지네이션, 집계, 샤드/segment replication, bulk/세그먼트, alias/reindex/template, data stream/ISM, 보안 플러그인(DLS/FLS), SQL/PPL, k-NN/하이브리드 검색, 스냅샷/alerting, Kafka/Data Prepper + Elasticsearch 비교 | 00~16 노트+테스트 완료 |
| [datahub](datahub/README.md) | DataHub v1.9.1 (docker: GMS + frontend + MySQL + Kafka + OpenSearch + actions; acryl-datahub 1.9.0.8 CLI/SDK/인제스천): 구성 요소와 쓰기 경로, 엔터티·aspect·URN·MCP/MCL, emitter, Python SDK v2, 인제스천 recipe/stateful, 검색/인덱스, 계보(열 수준/SQL 파싱), 거버넌스 메타(소유자/태그/용어집/도메인/구조화 프로퍼티), 품질(assertion/profile/incident), 이력/삭제/롤백, 트랜스포머/커스텀 소스, MCL/Platform Event/Actions, 인증/인가, PostgreSQL/Kafka/dbt 수집, OpenLineage/Spark/Airflow 계보, 운영/인덱스 복구/DataHub Lite | 완료 (00~15) |
| [openmetadata](openmetadata/README.md) | OpenMetadata 2.1.2 (docker: 서버 + PostgreSQL + Elasticsearch, 원천 PostgreSQL 샘플 DB; openmetadata-ingestion SDK): 구성 요소/JWT, 엔티티 모델·REST/SDK, ingestion 워크플로, 검색, 태그/용어집, 소유/팀/도메인, 역할/정책, 리니지, 사용량/프로파일러, 데이터 품질, 버전/이벤트/피드, 알림(webhook), 커스텀 속성/다른 자산(Kafka 등), dbt 연계, ingestion 배포(Airflow)/앱, 운영/다른 카탈로그 비교 | 진행 중 |
| [parquet-arrow](parquet-arrow/README.md) | Parquet + Apache Arrow (pyarrow 27, 서버 없음; 파일 바이트를 Thrift 디코더로 직접 대조): 파일 해부, Arrow 메모리 모델, row group/page/footer 구조, 인코딩, dictionary, 압축, 통계/page index, predicate pushdown, 컬럼 프루닝, bloom filter, 중첩 타입/레벨, 다중 파일 데이터셋, IPC/zero-copy, Iceberg/Delta/DuckDB/polars/Spark 가 쓴 parquet, 체크섬/암호화/운영 | 진행 중 |

## 새 주제 시작

```bash
cp -r _template <주제>
cd <주제> && rm -rf .venv .pytest_cache && uv sync && uv run pytest   # 템플릿의 .venv 를 지우지 않으면 pytest 가 템플릿 venv 를 가리킨다
```

## 테스트

- 로컬: `cd <주제> && uv run pytest`
- GitHub Actions: 매주 월요일 자동 실행 + 수동 실행 ([weekly-tests.yml](.github/workflows/weekly-tests.yml)).
  `locked`(고정 버전)과 `latest`(최신 버전) 두 번 돌려, 라이브러리 업데이트로 동작이 바뀐 시점을 알 수 있게 한다.
