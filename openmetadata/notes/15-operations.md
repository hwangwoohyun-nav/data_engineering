# 15. 운영: 설정, 메트릭, reindex, 백업/마이그레이션, Data Insights, 다른 카탈로그 비교

**한 줄 요약**: OpenMetadata 의 **진실은 PostgreSQL 한 DB**(엔티티 = `<type>_entity` 테이블의 JSONB 한 행, 관계 = `entity_relationship`, 태그 = `tag_usage`, 시계열 = `entity_extension_time_series`) 이고 Elasticsearch 는 거기서 **다시 만들 수 있는 파생 인덱스**다. 그래서 백업은 `pg_dump` 하나면 되고, 검색이 깨지면 reindex(앱 또는 `openmetadata-ops.sh reindex`) 로 복구한다. 설정은 `/system/settings`(DB 의 `openmetadata_settings`), 상태/메트릭은 admin 포트 `18586` 의 `/healthcheck`·`/prometheus` 와 `/system/status`·`/system/diagnostics`, 데이터 품질 지표(설명/소유자 비율) 는 Data Insights 앱이 매일 스냅샷을 찍어 차트/KPI 로 보여 준다.

## 핵심 개념

### 상태와 메트릭
| 어디 | 무엇 |
|---|---|
| `GET /system/version` | `{version: 2.1.2, revision, timestamp}` |
| `GET /system/status` | database/searchInstance/pipelineServiceClient 각각 `passed`+message |
| `GET /system/diagnostics` | JVM heap/GC/thread, DB 풀 등 |
| `GET /system/entities/count`, `/system/services/count` | 타입별 수 |
| `GET /search/stats` | clusterHealth, 인덱스별 문서 수/크기 |
| admin `:18586/healthcheck` | Dropwizard healthcheck (`OpenMetadataServerHealthCheck`, `database`, `deadlocks`) |
| admin `:18586/prometheus` | `http_server_requests_sec_seconds_*`, `db_query_count_total`, `db_pool_connections`, `entity_operations_total`, `jvm_*`, alert/bulk/async 메트릭 |

### 설정
- `GET /system/settings` 는 `config_type` 목록(login/search/lineage/assetCertification/email/workflow/entityRules …), `GET /system/settings/{type}` → `{config_type, config_value}`, `PUT /system/settings {config_type, config_value}` 로 바꾸면 바로 반영(저장은 `openmetadata_settings` 테이블). `/system/config/auth|authorizer|jwks|pipeline-service-client` 는 읽기 전용 서버 설정(env 에서 온다). 08장의 계보 기본 깊이(2) 는 `lineageSettings` 가 준다.
- **PUT 은 스키마 검증을 하지 않는다**: 수동 확인에서 `loginConfiguration` 에 `{"bogus": 1}` 을 넣으니 500 이 나면서도 저장됐고 그 뒤 로그인이 `Setting not found` 로 막혔다. DB 에서 `update openmetadata_settings set json=… where configtype='loginConfiguration'` 으로 되돌렸다 (테스트로는 남기지 않음 — 서버를 잠근다).

### DB 안에서 보기 (`learn-om-db`, `openmetadata_db`)
- 엔티티 테이블은 `json jsonb` 한 열과 거기서 **generated** 된 `id/name/updatedat/updatedby/deleted` + `fqnhash`. 233 개 테이블 중 `*_entity` 가 80 여 개.
- `entity_relationship(fromid, toid, fromentity, toentity, relation smallint, json)`: 스키마→테이블은 `relation 0`(CONTAINS). 계보는 같은 테이블에 UPSTREAM 코드로.
- `server_change_log`(117 행, 마지막 `2.1.2`) 와 `server_migration_sql_logs` 가 마이그레이션 이력. `openmetadata-ops.sh validate|info|migrate|check-connection|reindex|drop-create|regenerate-bot-tokens …` 가 그 위에서 돈다(컨테이너 안에서 `-c` 없이 실행: 스크립트가 `conf/openmetadata.yaml` 을 넣는다).

### 검색 인덱스는 파생물
- ES 문서 id = 엔티티 id, alias `table_search_index` → 실제 인덱스 `table_search_index_rebuild_<ts>`. 문서를 지우면 검색만 안 되고 `GET /tables/name/…` 은 된다 → `POST /search/reindexEntities [{id,type}]`(최대 500) 로 그 엔티티만 다시. 인덱스를 통째로 지우면 검색이 500 `SEARCH_INDEX_NOT_FOUND` → `SearchIndexingApplication` 을 `{entities:[table], recreateIndex:true}` 로 돌리면 **새 `_rebuild_` 인덱스를 만들고 alias 를 옮긴다** (UI 의 Settings → Search → Re-index).

### 백업과 업그레이드
- 백업 = `pg_dump -Fc openmetadata_db`(ES 는 안 뜬다). 새 DB 에 `pg_restore` 하면 `table_entity`/`entity_relationship` 행 수가 같다(`test_database_tables_and_backup`). 복원 뒤엔 reindex.
- 업그레이드 절차(공식 문서): DB 백업 → 새 버전 이미지로 `migrate`(compose 의 `om-migrate` 컨테이너가 `openmetadata-ops.sh migrate`) → 서버 기동 → reindex → ingestion 이미지도 같은 버전으로. 비밀은 기본 `SECRET_MANAGER: db`(DB 에 암호화 저장) 라 덤프에 같이 들어간다.

### CSV export/import
- `GET /tables/name/{fqn}/export` → `text/plain` CSV, 헤더 `column.name*, column.displayName, column.description, column.dataTypeDisplay, column.dataType*, column.arrayDataType, column.dataLength, column.tags, column.glossaryTerms`(`*` 필수). 열 단위 편집용. `PUT /tables/name/{fqn}/import?dryRun=true|false`(본문 text/plain) → `CsvImportResult{dryRun, status, numberOfRowsProcessed/Passed/Failed, importResultsCsv(행마다 status/details)}`. 헤더가 다르면 `status: aborted, abortReason: #INVALID_HEADER …`. 같은 형식이 databaseSchema/database/service/glossary/team/user/users 에도 있고 `*Async` 는 잡 id 를 돌려준다.

### Data Insights 와 KPI
- `DataInsightsApplication`(내장, 기본 매일 03:00) 이 자산마다 `di-data-assets-<type>` 데이터 스트림(ES) 에 스냅샷 문서(`entityType, columnCoverage{total, described, glossaryLinked, piiClassified}, owners, tier, description…`) 를 쓴다. `entityStats` 에 `[DataAssetsWorkflow] table` 처럼 타입별 건수.
- 시스템 차트 `GET /analytics/dataInsights/system/charts/name/<name>/data?start&end[&filter=<ES query>]`: `total_data_assets`(group=table/database/…), `percentage_of_data_asset_with_description|owner`, `*_summary_card`, `*_kpi`. 결과는 `{results:[{count, day, group?}]}` 하루 단위.
- KPI: `POST /kpi {name, dataInsightChart: "<*_kpi 차트 FQN>", startDate, endDate, targetValue, metricType: PERCENTAGE|NUMBER}` → `GET /kpi/{fqn}/kpiResult?startTs&endTs` 가 그 차트 값 그대로. (`/kpi/{id}/latestKpiResult` 는 404 — FQN 이 아니라서.)
- `/analytics/dataInsights/charts` 는 옛 엔티티 기반 차트 목록(TotalEntitiesByType …) 이라 2.x UI 는 쓰지 않는다.

### 다른 카탈로그와 비교 (개념 정리, 테스트 없음)
| | OpenMetadata | DataHub (이 레포 datahub 주제) | Amundsen | Unity Catalog |
|---|---|---|---|---|
| 저장 | PostgreSQL/MySQL JSONB + ES 파생 | MySQL/PG(aspect 버전 행) + Kafka(MCL/MCP) + ES + graph | Neo4j/Atlas + ES | Databricks 메타스토어(테이블 자체를 관리) |
| 모델 | JSON Schema 엔티티, PATCH 로 변경, 버전은 통째 스냅샷 | URN + aspect 단위, 버전은 aspect 마다 | 엔티티/관계 | 3-level namespace, 권한 중심 |
| ingestion | Python 워크플로(동일 패키지) + 서버가 Airflow 에 배포(14장) | Python CLI/`datahub ingest`, Actions, 서버 UI ingestion 은 executor | Databuilder 배치 | 자동(플랫폼 내부) |
| 품질/계보/태그 | 내장 profiler·TestCase·DbtLineage·분류/용어집 | assertion·lineage·tag/glossary, Kafka 이벤트 | 최소 | 계보/권한은 플랫폼 기능 |
| 이벤트 | ChangeEvent(DB) + Webhook/알림(11장) | Kafka 토픽이 1급(MCL/PE) | 없음 | 감사 로그 |

## 헷갈렸던 점 / 함정
- ES 를 지워도 메타데이터는 안 잃는다. 반대로 DB 를 잃으면 ES 로 복구할 수 없다.
- `/search/query` 로 ES 문서를 보려면 alias 이름을 쓰고, 삭제는 실제 인덱스(`_rebuild_`) 이름으로.
- `openmetadata-ops.sh -c conf/… validate` 처럼 `-c` 를 주면 도움말만 나온다(스크립트가 이미 붙인다).
- Data Insights 차트는 **앱이 돈 날**만 값이 있다. 앱을 돌리기 전엔 `results: []`.

## 오해 → 실제
- **오해**: `/system/settings` PUT 은 잘못된 값을 거부한다.
  **실제**: 저장한 뒤 500 이고 로그인까지 깨진다(수동 확인, 위 참조).
- **오해**: recreateIndex 는 기존 인덱스를 비우고 다시 채운다.
  **실제**: `_rebuild_<ts>` 인덱스를 새로 만들고 alias 를 옮긴다 (`test_search_index_is_derived_from_db`).
- **오해**: `/kpi/{id}/latestKpiResult` 로 최신 값을 본다.
  **실제**: id 는 404, `/kpi/{fqn}/kpiResult` (`test_data_insights_and_kpi`).
- **오해**: CSV import 는 테이블 설명/태그 같은 테이블 수준 필드도 다룬다.
  **실제**: 테이블 export 는 열 단위(`column.*`) 뿐이다 (`test_csv_export_import`).

## 대응 테스트
- [tests/test_15_operations.py](../tests/test_15_operations.py) (`docker exec learn-om-db|learn-om-server` 가 되어야 DB/ops 테스트가 돈다)

## 참고
- https://docs.open-metadata.org/latest/deployment/backup-restore-metadata
- https://docs.open-metadata.org/latest/deployment/upgrade
- https://docs.open-metadata.org/latest/deployment/metrics
- https://docs.open-metadata.org/latest/how-to-guides/admin-guide/data-insights
- https://docs.open-metadata.org/latest/how-to-guides/data-discovery/import-export
- https://docs.open-metadata.org/latest/deployment/secrets-manager
