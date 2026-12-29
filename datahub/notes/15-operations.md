# 15. 운영: 내부 저장소, 인덱스 복구, 업그레이드, 백업, 메트릭

**한 줄 요약**: 진실의 원천은 MySQL `metadata_aspect_v2` 한 테이블(urn, aspect, version, metadata JSON) 이고 OpenSearch(검색/그래프/timeseries) 와 Kafka 는 거기서 파생된다. 그래서 인덱스는 날아가도 `RestoreIndices` 로 다시 만들 수 있고, 백업은 MySQL 만 뜨면 되며, 업그레이드(system-update) 는 끝난 단계를 `dataHubUpgrade` 엔터티로 기억해 몇 번 돌려도 같다. 보존 정책은 aspect 버전을 최신 + 20개로 자른다.

## 핵심 개념

- **metadata_aspect_v2**: 열 `urn, aspect, version, metadata(JSON), systemmetadata(JSON: runId/lastObserved/version=누적 쓰기 횟수), createdon, createdby, createdfor`. **version 0 이 항상 최신**이고 번호 N 은 N번째 쓰기(1 이 첫 번째). OpenAPI v3 `?version=N` 으로 옛 버전을 읽을 수 있고(rest.li `/aspects/<urn>?aspect=&version=` 도), 지워진 버전은 404, 다음 번호(= 최신 쓰기 번호) 는 0 과 같은 값이다. 기본 엔터티를 하나 만들면 key + browsePathsV2 + dataPlatformInstance 행이 같이 생긴다.
- **보존 정책(retention)**: `ENTITY_SERVICE_ENABLE_RETENTION=true`(quickstart 기본) 면 system-update 의 `ingest-retention-policies` 단계가 `urn:li:dataHubRetention:(*,*)` = `{version:{maxVersions:20}}` 와 `(dataHubExecutionRequest,dataHubExecutionRequestResult)` = 1 을 엔터티로 넣는다. 25번 쓰면 행은 21개(0 + 5..24): **최신 외에 번호 붙은 20개**를 남기고 쓰는 즉시 지운다(1.9 는 `datahub.retention.buffer` 로 모아 5초마다 drain 하지만 결과는 바로 보였다). 정책을 바꾸려면 `/etc/datahub/plugins/retention/retention.yaml`(`datahub.plugin.retention.path`) 또는 엔터티 직접 수정, `applyOnPolicyChange=true`.
- **검색 인덱스**: `_cat/indices` 에 엔터티마다 `<entity>index_v2`, 그래프 `graph_service_v1`, `system_metadata_service_v1`, timeseries `<entity>_<aspect>aspect_v1`(profile, operation, runEvent…), 사용량 `datahub_usage_event-*`. 인덱스 문서를 지워도 MySQL 은 그대로라 GMS 읽기(`get_aspect`) 는 되고 검색만 빠진다.
- **RestoreIndices**: `datahub-upgrade -u RestoreIndices -a urn=… / urnLike=… / aspectName=… / batchSize=…`(컨테이너) 또는 GMS `GET /openapi/operations/elasticSearch/restoreIndices?urn=…`(POST 는 urn 배열). MySQL 의 version 0 행을 읽어 MCL 로 다시 흘려 인덱스/그래프를 재생성한다(`rowsMigrated` = 다시 보낸 aspect 수). 1.9 에는 `consistency/check|fix` 도 있지만 1.9.1 의 체크 종류는 assertion 류뿐이다.
- **system-update** (`acryldata/datahub-upgrade -u SystemUpdate`, compose 의 `system-update` 서비스, GMS 가 `service_completed_successfully` 로 기다린다): DB 스키마(`DATAHUB_SQL_SETUP_ENABLED`), 인덱스 매핑/설정 재생성(BuildIndices, 필요하면 reindex), Kafka 토픽(`DATAHUB_PRECREATE_TOPICS`), 스키마 레지스트리 스키마, 기본 데이터(보존 정책, entity types, 정책/역할, 플랫폼) 를 넣고 데이터 마이그레이션(브라우즈 경로 백필, 키 aspect 재생성 등 51 단계) 을 돈다. 각 단계는 `urn:li:dataHubUpgrade:<step>` 의 `dataHubUpgradeResult{state: SUCCEEDED}` 를 남기고 다음 실행 때 "was already run … Skipping" 으로 건너뛴다. 재실행은 18~30초, GMS 는 영향 없음. `ingest-retention-policies`/`ingest-entity-types-v1`/`migrate-aspects-<버전>` 같은 단계는 매번 다시 돈다. `docker compose run --rm system-update` 로 수동 실행. `datahub docker check` 는 컨테이너 이름이 달라도 찾고, 한 번 돌고 끝난 system-update 를 "not running" 으로 지적한다(rc≠0).
- **백업/복원**: `mysqldump datahub metadata_aspect_v2`(`--where` 로 일부만 가능) 만 있으면 된다. 복원 뒤 검색/그래프는 RestoreIndices 로 재생성. (Kafka/OpenSearch 볼륨은 백업 대상이 아니다.) `datahub-upgrade -u RestoreBackup` 은 S3/로컬 백업 파일용.
- **상태/설정 API**: `GET /config`(버전·commit, `retention`, `statefulIngestionCapable`, `patchCapable`, `serverType`), `GET /openapi/v1/system-info`(gms/maeConsumer/mceConsumer 상태·버전: quickstart 는 소비자가 GMS 안에 있다), `/system-info/properties`(해석된 설정값 전부: 환경변수가 어떤 키로 들어갔는지 확인할 때).
- **메트릭**: Spring actuator(`/actuator/prometheus`) 가 아니라 **`ENABLE_PROMETHEUS=true` 로 JMX exporter javaagent 가 `:4318/metrics`** 를 연다(compose 에서 `127.0.0.1:17318`). JVM/GC/스레드, Kafka consumer(`records_lag_max` 등), Hazelcast(캐시), Ebean 풀, 그리고 Dropwizard 메트릭 `metrics_<클래스>_<이름>_Count|Mean|OneMinuteRate…`(GraphQLController_search, AspectResource_ingestProposal, ESSearchDAO_searchRequest, MCL 훅별 batch_latency/success, `requestContext_<주체>_<경로>` 요청 수). OTel 은 `ENABLE_OTEL=true` + OTLP 환경변수.
- **DataHub Lite**: 서버 없이 DuckDB(또는 sqlite) 파일에 같은 모델(`metadata_aspect_v2` 0=최신+번호, `metadata_edge_v2` 로 브라우즈 트리) 을 쌓는 싱크 `datahub-lite`(`acryl-datahub[duckdb]`). `~/.datahubenv` 의 `lite:` 설정을 CLI 가 읽는다(`datahub lite init --type duckdb --file …` 는 이 파일이 이미 있어야 한다). `lite list-urns / get --urn [--aspect --version N] / history / ls <경로>(data_platforms/<플랫폼>/instances/default/datasets/…) / export --file`(최신 버전만 MCP 로). 로컬 개발/CI 에서 수집 결과를 눈으로 볼 때 쓴다.
- **다른 카탈로그와 비교(개념)**: OpenMetadata 는 JSON 스키마 기반 엔터티 + MySQL/ES + 서버 안 Airflow 로 수집, PATCH 중심 REST 이고 데이터 품질/프로파일링이 내장되어 있다. Amundsen 은 Neo4j 그래프 + ES 검색 + Databuilder(파이썬 ETL) 로 구조가 느슨하고 사실상 유지보수가 멈췄다. DataHub 는 aspect 지향 모델(PDL) + 버전 저장소 + Kafka 로그(MCP/MCL) 로 스트리밍 변경과 확장(커스텀 aspect/엔터티, 액션) 에 강하다.

## 헷갈렸던 점 / 함정

- `datahub-lite` extra 는 duckdb 를 끌어오지 않는다. `acryl-datahub[duckdb]` 를 넣어야 싱크가 켜진다.
- Lite 설정 YAML 에서 `{file: ${VAR}}` 처럼 flow 매핑 안에 `${` 를 쓰면 파싱 오류다. block 스타일로.
- system-update 가 로그를 많이 찍지만 "Success! Completed upgrade with id SystemUpdate successfully" 가 기준이고, 환경변수 `DATAHUB_PRECREATE_TOPICS/DATAHUB_SQL_SETUP_ENABLED` 는 system-update 전용이다(GMS 에 넣으면 MCL 역직렬화가 깨진다, 00장).
- 검색 메트릭은 `ESSearchDAO_searchRequest` 가 아니라 `GraphQLController_search`/`requestContext_*` 로 세는 게 확실하다(같은 질의는 캐시에 걸려 DAO 카운터가 안 오른다).

## 오해 → 실제

- **오해**: `maxVersions: 20` 이면 행이 20개 남는다.
  **실제**: 최신(version 0) + 번호 붙은 20개 = 21행. `test_mysql_aspect_table_versions_and_retention`.
- **오해**: 없는 번호(25) 를 읽으면 404.
  **실제**: 다음 번호는 최신(version 0) 과 같은 값을 돌려준다. 같은 테스트.
- **오해**: GMS 메트릭은 Spring actuator `/actuator/prometheus` 로 본다.
  **실제**: 404. `ENABLE_PROMETHEUS=true` 로 JMX exporter 가 4318 포트를 연다. `test_config_system_info_metrics_and_docker_check`.
- **오해**: `datahub docker check` 는 quickstart 컨테이너 이름(`datahub-gms`) 만 찾아 우리 compose 는 못 본다.
  **실제**: 찾는다. 한 번 돌고 끝난 system-update 만 "not running" 으로 꼽는다. 같은 테스트.

## 스스로 답해볼 질문

- 검색 인덱스가 다 날아가도 메타데이터는 남나? → 남는다(MySQL). `RestoreIndices` 로 재생성.
- aspect 버전은 무한히 쌓이나? → 보존 정책이 켜져 있으면 최신 + 20개. 끄면 쌓인다.

## 대응 테스트

- [tests/test_15_operations.py](../tests/test_15_operations.py) (system-update 재실행 ~20초, Lite 는 `recipes/15-operations/lite.yml`)

## 참고

- 저장소/서빙 구조: https://docs.datahub.com/docs/architecture/metadata-serving , aspect 버전: https://docs.datahub.com/docs/advanced/aspect-versioning
- 보존 정책: https://docs.datahub.com/docs/advanced/db-retention
- 인덱스 복구: https://docs.datahub.com/docs/how/restore-indices , datahub-upgrade 컨테이너: https://docs.datahub.com/docs/docker/datahub-upgrade , 업그레이드: https://docs.datahub.com/docs/how/updating-datahub
- 백업: https://docs.datahub.com/docs/how/backup-datahub
- 모니터링: https://docs.datahub.com/docs/advanced/monitoring , 환경변수: https://docs.datahub.com/docs/deploy/environment-vars
- DataHub Lite: https://docs.datahub.com/docs/datahub_lite
- OpenAPI(operations/system-info): https://docs.datahub.com/docs/api/openapi/openapi-usage-guide
