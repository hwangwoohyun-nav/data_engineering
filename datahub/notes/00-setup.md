# 00. 환경: 구성 요소, GMS/UI/CLI 로 한 바퀴

**한 줄 요약**: DataHub 는 GMS(Java 메타데이터 서비스) 하나가 쓰기(REST/GraphQL → MySQL `metadata_aspect_v2` 한 테이블) 와 읽기(검색은 OpenSearch) 를 담당하고, 쓰기 결과는 Kafka `MetadataChangeLog_*` 토픽으로 흘러 GMS 안의 MAE 소비자가 검색/그래프 인덱스를 갱신한다. 그래서 **DB 는 즉시, 검색은 몇 초 뒤**에 보인다. frontend 는 세션 로그인(`datahub`/`datahub`) 을 GMS 호출로 바꿔 주는 얇은 층이고, system-update 는 기동 때 한 번 돌며 스키마/인덱스/토픽/기본 정책·사용자를 만든다.

## 핵심 개념

- **구성 요소** (`docker-compose.yml`, 공식 quickstart 와 같은 구성):
  | 컨테이너 | 역할 | 포트 |
  |---|---|---|
  | `datahub-gms` | 메타데이터 서비스. REST(`/openapi/v3`, `/entities`), GraphQL(`/api/graphql`), 내장 schema registry(`/schema-registry/api`), MCE/MAE/PE Kafka 소비자(`MCE_CONSUMER_ENABLED` 등으로 같은 프로세스에 둠) | 17080 |
  | `frontend` | React UI + Play 서버. 로그인(`/logIn`, JAAS `user.props`), 세션 쿠키 `PLAY_SESSION`, `/api/v2/graphql` 을 GMS 로 프록시하면서 actor 를 붙임 | 17002 |
  | `mysql` | aspect 저장소. 테이블은 **`metadata_aspect_v2` 하나** (`urn, aspect, version, metadata(JSON), systemmetadata, createdon, createdby, createdfor`) | 17306 |
  | `broker` | KRaft Kafka. `MetadataChangeProposal_v1`(쓰기 제안) → `MetadataChangeLog_Versioned_v1`/`_Timeseries_v1`(쓰기 로그) → `PlatformEvent_v1`(상위 이벤트), `FailedMetadataChangeProposal_v1`, `DataHubUsageEvent_v1`(UI 사용 추적), 레거시 `MetadataChangeEvent_v4` | 17092 |
  | `search` | OpenSearch (보안 플러그인 off). 엔터티마다 `<entity>index_v2`, timeseries aspect 마다 `<entity>_<aspect>aspect_v1`, 그래프(계보/관계) 는 `graph_service_v1` 인덱스 (Neo4j 대신 `GRAPH_SERVICE_IMPL=elasticsearch`), aspect 별 `systemMetadata`(runId/lastObserved) 는 `system_metadata_service_v1` | 17200 |
  | `system-update` | `datahub-upgrade -u SystemUpdate`. DB 스키마 생성, 인덱스 매핑 생성/재색인, 토픽 사전 생성, bootstrap(기본 정책 17개, 역할, 루트 사용자 `datahub`, 플랫폼 목록…) 을 **51 단계** 로 실행하고 종료. 단계마다 `urn:li:dataHubUpgrade:<step>` 엔터티에 `dataHubUpgradeResult` aspect 를 남겨 다음 기동 때 건너뛴다 | - |
  | `actions` | Actions 프레임워크 컨테이너. 설정이 비어 있으면 시스템 액션(UI 인제스천 executor 등) 만 돈다 (11장) | - |
- **쓰기 경로**: 클라이언트 → GMS REST(`emitter.emit(MCP)`) → MySQL 에 aspect 행 insert(버전 0 = 최신) → MCL 을 Kafka 로 발행 → GMS 의 MAE 소비자가 받아 OpenSearch 인덱스/그래프 갱신. `graph.exists(urn)`/`get_aspect` 는 MySQL 을 보므로 즉시 참이고, 검색(`get_urns_by_filter`, UI 검색) 은 MCL 처리와 인덱스 refresh(3s) 뒤에 보인다 → 테스트는 `wait_indexed`.
- **"no-code" 저장**: `/config` 의 `noCode: true`. 엔터티·aspect 종류가 늘어도 테이블이 늘지 않고, aspect JSON 이 `metadata` 열에 들어간다. 엔터티 등록부(entity registry YAML) 가 어떤 aspect 가 어느 엔터티에 붙는지 정의한다 (01장).
- **actor**: GMS 에 토큰 없이 직접 부르면(`METADATA_SERVICE_AUTH_ENABLED=false` 기본) 요청 주체가 `urn:li:corpuser:__datahub_system` 이고 모든 플랫폼 권한을 가진다. frontend 세션으로 부르면 로그인한 `urn:li:corpuser:datahub`. (12장에서 인증을 켠다.)
- **같은 메타데이터를 보는 네 가지 창**: OpenAPI v3 `GET /openapi/v3/entity/dataset/{urn}?aspects=…`(aspect 별 `value`/`systemMetadata`), GraphQL `dataset(urn)`(UI 가 쓰는 모델: `properties.description` 등으로 재구성), Python `DataHubGraph.get_aspect`, CLI `datahub get --urn … --aspect …`. 모두 GMS 를 거친다.
- **hard delete**: `graph.delete_entity(urn, hard=True)` 는 MySQL 행과 인덱스 문서를 모두 지운다 (OpenAPI GET 404, 검색에서 빠짐). soft delete 와의 차이는 09장.

## 헷갈렸던 점 / 함정

- compose 의 환경 변수: `SCHEMA_REGISTRY_SYSTEM_UPDATE`, `SPRING_KAFKA_PROPERTIES_*`, `USE_CONFLUENT_SCHEMA_REGISTRY`, `DATAHUB_PRECREATE_TOPICS` 는 **system-update 전용** 이다. GMS 에 같이 주면 GMS 의 Kafka Avro 역직렬화가 `NullPointerException: "original" is null` 로 깨져 MCL 을 전부 `Records discarded` 하고, 검색 인덱스가 영원히 비어 있다 (DB 엔 있는데 검색이 안 되는 증상). 처음 올릴 때 겪어서 `x-gms-env` 앵커에서 뺐다.
- `/config` 의 `managedIngestion.defaultCliVersion`(1.9.0.8) 은 UI 인제스천이 설치할 CLI 버전이고, 서버 버전(v1.9.1) 과 번호 체계가 다르다 (CLI 는 `1.9.0.x` 가 v1.9.1 서버용).
- system-update 가 만드는 Kafka 토픽은 파티션 3(`PARTITIONS`) 이다. 같은 urn 의 MCL 은 urn 키로 파티션이 정해져 순서가 지켜진다 (11장).
- frontend 로그인은 JSON `{"username","password"}` 를 `/logIn` 에 POST 하면 200 과 `PLAY_SESSION` 쿠키. UI GraphQL 은 `/api/v2/graphql` (GMS 의 `/api/graphql` 과 경로가 다르다).

## 오해 → 실제

- **오해**: system-update 가 MySQL 에 aspect 테이블 외에도 인덱스/상태용 테이블 여러 개를 만들 것이다.
  **실제**: 테이블은 `metadata_aspect_v2` 하나뿐이고, system-update 자신의 진행 상태도 그 테이블에 `dataHubUpgrade` 엔터티의 aspect 로 들어간다. `test_system_update_created_storage`.
- **오해**: 인증 없이 GMS GraphQL 의 `me` 를 부르면 기본 사용자 `urn:li:corpuser:datahub` 로 보일 것이다.
  **실제**: `urn:li:corpuser:__datahub_system` (시스템 사용자, `managePolicies` 포함 전권). `datahub` 사용자는 frontend 세션으로 불렀을 때만. `test_actor_without_token_is_system_user`.
- **오해**: system-update 의 결과는 `urn:li:dataHubUpgrade:SystemUpdate` 엔터티 하나에 기록될 것이다.
  **실제**: 51 단계 각각이 `urn:li:dataHubUpgrade:<step-id>`(예: `BuildIndicesIncremental_v1.9.1-0`, `bootstrap-root-user-v5`) 엔터티로 남고 `SystemUpdate` 라는 urn 은 없다. 단계 id 에 버전이 붙어 있어 업그레이드 때 새 단계만 다시 돈다. 같은 테스트.

## 스스로 답해볼 질문

- 요청 하나가 어떤 컴포넌트를 거치나? → 쓰기: 클라이언트 → GMS → MySQL → Kafka MCL → GMS(MAE) → OpenSearch. 읽기(GET): GMS → MySQL. 검색: GMS → OpenSearch. UI: frontend → GMS.
- system-update 는 뭘 만드나? → MySQL 테이블, OpenSearch 인덱스(엔터티·timeseries·그래프), Kafka 토픽, 기본 정책/역할/사용자/플랫폼 엔터티. 끝나면 종료(`service_completed_successfully`) 하고 GMS 가 그 뒤에 뜬다.

## 대응 테스트

- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고

- 아키텍처 개요: https://docs.datahub.com/docs/architecture/architecture
- 메타데이터 서비스(GMS) 와 서빙 계층: https://docs.datahub.com/docs/architecture/metadata-serving
- 인제스천 경로(MCP/MCL): https://docs.datahub.com/docs/architecture/metadata-ingestion
- Quickstart (docker compose 구성): https://docs.datahub.com/docs/quickstart
- docker 환경 변수(시스템 업데이트/GMS): https://docs.datahub.com/docs/deploy/environment-vars
- OpenAPI 사용 안내: https://docs.datahub.com/docs/api/openapi/openapi-usage-guide
