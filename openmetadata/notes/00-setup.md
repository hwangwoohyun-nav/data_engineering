# 00. 환경과 구성 요소: 서버/DB/검색 인덱스, 로그인·JWT, SDK 연결

**한 줄 요약**: OpenMetadata 는 **서버(Java/Dropwizard, REST API + UI) + 메타데이터 DB(PostgreSQL/MySQL, 진실의 원천) + 검색 엔진(Elasticsearch/OpenSearch, 탐색·검색용 복제본)** 세 개로 완결되고, 원천에서 메타데이터를 뽑아 오는 **ingestion** 은 서버 밖(Python 패키지 `openmetadata-ingestion`, 보통 Airflow 가 스케줄) 에서 REST API 로 밀어 넣는다. 모든 API 호출은 서버가 RSA 로 서명한 JWT 가 있어야 하고, 사람은 로그인(1시간) 또는 personal access token, 봇은 만료 없는 토큰을 쓴다.

## 핵심 개념

### 구성 요소와 역할
| 구성 요소 | 이 레포 | 역할 |
|---|---|---|
| `openmetadata/server:2.1.2` | `learn-om-server` `127.0.0.1:18585`(API/UI), `:18586`(admin: `/healthcheck`, `/prometheus`) | REST API(`/api/v1/...`) 와 React UI. 엔티티를 DB 에 쓰고 같은 트랜잭션 흐름에서 검색 인덱스도 갱신한다 |
| PostgreSQL(`openmetadata/postgresql:2.1.2`) | `learn-om-db` `:15460` | **진실의 원천**. 엔티티는 `*_entity` 테이블의 JSONB, 관계는 `entity_relationship` |
| Elasticsearch 9.3.0 | `learn-om-search` `:19210` | 엔티티 유형마다 `table_search_index` 같은 인덱스(reindex 뒤엔 `<name>_rebuild_<ts>` 인덱스 + 같은 이름의 alias). 검색/탐색/리니지 조회 용. 날아가도 DB 에서 reindex 로 복구(15장) |
| `om-migrate`(server 이미지, `openmetadata-ops.sh migrate`) | 한 번 돌고 끝 | DB 스키마 마이그레이션 + 부트스트랩(기본 역할/정책/분류/bots/앱). 서버는 이게 끝나야 뜬다 |
| ingestion(`openmetadata/ingestion:2.1.2`, Airflow) | `--profile airflow`, `:18587` (14장) | 서버의 "파이프라인 서비스 클라이언트" 가 DAG 를 배포·실행하는 곳. **없어도 서버는 뜨고**, 호스트에서 `metadata ingest` 로 직접 적재할 수 있다 |
| 원천 PostgreSQL 19 | `learn-om-source` `:15461` DB `shop` | 적재 대상 샘플(sales/inventory 스키마, FK, 뷰, 주석). `pg_stat_statements` 를 켜 두었다(08장 usage) |

- 서버는 ingestion 을 직접 실행하지 않는다. `/services/ingestionPipelines/status` 는 Airflow 가 없으면 HTTP 200 에 `{"code": 404, "reason": "Unable to connect to Airflow APIs ..."}` 를 돌려주고, UI 의 "Add Ingestion/Run" 만 못 쓸 뿐 나머지는 전부 동작한다.
- 릴리스 compose(`docker-compose-postgres.yml`) 의 환경 변수는 거의 전부 기본값이 있다. 이 레포는 `DB_*`, `ELASTICSEARCH_*`, `PIPELINE_SERVICE_CLIENT_ENDPOINT`, `SERVER_HOST_API_URL` 과 포트만 남기고 줄였다. 중요한 기본값: `AUTHENTICATION_PROVIDER=basic`, `AUTHORIZER_ADMIN_PRINCIPALS=[admin]`, `AUTHORIZER_PRINCIPAL_DOMAIN=open-metadata.org` → 관리자 `admin@open-metadata.org`/`admin`.

### 인증: 모든 요청은 JWT
- 토큰 없는 요청은 `401 {"code":401,"message":"Not Authorized! Token not present"}`, 잘못된 토큰은 `Invalid token.`. 예외는 `/system/version`, `/system/config/*`(jwks/auth), admin 포트.
- **basic 로그인** `POST /users/login` `{"email", "password": base64(비밀번호)}` → `accessToken`(+refreshToken). payload 는 `sub/username/email/roles/isBot/tokenType=OM_USER/exp`. `exp - iat = 3600` (1시간). base64 는 암호화가 아니라 인코딩이므로 운영은 HTTPS 가 전제다.
- 서버는 `RSA_PRIVATE_KEY_FILE_PATH` 의 개인키로 RS256 서명하고 공개키를 `GET /system/config/jwks` 로 공개한다. 테스트는 PyJWT 로 jwks 의 `kid` 가 맞는 키를 골라 서명·issuer(`open-metadata.org`) 를 검증했다. `AUTHENTICATION_PUBLIC_KEYS` 가 그 URL 목록이다(컨테이너 안 `localhost:8585`).
- **bot 토큰**: `GET /bots/name/ingestion-bot` → `botUser.id` → `GET /users/auth-mechanism/{id}` 의 `config.JWTToken`. payload `isBot=true, tokenType=BOT, roles=[IngestionBotRole], exp=null`(만료 없음). ingestion 워크플로/SDK 가 쓰는 토큰이 이것이다(UI 의 Settings → Bots). 부트스트랩된 bot 은 `ingestion-bot` 외에 `lineage-bot`, `governance-bot`, `autoClassification-bot`, 앱별 `*ApplicationBot` 등 기능별로 나뉜다.
- **personal access token**: `PUT /users/security/token {"tokenName", "JWTTokenExpiry": "OneHour"|"1"|"7"|"30"|"60"|"90"|"Unlimited"}` → `tokenType=PERSONAL_ACCESS`. `GET /users/security/token?username=` 로 목록, `PUT /users/security/token/revoke {"tokenIds":[...]}` 로 폐기. 테스트 세션은 로그인 토큰이 1시간이면 끊기므로 하루짜리 PAT 를 만들어 쓰고 끝에 폐기한다(`conftest.admin_token`).

### Python SDK 연결
```python
from metadata.ingestion.ometa.ometa_api import OpenMetadata
om = OpenMetadata(OpenMetadataConnection(hostPort="http://127.0.0.1:18585/api",
                                         authProvider="openmetadata",
                                         securityConfig=OpenMetadataJWTClientConfig(jwtToken=token)))
om.get_server_version()   # "2.1.2"   om.client_version  # "2.1.2.0" (property)
om.get_by_name(User, "admin").name.root   # 응답은 pydantic 모델. 이름/FQN 같은 문자열 타입은 RootModel 이라 .root
```
- `hostPort` 는 `/api` 까지. 서버 2.1.2 ↔ 패키지 `openmetadata-ingestion==2.1.2.x` 처럼 **major.minor.patch 를 맞춘다** (스키마가 패키지에 생성돼 들어 있어서 어긋나면 필드가 없거나 검증 오류).
- ingestion YAML 의 `workflowConfig.openMetadataServerConfig` 가 같은 구조(`hostPort`/`authProvider`/`securityConfig.jwtToken`) 다.

### 서버가 부트스트랩해 두는 것 (migrate 단계)
- 역할 `DataConsumer`/`DataSteward` + bot 역할들, 정책 `DataConsumerPolicy`/`DataStewardPolicy`/`OrganizationPolicy`/`TeamOnlyPolicy` …(06장)
- 분류 `PII`/`Tier`/`PersonalData`/`Certification`/`KnowledgeCenter`(04장), 팀 루트 `Organization`(05장)
- 엔티티 타입 목록 `GET /metadata/types?category=entity` (table/databaseSchema/topic/pipeline/dashboard/mlmodel/container/glossaryTerm/user/team … 2.x 에는 aiApplication/mcpServer/ontology/dataContract 같은 것도 보인다)
- 앱 `SearchIndexingApplication`/`DataInsightsApplication`/`DataRetentionApplication` …(14장), ES 인덱스 `*_search_index`(분류 5건은 이미 색인됨)
- admin 포트 `/prometheus` 에 `http_server_requests_sec_seconds_bucket`, `jvm_memory_used_bytes` 등 Micrometer 메트릭(15장)

## 헷갈렸던 점 / 함정
- 호스트 포트를 기본 8585 에서 옮겨도 서버 안의 `AUTHENTICATION_PUBLIC_KEYS` 는 컨테이너 내부 `localhost:8585` 그대로 둔다(서버가 자기 자신을 부른다).
- ES 9 는 `vm.max_map_count` 262144 를 요구하는데 이 호스트는 65530 이라 `node.store.allow_mmap=false` 로 띄웠다.
- `om-migrate` 는 `depends_on: condition: service_completed_successfully` 로 서버 앞에 둔다. 서버만 재시작할 때는 다시 돌지 않는다(이미 적용된 마이그레이션은 건너뛴다).
- 로그인 응답의 access token 은 1시간. 오래 도는 스크립트/테스트는 PAT 나 bot 토큰을 쓴다.

## 오해 → 실제
- **오해**: SDK `health_check()` 가 토큰까지 확인해 주니 잘못된 토큰이면 예외가 날 것이다.
  **실제**: `health_check()` 는 인증이 필요 없는 `/system/version` 만 부르므로 `jwtToken="bad"` 로도 `True`. 토큰 검증은 실제 엔티티 조회(`get_by_name(User, "admin")` → `APIError: Not Authorized! Invalid token.`) 로 해야 한다 (`test_sdk_client_connects_with_jwt`).
- **오해**: 로그인 access token 의 만료는 compose 의 `AUTHENTICATION_SESSION_EXPIRY`(604800 = 7일) 일 것이다.
  **실제**: `exp - iat == 3600`, 1시간이다. 7일은 refresh token/세션 쪽이고, 오래 쓰려면 PAT(`JWTTokenExpiry` 1~90일/Unlimited) 를 만든다 (`test_login_returns_short_lived_jwt_with_claims`, `test_personal_access_token_outlives_login_token`).
- **오해**: `om.client_version()` 은 메서드다.
  **실제**: property(`"2.1.2.0"`). `get_server_version()` 만 메서드다 (`test_server_version_and_healthcheck`).

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- 공식 문서: https://docs.open-metadata.org/latest/quick-start/local-docker-deployment (Docker 배포), https://docs.open-metadata.org/latest/deployment/security/basic-auth (basic 인증), https://docs.open-metadata.org/latest/how-to-guides/admin-guide/bots (bots/JWT), https://docs.open-metadata.org/latest/sdk/python (Python SDK)
- 릴리스 compose: https://github.com/open-metadata/OpenMetadata/releases/tag/2.1.2-release
