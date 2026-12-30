# 00. 환경과 구성 요소

**한 줄 요약**: Keycloak 은 Quarkus 위에서 도는 단일 Java 프로세스로, **realm** 마다 자기 발급자(`iss`)·키 쌍·클라이언트를 가진 독립 IdP 이고 모든 상태(설정·사용자·**온라인 세션까지**) 를 관계형 DB 에 둔다. `start-dev` 는 HTTP 허용 + hostname 미고정(`iss` 가 요청 Host 를 따른다) 이고, 운영 모드 `start` 는 **HTTPS 키 자료(또는 `http-enabled`) 와 `hostname`(또는 `hostname-strict=false`)** 이 없으면 기동을 거부한다. 관리 포트 9000 에 health/metrics 가 따로 있다.

## 핵심 개념

### 이 레포의 스택 (`docker-compose.yml`)
- `quay.io/keycloak/keycloak:26.8.4` 를 `start-dev` 로, DB 는 PostgreSQL 19 (`KC_DB=postgres`, `KC_DB_URL=jdbc:postgresql://postgres:5432/keycloak`). 설정은 환경 변수 `KC_<옵션>`(= CLI `--<옵션>` = `conf/keycloak.conf` 의 `<옵션>`) 으로 준다. `kc.sh show-config` 가 어떤 값이 어디서 왔는지(`(ENV)`, `(classpath application.properties)`) 를 보여 주고 비밀번호는 `*******` 로 가린다.
- 이미지에 curl/wget 이 없어 healthcheck 는 bash `/dev/tcp` 로 관리 포트의 `/health/ready` 를 읽는다.
- `KC_BOOTSTRAP_ADMIN_USERNAME/PASSWORD` 는 **master realm 이 비어 있을 때 한 번만** 임시 관리자를 만든다. 그 사용자에는 `is_temporary_admin=["true"]` 속성이 붙고 관리 콘솔이 "영구 관리자를 만들고 이 계정을 지워라" 고 경고한다. (이 레포는 학습용이라 그대로 쓴다.)

### Realm
- realm = 사용자/그룹/역할/클라이언트/인증 플로우/키/세션 설정의 **격리 단위**. `master` 는 다른 realm 을 관리하는 특수 realm 이고 다른 realm 을 만들면 master 에 `<realm>-realm` 클라이언트(그 realm 의 관리 역할 보유) 가 생긴다. 새 realm 안에는 기본 클라이언트 `account`, `account-console`, `admin-cli`, `broker`, `realm-management`(realm 안의 관리 역할, master 의 `master-realm` 에 해당), `security-admin-console` 이 생긴다.
- realm 마다 **자기 RSA 키 쌍**(JWKS 의 `kid` 가 realm 간에 겹치지 않는다) 과 자기 discovery 문서 `/realms/<realm>/.well-known/openid-configuration` 이 있다. 즉 realm 하나가 OIDC 발급자 하나다.
- master realm 기본값: access token 60초, SSO idle 30분 / max 10시간, `sslRequired=external`(사설 IP/localhost 는 HTTP 허용), 이벤트 저장 off, brute force off.

### Discovery 문서와 엔드포인트
- `issuer` 와 모든 `*_endpoint` 는 **요청의 Host 헤더** 로 만들어진다 (dev 모드 `hostname-strict=false`). `127.0.0.1:18190` 로 부르면 `http://127.0.0.1:18190/realms/master`, `localhost:18190` 로 부르면 `http://localhost:18190/realms/master`. 토큰의 `iss` 도 같이 바뀌므로 **앱이 Keycloak 을 부르는 주소와 브라우저가 부르는 주소가 다르면 `iss` 검증이 깨진다** (docker 안에서 `keycloak:8080` 으로 부르는 리소스 서버의 단골 사고). 운영 모드는 `hostname` 으로 고정한다 (14장).
- 엔드포인트: authorization, token, introspection, userinfo, end_session, jwks_uri, registration(동적 클라이언트 등록), revocation, device_authorization, backchannel_authentication(CIBA), pushed_authorization_request(PAR). `grant_types_supported` 에 code/client_credentials/refresh/password/device_code, PKCE `S256`, `backchannel_logout_supported=true`.

### Admin REST API 와 CLI
- 모든 관리는 `/admin/realms/...` REST 다. master 의 `admin-cli` 클라이언트로 password grant → 그 토큰으로 호출. `python-keycloak` 의 `KeycloakAdmin(server_url, username, password, realm_name=<대상 realm>, user_realm_name="master")` 가 그 흐름을 감싸고 만료 전에 토큰을 갱신한다. `get_server_info()` 에 버전·Java 버전·feature 목록·프로바이더·매퍼 타입·비밀번호 정책 종류가 다 있다.
- 컨테이너 안 `kcadm.sh config credentials --server http://localhost:8080 --realm master --user admin --password …` 뒤 `kcadm.sh get realms` 처럼 쓴다 (설정은 `~/.keycloak/kcadm.config`).

### Feature 플래그
- `features` 는 `name/type(DEFAULT|PREVIEW|EXPERIMENTAL|DEPRECATED|DISABLED_BY_DEFAULT)/enabled`. 26.8 에서 기본 on: `PERSISTENT_USER_SESSIONS`, `HOSTNAME_V2`, `ADMIN_FINE_GRAINED_AUTHZ_V2`, `USER_EVENT_METRICS`, `DEVICE_FLOW`, `DPOP`, `PAR`, `CIBA`, `PASSKEYS`, `SCIM_API`, `WORKFLOWS`, `ORGANIZATION`. preview 라 꺼져 있음: `TOKEN_EXCHANGE`(레거시 v1; 표준 token exchange 는 feature 없이 된다, 15장), `SCRIPTS`, `CLIENT_ADMIN_API_V2`. `OPENAPI`, `CLUSTERLESS` 는 experimental. 켜는 법: `--features=token-exchange,scripts` (빌드 옵션). `DOCKER` 를 켜야 `docker-v2` 로그인 프로토콜이 생긴다.
- `profileInfo.name` 은 feature 프로필(`default`, preview 전체를 켜면 `preview`) 이지 에디션 이름이 아니다.

### 관리 포트 (9000)
- `KC_HEALTH_ENABLED=true` → `/health`, `/health/ready`(checks: Graceful Shutdown, Keycloak Initialized, DB 연결), `/health/live`, `/health/started`. `KC_METRICS_ENABLED=true` → `/metrics`(Prometheus 텍스트: JVM, HTTP, DB 풀, 캐시, `keycloak_session_expiration_task_seconds`). **8080 에는 이 경로가 없다**(404). 운영 포트와 분리된 이유는 외부에 노출하지 않기 위해서다.
- `KC_EVENT_METRICS_USER_ENABLED=true` 면 `keycloak_user_events_total{event="login",realm=…,error=""}` 같은 **이벤트 카운터** 가 생기는데, 시리즈는 **첫 이벤트가 나야** 나타난다(기동 직후엔 없음). 태그에 `client_id`/`idp` 를 더하려면 `event-metrics-user-tags`.

### DB 스키마
- Liquibase 가 관리한다(`databasechangelog` 238 행, 공개 스키마 테이블 101 개). `realm`, `user_entity`, `client`, `client_scope_client`, `jgroups_ping`(클러스터 발견, 14장), `auth_session`/`root_auth_session`(진행 중 인증), `offline_user_session`/`offline_client_session`.
- **온라인 세션도 DB 에 저장된다**: `PERSISTENT_USER_SESSIONS`(26 기본) 가 온라인 세션을 `offline_user_session` 테이블에 `offline_flag='0'` 으로 넣는다 (`user_session` 테이블은 없다). 토큰 응답의 `session_state` 가 그 행의 `user_session_id` 다. 그래서 재시작해도 세션이 유지된다 (05장에서 확인).

### dev 모드 vs 운영 모드
| | `start-dev` | `start` |
|---|---|---|
| HTTP | 허용(`http-enabled=true`) | `https-certificate-file` 등 키 자료 필수, 아니면 `http-enabled=true` 명시 |
| hostname | `hostname-strict=false`(요청 Host 사용) | `hostname` 필수, 아니면 `hostname-strict=false` 명시 |
| 캐시 | local | ispn(클러스터) |
| 테마/빌드 | 테마 캐시 off, 매번 augmentation | `--optimized` 로 빌드 재사용 |
| DB | 기본 dev-file(H2) | 외부 DB 권장(dev-file 은 경고) |
- 거부 메시지 순서: 키 자료 없음 → `Key material not provided to setup HTTPS. … see the http-enabled option` 이 **먼저** 난다. `--http-enabled=true` 를 주면 그다음 `hostname is not configured; either configure hostname, or set hostname-strict to false`. 둘 다 주면(`--hostname=localhost --http-enabled=true`) `Profile prod activated` 로 뜬다. HTTP 로 띄우면 "insecure context" 경고가 나며 secure cookie/CORS 가 깨질 수 있으니 실제로는 프록시 뒤 `proxy-headers` 와 함께 쓴다 (14장).

## 헷갈렸던 점 / 함정
- 관리 콘솔 `http://127.0.0.1:18190/admin/` 의 로그인 리다이렉트는 요청 Host 를 따르므로 `localhost` 로 열었다가 `127.0.0.1` 로 바꾸면 세션 쿠키가 다른 origin 이 된다.
- 운영 모드 첫 기동은 "Changes detected in configuration. Updating the server image" 로 augmentation(수 초) 을 먼저 한다. 설정을 바꾸면 매번 다시 빌드하므로 운영에선 `kc.sh build` + `start --optimized`.
- 이벤트 메트릭 시리즈는 이벤트가 한 번 나기 전엔 `/metrics` 에 없다. "메트릭이 안 나온다" 가 설정 문제가 아닐 수 있다.

## 오해 → 실제
- 오해: `start` 를 hostname 없이 돌리면 hostname 오류로 거부된다 → 실제: HTTPS 키 자료 검사가 먼저라 `Key material not provided to setup HTTPS` 로 거부된다. hostname 오류는 `--http-enabled=true` 를 준 뒤에 나온다.
- 오해: `profileInfo.name` 은 에디션(`community`) 이다 → 실제: feature 프로필 이름 `default`.
- 오해: `docker-v2` 로그인 프로토콜이 기본으로 있다 → 실제: `DOCKER` feature 가 DISABLED_BY_DEFAULT 라 `openid-connect`, `saml` 만 있다.

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- https://www.keycloak.org/server/configuration (설정 소스 우선순위, show-config)
- https://www.keycloak.org/server/hostname (hostname v2, `hostname-strict`)
- https://www.keycloak.org/server/enabletls , https://www.keycloak.org/server/reverseproxy
- https://www.keycloak.org/server/health , https://www.keycloak.org/observability/event-metrics
- https://www.keycloak.org/server/features
- https://www.keycloak.org/server/bootstrap-admin-recovery (임시 관리자)
- https://www.keycloak.org/docs/latest/server_admin/#core-concepts-and-terms
