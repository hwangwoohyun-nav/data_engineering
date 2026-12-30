# Keycloak

한 줄 요약: **데이터 플랫폼의 출입구 역할을 하는 오픈소스 IAM(Identity and Access Management) 서버**. OIDC/OAuth2/SAML 로 로그인·토큰 발급을 대신해 주고(SSO), 사용자/그룹/역할/클라이언트를 realm 단위로 관리하며, LDAP/외부 IdP 와 연합한다. Airflow·Superset·Grafana·Trino·MinIO·Argo CD·Kafka 같은 도구에 "OIDC 로 붙여라" 가 늘 요구되는데, 토큰의 어떤 클레임이 어디서 오는지·세션은 언제 끝나는지·운영 모드는 왜 안 뜨는지가 사고의 단골이라 배운다.

- 버전: 서버 `quay.io/keycloak/keycloak:26.8.4` (dev 모드 `start-dev` + PostgreSQL 19, `docker-compose.yml` 로 고정), 클라이언트 `python-keycloak 7.1.1`(Admin REST + OpenID) · `PyJWT 2.15.1`(토큰 검증) · `requests`(로그인 폼/엔드포인트 직접 호출) · `Authlib 1.10`/`FastAPI`(12장) · `ldap3`(09장) · `confluent-kafka`(13장), Python 3.12. `pyproject.toml`/uv.lock 으로 고정
- 띄우기: `cp .env.example .env` 뒤 `docker compose up -d --wait` (HTTP `127.0.0.1:18190`, 관리 콘솔 `http://127.0.0.1:18190/admin/` admin/`LEARN_KC_ADMIN_PASSWORD`, 관리 포트 `:18199` /health·/metrics, PostgreSQL `:15480`). 내리기: `docker compose down -v`
- 프로필(그 장에서만, 없으면 skip): `--profile ldap`(09장 OpenLDAP `:13990`, ldap 주제의 `learn-openldap:2.6.10` 이미지), `--profile grafana`/`--profile kafka`(13장 Grafana `:13001`, Kafka OAUTHBEARER `:19495`), `--profile cluster`(14장 프로덕션 모드 2 노드 + nginx `:18195`)
- 테스트: `uv sync && uv run pytest` (서버가 없으면 skip). 모듈마다 realm `learn-NN-<uuid>` 를 만들고 끝나면 지운다. master realm 은 조회만 한다. 다른 서버는 `LEARN_KC_URL` (실제 운영 서버에 절대 돌리지 않는다)
- 공식 문서: https://www.keycloak.org/documentation , 서버 관리: https://www.keycloak.org/docs/latest/server_admin/ , 설정 가이드: https://www.keycloak.org/guides#server , Admin REST API: https://www.keycloak.org/docs-api/latest/rest-api/ , python-keycloak: https://python-keycloak.readthedocs.io/

## 목차

네 묶음으로 간다. **모델** (00~02: 환경/구성 요소, realm·사용자·그룹·프로필, 클라이언트·스코프·매퍼) → **프로토콜** (03~05: OIDC/OAuth2 플로우, 토큰 해부·검증, 세션·로그아웃) → **인가와 연합** (06~10: 역할, 인증 플로우·MFA, identity brokering, LDAP 연합, Authorization Services) → **운영과 연계** (11~15: Admin API·이벤트·관리 권한, FastAPI 앱, 데이터 플랫폼(Grafana/Kafka), 프로덕션 모드·클러스터, 고급 프로토콜·Organizations·비교).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경과 구성 요소](notes/00-setup.md) | docker dev 모드 + PostgreSQL, 임시 bootstrap admin, master realm, discovery 문서(`iss` 는 요청 Host), Admin REST API(python-keycloak/kcadm), 관리 포트 health/metrics, DB 스키마(세션도 DB), dev vs prod 기동 조건, feature 목록 | 운영 모드는 왜 hostname 없이 안 뜨나? | ✅ |
| 01 | [Realm, 사용자, 그룹, 사용자 프로필](notes/01-realm-users-groups.md) | realm 설정 모델(수명/이벤트/로그인 옵션), 사용자 CRUD·자격 증명·임시 비밀번호→required action, 선언적 User Profile(허용 속성/검증/권한), 비밀번호 정책, 그룹 계층·속성, brute force lockout, 검색/페이지네이션, realm export/import | 사용자 속성은 아무 키나 넣을 수 있나? | ✅ |
| 02 | [클라이언트, 클라이언트 스코프, 프로토콜 매퍼](notes/02-clients-scopes-mappers.md) | public/confidential/bearer-only, 클라이언트 인증(secret·signed JWT), redirect URI/web origins, 기본/선택 스코프, 매퍼(속성→클레임, audience, hardcoded), service account(client credentials), consent, full scope, 동적 클라이언트 등록 | access token 의 `aud` 는 왜 `account` 인가? | ✅ |
| 03 | [OIDC/OAuth2 플로우](notes/03-oidc-flows.md) | authorization code + PKCE(로그인 폼을 requests 로), direct grant(ROPC), client credentials, refresh, device authorization grant, 토큰 응답 구조, state/nonce, 오류 응답, prompt/max_age/login_hint, response_mode, implicit 비권장 | 공개 클라이언트의 code 를 가로채면 토큰을 받을 수 있나? | ✅ |
| 04 | [토큰 해부와 검증](notes/04-tokens.md) | JWT 헤더/클레임(iss/aud/azp/sub/sid/typ/scope/exp), JWKS 로 서명 검증(PyJWT), 키 로테이션(kid, 옛 키 토큰), 알고리즘 변경(ES256/HS256), introspection(confidential 만), revocation, 수명(realm/client override), lightweight access token, offline token, refresh 재사용 감지, not-before | 로그아웃하면 access token 은 즉시 무효가 되나? | ✅ |
| 05 | [세션과 로그아웃](notes/05-sessions-logout.md) | SSO 세션 idle/max, 클라이언트 세션, offline 세션, Admin API 세션 조회/강제 종료, RP-initiated logout(end_session), back-channel logout(logout_token 수신), front-channel, `sid`, remember me, 사용자당 세션 수 제한, 지속 세션(재시작 뒤 유지) | Keycloak 을 재시작하면 로그인 세션이 날아가나? | ✅ |
| 06 | [역할과 권한 매핑](notes/06-roles.md) | realm/client/composite role, 그룹 role mapping, default roles, 토큰의 realm_access/resource_access, full scope off + scope mapping, 역할 속성, 역할 기반 가드(FastAPI dependency), impersonation, 역할 vs 그룹 vs 속성 선택 | composite role 을 지우면 하위 역할 매핑도 사라지나? | ✅ |
| 07 | [인증 플로우와 MFA](notes/07-auth-flows-mfa.md) | browser flow 복제·실행 단계(REQUIRED/ALTERNATIVE/CONDITIONAL), TOTP(pyotp)·required action, Conditional OTP(역할별), recovery codes, step-up(acr/loa), passkeys 소개, brute force(일시/영구 lockout), 로그인 실패 이벤트 | ALTERNATIVE 단계 둘이면 둘 다 통과해야 하나? | ✅ |
| 08 | [Identity brokering](notes/08-identity-brokering.md) | 두 realm(learn-idp 가 외부 OIDC IdP), first broker login flow(계정 생성/연결), IdP mapper(클레임→속성/역할), kc_idp_hint, federated identity 조회, 외부 토큰 저장·조회, SAML/소셜 설정 모델 | 브로커 로그인 사용자의 비밀번호는 어디 있나? | ✅ |
| 09 | [User Federation: LDAP](notes/09-ldap-federation.md) | OpenLDAP docker, LDAP provider(edit mode READ_ONLY/WRITABLE/UNSYNCED), import 여부, 동기화(full/changed), 매퍼(attribute/group/role), LDAP 비밀번호 로그인, Keycloak 수정의 LDAP 반영, LDAP 다운 때 동작, 캐시 | import 를 끄면 사용자는 Keycloak DB 에 없나? | ✅ |
| 10 | [Authorization Services](notes/10-authorization-services.md) | resource server, resource/scope/policy(role/user/group/time/aggregate/client)/permission, decision strategy, RPT(uma-ticket grant), response_mode decision/permissions, 권한 평가 API, UMA permission ticket, PEP 패턴 | 역할 정책 하나로 리소스별 권한을 어떻게 나누나? | ✅ |
| 11 | [Admin REST API, 이벤트, 관리 권한](notes/11-admin-api-events.md) | python-keycloak/kcadm/raw REST, 로그인·관리자 이벤트(저장/만료/리스너), realm partial export/import, 관리자 세분화 권한(admin-permissions v2), realm-management 역할(manage-users 등), service account 로 Admin API, SCIM API 소개 | manage-users 역할만 있으면 비밀번호도 바꿀 수 있나? | ✅ |
| 12 | [애플리케이션 연계: FastAPI](notes/12-fastapi-app.md) | Authlib 로 code flow(RP), 세션 쿠키 vs bearer, 리소스 서버 검증(JWKS 캐시·kid 로테이션·aud/azp), 역할 가드, back-channel logout 수신, 토큰 갱신, 서비스 간 호출(client credentials), API gateway 패턴 | 리소스 서버는 매 요청마다 Keycloak 에 물어봐야 하나? | ✅ |
| 13 | [데이터 플랫폼 연계: Grafana, Kafka](notes/13-data-platform.md) | Grafana generic OAuth(역할 매핑 JMESPath, 그룹→org role), Kafka OAUTHBEARER(브로커가 JWKS 로 검증, confluent-kafka OIDC client credentials), MinIO/Trino/Airflow/Superset/Argo CD 설정 모델 정리 | 브로커는 Keycloak 이 죽어도 토큰을 검증할 수 있나? | ✅ |
| 14 | [운영: 프로덕션 모드, 프록시, 클러스터](notes/14-production-cluster.md) | `start` + hostname v2 + http-enabled/proxy-headers, nginx 뒤 X-Forwarded, 2 노드 Infinispan 클러스터(jdbc-ping), 세션 공유(한 노드 로그인→다른 노드 introspect), 노드 kill, 지속 세션, 캐시, 메트릭/이벤트 메트릭, 로깅, DB 마이그레이션/백업, 롤링 업데이트 | 노드가 죽으면 그 노드가 만든 세션은? | ✅ |
| 15 | [고급 프로토콜, Organizations, 비교](notes/15-advanced-comparison.md) | 표준 token exchange v2(audience 축소), 클라이언트 정책/프로필(PKCE 강제·FAPI), PAR, DPoP, CIBA 언급, Organizations(멀티 테넌트·도메인·초대), Workflows, Auth0/Dex/Authentik/Ory/Cognito 비교와 선택 기준 | token exchange 로 받은 토큰의 aud/azp 는? | ✅ |

## 노트

| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경과 구성 요소](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [Realm, 사용자, 그룹, 사용자 프로필](notes/01-realm-users-groups.md) | [test_01_realm_users_groups.py](tests/test_01_realm_users_groups.py) |
| 02 | [클라이언트, 클라이언트 스코프, 프로토콜 매퍼](notes/02-clients-scopes-mappers.md) | [test_02_clients_scopes_mappers.py](tests/test_02_clients_scopes_mappers.py) |
| 03 | [OIDC/OAuth2 플로우](notes/03-oidc-flows.md) | [test_03_oidc_flows.py](tests/test_03_oidc_flows.py) |
| 04 | [토큰 해부와 검증](notes/04-tokens.md) | [test_04_tokens.py](tests/test_04_tokens.py) |
| 05 | [세션과 로그아웃](notes/05-sessions-logout.md) | [test_05_sessions_logout.py](tests/test_05_sessions_logout.py) |
| 06 | [역할과 권한 매핑](notes/06-roles.md) | [test_06_roles.py](tests/test_06_roles.py) |
| 07 | [인증 플로우와 MFA](notes/07-auth-flows-mfa.md) | [test_07_auth_flows_mfa.py](tests/test_07_auth_flows_mfa.py) |
| 08 | [Identity brokering](notes/08-identity-brokering.md) | [test_08_identity_brokering.py](tests/test_08_identity_brokering.py) |
| 09 | [User Federation: LDAP](notes/09-ldap-federation.md) | [test_09_ldap_federation.py](tests/test_09_ldap_federation.py) |
| 10 | [Authorization Services](notes/10-authorization-services.md) | [test_10_authorization_services.py](tests/test_10_authorization_services.py) |
| 11 | [Admin REST API, 이벤트, 관리 권한](notes/11-admin-api-events.md) | [test_11_admin_api_events.py](tests/test_11_admin_api_events.py) |
| 12 | [애플리케이션 연계: FastAPI](notes/12-fastapi-app.md) | [test_12_fastapi_app.py](tests/test_12_fastapi_app.py) |
| 13 | [데이터 플랫폼 연계: Grafana, Kafka](notes/13-data-platform.md) | [test_13_data_platform.py](tests/test_13_data_platform.py) |
| 14 | [운영: 프로덕션 모드, 프록시, 클러스터](notes/14-production-cluster.md) | [test_14_production_cluster.py](tests/test_14_production_cluster.py) |
| 15 | [고급 프로토콜, Organizations, 비교](notes/15-advanced-comparison.md) | [test_15_advanced_comparison.py](tests/test_15_advanced_comparison.py) |
