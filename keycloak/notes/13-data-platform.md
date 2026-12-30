# 13. 데이터 플랫폼 연계: Grafana, Kafka

**한 줄 요약**: 플랫폼마다 Keycloak 을 보는 방식이 둘로 갈린다. 사람이 로그인하는 도구(Grafana, Superset, Argo CD, MinIO 콘솔) 는 **OIDC code flow 의 RP** 가 되어 userinfo/ID 토큰의 클레임(roles, groups, policy) 을 자기 권한 모델에 매핑하고, 프로토콜 서버(Kafka 브로커, Trino) 는 **리소스 서버** 가 되어 bearer 토큰을 JWKS 로 검증하고 클레임 하나를 principal 로 삼는다. Keycloak 쪽 일은 늘 같다: 클라이언트 하나 + 그 플랫폼이 읽는 클레임을 만드는 매퍼. 브로커는 JWKS 를 캐시하므로 Keycloak 이 멈춰도 **이미 발급된 토큰은 검증** 하지만 새 토큰은 못 받는다.

## 핵심 개념

### realm `learn-platform` (compose 의 grafana/kafka 프로필이 이 이름을 본다)
- 역할 `grafana-admin/editor/viewer`, 그룹 `/analytics`, 사용자 alice(admin, analytics)/bob(viewer)/carol(역할 없음)/dave(editor, analytics).
- 클라이언트: `grafana`(confidential, redirect `http://127.0.0.1:13001/*`, 매퍼 realm roles→`roles`, groups(full path)→`groups`, userinfo 에도 포함), `pipeline`(service account, audience 매퍼 `kafka`), `kafka-cli`(public, direct grant, audience `kafka`), `minio`(user attribute `policy` 매퍼).

### Grafana generic OAuth (`--profile grafana`, :13001)
- `GF_AUTH_GENERIC_OAUTH_*`: auth/token/api(userinfo) URL, scopes `openid profile email`, `USE_PKCE`(S256, state 와 verifier 는 Grafana 쿠키 `oauth_state`/`oauth_code_verifier`), `LOGIN/EMAIL/NAME_ATTRIBUTE_PATH`.
- 역할: `ROLE_ATTRIBUTE_PATH` 는 userinfo(+ID 토큰) 에 대한 JMESPath. `contains(roles[*], 'grafana-admin') && 'GrafanaAdmin' || … && 'Editor' || … && 'Viewer'`. `GrafanaAdmin` + `ALLOW_ASSIGN_GRAFANA_ADMIN=true` 면 서버 admin(`isGrafanaAdmin`) 이 되고 org role 은 Admin.
- `ORG_MAPPING: "/analytics:1:Editor"` 는 `GROUPS_ATTRIBUTE_PATH` 의 그룹을 org role 에 매핑한다. dave(editor 역할 + analytics) → Editor, bob(viewer, 그룹 없음) → Viewer.
- `ROLE_ATTRIBUTE_STRICT=true`: 역할을 못 뽑으면 로그인 거부(`/login` 으로 돌아가고 `login_error` 쿠키, 로그 `role_attribute_strict_violation`). **JMESPath 끝에 `|| 'None'` 을 두면 "None" 이라는 유효한 역할로 로그인된다**, `*:1:Viewer` 같은 와일드카드 org_mapping 도 strict 를 무력화한다.
- 로그아웃: `SIGNOUT_REDIRECT_URL` 에 Keycloak end_session 을 주면 Grafana 가 `id_token_hint` 를 붙여 보내 Keycloak 세션도 끝난다(그 세션만). `USE_REFRESH_TOKEN=true` 는 만료 검사를 캐시하므로 매 요청 refresh 하지 않는다.

### Kafka OAUTHBEARER (`--profile kafka`, :19495, apache/kafka 4.4 KRaft)
- 브로커: 외부 리스너만 `SASL_PLAINTEXT` + `OAUTHBEARER`, `OAuthBearerValidatorCallbackHandler`, `sasl.oauthbearer.jwks.endpoint.url`(10초 refresh), `expected.audience=kafka`, `expected.issuer`, `sub.claim.name=preferred_username`(principal `User:service-account-pipeline`, `User:alice`). `StandardAuthorizer` + `super.users=User:ANONYMOUS`(내부 PLAINTEXT) 로 ACL 을 걸면 principal 이 보인다.
- 클라이언트(confluent-kafka): `sasl.oauthbearer.method=oidc` + `client.id/client.secret/token.endpoint.url` 이면 librdkafka 가 client_credentials 로 토큰을 받고 갱신한다. 사용자 토큰 등 다른 토큰은 `oauth_cb`(토큰, 만료시각 반환) 로.
- 검증 실패는 SASL 단계에서 `{"status":"invalid_token"}`(librdkafka `_AUTHENTICATION` -169, 브로커 로그 `Failed authentication … Could not validate the access token`). aud 에 `kafka` 가 없는 토큰이 그 예. 인증은 됐지만 ACL 이 없으면 `TOPIC_AUTHORIZATION_FAILED`.
- Keycloak `docker pause`: 미리 받은 토큰으로는 produce 가 된다(JWKS 캐시). OIDC 방식 클라이언트는 토큰 엔드포인트가 안 떠 인증을 못 한다 → flush 에 메시지가 남는다.

### 다른 플랫폼이 보는 것 (설정 모델 정리; 클레임은 테스트로 확인)
| 플랫폼 | 방식 | Keycloak 쪽 준비 |
|---|---|---|
| MinIO | OIDC code flow(콘솔) + STS AssumeRoleWithWebIdentity | `policy` 클레임(사용자 속성 매퍼, multivalued) 에 MinIO 정책 이름. unmanaged attribute 를 켜야 속성이 저장된다 |
| Trino | `http-server.authentication.type=oauth2`, `oauth2.issuer`, principal = `preferred_username` 등 `principal-field` | confidential 클라이언트, redirect `https://trino/oauth2/callback`; JWT 인증이면 `http-server.authentication.type=jwt` + JWKS |
| Airflow | FAB `AUTH_OAUTH` + `OAUTH_PROVIDERS`(Authlib), 역할은 `roles` 클레임을 `AUTH_ROLES_MAPPING` 으로 | client roles 매퍼(`roles`), `AUTH_ROLES_SYNC_AT_LOGIN` |
| Superset | FAB 와 같은 모델(`AUTH_OAUTH`, `userinfo` 커스텀 security manager) | `roles`/`email_verified` |
| Argo CD | `oidc.config`(issuer, clientID, requestedScopes `groups`), RBAC `g, <group>, role:admin` | groups 매퍼(full path 끄기) |

## 헷갈렸던 점 / 함정
- **dev 모드의 동적 hostname**: 토큰의 `iss` 는 브라우저가 본 주소(127.0.0.1:18190) 다. Grafana 서버가 내부 주소(keycloak:8080) 로 refresh 하면 `invalid_grant "Invalid token issuer. Expected 'http://keycloak:8080/…'"`. 그래서 Grafana 는 host 네트워크로 띄워 같은 주소를 쓴다(운영은 hostname 고정, 14장).
- apache/kafka 이미지: SASL 리스너가 있으면 `KAFKA_OPTS` 가 필수, 리스너 이름에 `_` 를 쓰면 env→property 변환이 깨진다(`EXTERNAL`), 4.x 는 JWKS URL 을 `-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=` 로 허용해야 하고, 기동 때 JWKS 를 받으므로 realm 이 먼저 있어야 한다(없으면 404 로 기동 실패).
- python-keycloak `update_user` 의 부분 PUT 은 빠진 email/firstName/lastName 을 지운다 → VERIFY_PROFILE 이 걸려 `Account is not fully set up`. 전체 표현을 읽어서 고친다.
- 선언적 user profile 기본은 모르는 속성을 버린다(`unmanagedAttributePolicy: ENABLED`).
- confluent-kafka: `AdminClient` 를 변수에 안 담으면 GC 되어 future 가 영원히 안 끝난다. `flush()` 는 실패한 전달도 "처리됨" 으로 세므로 성공 여부는 `on_delivery` 로 본다. 인증 실패는 `error_cb`.
- Grafana 는 이전 realm 의 sub 로 연결된 사용자가 남아 있으면 `unable to create user: user not found` → 테스트가 Grafana 사용자를 지운다.
- public 클라이언트 토큰의 aud 는 `[kafka, account]`(roles 스코프의 account 클라이언트 역할).

## 오해 → 실제
- 오해: `role_attribute_strict` 면 역할 없는 사용자는 무조건 거부된다 → 실제: JMESPath 가 `'None'` 이라도 돌려주면 "None" 역할로 로그인된다. 와일드카드 org_mapping 도 마찬가지.
- 오해: 브로커는 Keycloak 이 죽으면 인증을 못 한다 → 실제: JWKS 캐시로 기존 토큰은 검증한다. 못 하는 건 토큰 발급.
- 오해: `GrafanaAdmin` 역할은 org role 과 별개라 org 에선 org_mapping 을 따른다 → 실제: alice(GrafanaAdmin, /analytics) 는 org Admin 이다.

## 대응 테스트
- [tests/test_13_data_platform.py](../tests/test_13_data_platform.py)

## 참고
- https://grafana.com/docs/grafana/latest/setup-grafana/configure-security/configure-authentication/generic-oauth/ (Grafana generic OAuth, role/org mapping)
- https://kafka.apache.org/documentation/#security_sasl_oauthbearer (Kafka OAUTHBEARER, `sasl.oauthbearer.*`)
- https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md (`sasl.oauthbearer.method=oidc`)
- https://www.keycloak.org/server/hostname (hostname 과 iss)
- https://www.keycloak.org/docs/latest/server_admin/#user-profile (unmanaged attributes)
- https://min.io/docs/minio/linux/operations/external-iam/configure-openid-external-identity-management.html, https://trino.io/docs/current/security/oauth2.html, https://argo-cd.readthedocs.io/en/stable/operator-manual/user-management/#existing-oidc-provider
