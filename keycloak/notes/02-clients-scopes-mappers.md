# 02. 클라이언트, 클라이언트 스코프, 프로토콜 매퍼

**한 줄 요약**: 토큰에 무엇이 들어가는지는 **클라이언트에 붙은 클라이언트 스코프의 매퍼** 가 정한다. 사용자 access token 의 `aud` 가 `account` 인 이유는 `roles` 스코프의 *audience resolve* 매퍼가 "사용자가 역할을 가진 클라이언트"(기본 역할 → `account` 클라이언트) 를 audience 로 넣기 때문이고, 요청한 클라이언트 자신은 `azp` 에만 있다. 내 API 를 `aud` 에 넣으려면 **audience 매퍼** 를 붙인다. 클라이언트 인증(secret / signed JWT), public/confidential/bearer-only, redirect URI·web origins, consent, 동적 등록은 전부 클라이언트 representation 의 필드다.

## 핵심 개념

### 클라이언트 종류와 기본값
- `publicClient=false`(confidential, secret 필요) / `true`(SPA·네이티브, secret 없음 — 보내도 **무시**) / `bearerOnly=true`(토큰을 받기만 하는 API: token endpoint 에서 어떤 grant 도 400 `Bearer-only not allowed`. 새 관리 콘솔엔 없고 API 로만 만든다).
- 새 클라이언트 기본: `standardFlowEnabled`(code), `directAccessGrantsEnabled`(ROPC, 콘솔 기본은 off), `implicitFlowEnabled=false`, `serviceAccountsEnabled=false`, `consentRequired=false`, `fullScopeAllowed=true`, `clientAuthenticatorType=client-secret`, 속성 `backchannel.logout.session.required=true`, `client.secret.creation.time`.
- master 가 아닌 realm 에서 만든 클라이언트는 realm 안에만 존재한다. 다른 realm 의 토큰은 `iss` 가 다르다.

### 클라이언트 인증
- secret: 틀리거나 없으면 **401** `unauthorized_client` "Invalid client or Invalid client credentials". `POST /clients/{id}/client-secret` 로 재생성하면 **옛 secret 은 즉시 무효**(회전 유예는 client policy 의 secret rotation 으로). 되돌리려면 `update_client({"secret": ...})`.
- signed JWT(`client-jwt`, RFC 7523): 클라이언트에 공개키를 `jwks.url` 또는 속성 `use.jwks.string=true` + `jwks.string={"keys":[...]}` 로 등록하고, 요청에 `client_assertion_type=urn:ietf:params:oauth:client-assertion-type:jwt-bearer` + `client_assertion=<iss=sub=clientId, aud=token endpoint 또는 issuer URL, jti, exp>`. **같은 jti 는 `Token reuse detected`**, 다른 aud 는 `Invalid token audience`, aud 배열은 `Multiple audiences not allowed`, secret 을 보내면 `Parameter client_assertion_type is missing`. jti 캐시는 realm 을 넘어 전역이다.
- 그 밖에 `client-secret-jwt`(HS256), `client-x509`(mTLS).

### Service account (client credentials)
- `serviceAccountsEnabled=true` 면 `service-account-<clientId>` 사용자가 생기고 `grant_type=client_credentials` 토큰의 `sub` 가 그 사용자다. 응답엔 **ID token 도 refresh token 도 없다**(`scope` 는 `profile email`). 클레임 `client_id`, `clientHost`, `clientAddress`. 이 사용자도 기본 역할을 받으므로 `aud=account`. public 클라이언트는 `Public client not allowed to retrieve service account`.

### 클라이언트 스코프
- realm 의 스코프 풀(`profile`, `email`, `roles`, `web-origins`, `acr`, `basic`, `address`, `phone`, `offline_access`, `microprofile-jwt`, `organization`, `service_account`, `kc-admin-api`, SAML 용 `role_list`/`AuthnContextClassRef`/`saml_organization`) 에서 클라이언트마다 **default**(항상 적용) 와 **optional**(`scope=` 파라미터로 요청할 때만) 로 붙인다. realm 의 "default default/optional" 목록이 새 클라이언트에 복사된다.
- `scope=` 에 **할당되지 않은** 스코프나 없는 스코프를 넣으면 400 `invalid_scope` "Invalid scopes: openid phone" (무시가 아니다). `openid` 를 빼면 OAuth2 만: ID token 없음.
- 응답/토큰의 `scope` 클레임엔 `include.in.token.scope=true` 인 스코프만 보인다(`profile`, `email`, `phone`… ; `roles`, `web-origins`, `acr`, `basic` 은 숨김). **순서는 불안정** 하니 집합으로 비교한다.
- `roles` 스코프의 매퍼: `realm roles`(→`realm_access.roles`), `client roles`(→`resource_access.<client>.roles`), `audience resolve`(→ 역할이 있는 클라이언트를 `aud` 에). `fullScopeAllowed=false` 로 바꾸면 **scope mapping 에 든 역할만** 토큰에 들어가고, 아무 매핑이 없으면 `realm_access`/`resource_access`/`aud` 가 모두 빠진다.

### 프로토콜 매퍼
- 스코프(또는 클라이언트 전용 매퍼) 에 붙고 `access.token.claim` / `id.token.claim` / `userinfo.token.claim` / `introspection.token.claim` 스위치로 **어느 토큰에 넣을지** 를 따로 정한다. 종류: `oidc-usermodel-attribute-mapper`(사용자 속성 → 클레임, `multivalued`, `jsonType.label`), `oidc-hardcoded-claim-mapper`, `oidc-audience-mapper`(`included.client.audience` 또는 `included.custom.audience`), `oidc-usermodel-property-mapper`, `oidc-group-membership-mapper`, `oidc-usersessionmodel-note-mapper`, script(SCRIPTS feature) …
- `claim.name` 의 점(`org.teams`) 은 중첩 JSON 이 된다. 사용자 속성이 User Profile 에 선언돼 있어야(또는 unmanaged 허용) 값이 있다 — 01장.
- audience 매퍼에 적은 clientId 가 realm 에 없으면 **오류 없이 빠진다**. `aud` 는 하나면 문자열, 여럿이면 배열.
- ID token 의 `aud` 는 항상 클라이언트 자신. userinfo 는 access token 으로 호출하며 `userinfo.token.claim=true` 인 매퍼만 반영된다.

### redirect URI 와 web origins
- authorization endpoint 에 등록 안 된 `redirect_uri` 를 주면 **리다이렉트하지 않고** 400 오류 페이지 "Invalid parameter: redirect_uri"(오픈 리다이렉트 방지). 와일드카드 `http://host/cb/*` 는 경로 끝에만.
- `webOrigins`: 브라우저 CORS. `+` 는 "redirect URI 들의 origin", `*` 는 전부. 허용되지 않은 `Origin` 헤더로 token endpoint 를 부르면 **403 `{"error":"Invalid origin"}`** (헤더만 빠지는 게 아니라 거부). 허용되면 `Access-Control-Allow-Origin` 과 access token 의 `allowed-origins` 클레임(`web-origins` 스코프).

### Consent
- `consentRequired=true`: direct grant 는 400 `Client requires user consent`. 브라우저 로그인 뒤 "Grant Access to <client>" 페이지에 `consent.screen.text` 가 있는 스코프(User profile / User roles / Email address …) 가 나열되고 hidden `session_code` + `accept`/`cancel` 버튼을 POST 한다. cancel 은 `error=access_denied` 로 리다이렉트.
- 동의는 사용자별로 저장돼(`GET /users/{id}/consents`, `grantedClientScopes`) 다른 세션에서도 다시 묻지 않는다. **`DELETE /users/{id}/consents/{clientId}` 는 동의와 함께 그 클라이언트의 세션/오프라인 토큰도 끊어서** 이전 세션의 code 교환이 `User session not found` 가 된다.

### 동적 클라이언트 등록 (RFC 7591)
- `POST /realms/{realm}/clients-registrations/openid-connect`. 익명 요청은 **403** `Policy 'Trusted Hosts' rejected request`(anonymous 정책: Trusted Hosts, Consent Required, Full Scope Disabled, Max Clients Limit, Allowed Client Scopes/Protocol Mapper Types …). 관리자가 `POST /admin/realms/{realm}/clients-initial-access {count, expiration}` 로 만든 **initial access token**(`typ=InitialAccessToken`, 남은 횟수 `remainingCount`) 을 Bearer 로 주면 201 과 함께 `client_id`(UUID), `client_secret`, `registration_access_token`, `registration_client_uri` 가 온다. 그 뒤 조회/수정은 **registration access token 으로만**(initial 로는 401) 하고 매 응답마다 새 RAT 가 온다.
- python-keycloak 7.1 의 `create_initial_access_token()` 은 200 을 기대해 201 을 예외로 던진다 → raw REST 로.

## 헷갈렸던 점 / 함정
- Keycloak 26 은 HTTP 여도 쿠키를 `Secure; SameSite=None` 으로 내린다(브라우저는 localhost 를 secure context 로 봄). `requests` 는 요청마다 기본 정책 cookiejar 로 병합해 Secure 쿠키를 http:// 에 안 보내므로 "Restart login cookie not found" 가 난다. `conftest.BrowserSession` 이 받은 쿠키의 secure 플래그를 지운다.
- consent 폼의 action 은 상대 경로고 hidden `session_code` 가 있다 (`conftest.hidden_fields`).
- 스코프 문자열/역할 배열/매퍼 목록의 순서는 호출마다 바뀐다.
- `webOrigins: ["+"]` 를 "모든 origin" 으로 알고 다른 호스트의 SPA 에서 부르면 403.

## 오해 → 실제
- 오해: 할당 안 된 optional 스코프를 요청하면 무시된다 → 실제: 400 `invalid_scope`.
- 오해: consent 는 브라우저 플로우에만 영향 준다 → 실제: direct grant 도 `Client requires user consent` 로 막힌다.
- 오해: bearer-only 거부는 401 → 실제: 400 `invalid_client`.
- 오해: `webOrigins: ["+"]` 면 어떤 Origin 이든 CORS 헤더만 안 줄 뿐 응답은 된다 → 실제: 403 `Invalid origin`.
- 오해: audience 매퍼의 clientId 가 없으면 오류 → 실제: 조용히 빠진다 (`aud` 는 그대로 `account`).

## 대응 테스트
- [tests/test_02_clients_scopes_mappers.py](../tests/test_02_clients_scopes_mappers.py)

## 참고
- https://www.keycloak.org/docs/latest/server_admin/#_oidc_clients (클라이언트 설정, 인증 방식, consent)
- https://www.keycloak.org/docs/latest/server_admin/#_client_scopes , `#_protocol-mappers`, `#_audience` (audience resolve/매퍼)
- https://www.keycloak.org/docs/latest/server_admin/#_service_accounts
- https://www.keycloak.org/docs/latest/securing_apps/#_client_registration (동적 등록, initial/registration access token, 정책)
- https://www.keycloak.org/docs/latest/server_admin/#_client_authentication (signed JWT)
- https://www.keycloak.org/docs-api/latest/rest-api/#_clients , `#_client_scopes`, `#_protocol_mappers`, `#_scope_mappings`
