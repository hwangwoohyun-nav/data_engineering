# 08. Identity brokering

**한 줄 요약**: 브로커링은 Keycloak 이 **다른 IdP 의 OIDC/SAML 클라이언트가 되어** 로그인하고, 그 결과로 자기 realm 에 로컬 사용자를 만들어(또는 연결해) 토큰을 발급하는 것이다. 브로커 사용자에겐 비밀번호가 없다(자격 증명은 IdP 에만, 로컬엔 `federated-identity` 링크만). IdP 가 준 클레임을 로컬 속성/역할로 옮기는 건 IdP 매퍼이고, 첫 로그인 뒤 동기화 여부는 `syncMode`(IMPORT/FORCE) 가 정한다. 같은 서버의 두 realm 으로 전부 실험할 수 있다.

## 핵심 개념

### 구성
- IdP realm: 사용자 `ext.alice`, 브로커가 쓸 confidential 클라이언트(redirect URI `http://…/realms/<broker>/broker/<alias>/endpoint*`). 이름 `broker` 는 모든 realm 에 이미 있는 내장 클라이언트(`read-token` 역할) 라 409.
- 브로커 realm: `POST /identity-provider/instances {alias, providerId: oidc, config: {clientId, clientSecret, authorizationUrl, tokenUrl, jwksUrl/useJwksUrl, validateSignature, issuer, defaultScope, syncMode, …}, trustEmail, storeToken}`. 조회하면 `clientSecret` 은 `**********`.
- 매퍼 종류(`/mapper-types`): `oidc-user-attribute-idp-mapper`(클레임→속성), `oidc-hardcoded-role-idp-mapper`, `oidc-advanced-role-idp-mapper`(클레임 조건→역할), `oidc-advanced-group-idp-mapper`, `oidc-username-idp-mapper`(템플릿), `hardcoded-attribute-idp-mapper` 등.
- 제공자 목록(server info `identityProviders`): `oidc`, `keycloak-oidc`(Keycloak 전용 편의), `saml`, `oauth2`, 소셜(`google`, `github`, `microsoft`, `facebook`, `gitlab`, `linkedin-openid-connect`, …). 소셜은 엔드포인트가 미리 들어간 OIDC/OAuth2 프리셋이다.

### 로그인 흐름 (실험)
1. 앱 → 브로커 `auth` → 로그인 페이지에 `id="social-corp"` 링크(`/broker/corp/login?client_id&tab_id&session_code`). `kc_idp_hint=corp` 를 주면 **폼 없이 303** 으로 바로 그 링크.
2. `/broker/corp/login` → IdP `auth?client_id=<broker client>&redirect_uri=…/broker/corp/endpoint&scope=openid email profile&state&nonce`.
3. IdP 로그인 → `…/broker/corp/endpoint?state=…`(code 포함) → 브로커가 token 엔드포인트 호출·ID token 검증 → `login-actions/first-broker-login` → `broker/after-first-broker-login` → 앱 `redirect_uri?code=`.
4. 첫 로그인은 **first broker login 플로우**: Review Profile(기본 `update.profile.on.first.login=missing`: 빠진 필드가 있을 때만 검토 페이지; `on` 이면 항상 `login-update-profile` 에 IdP 값이 채워져 나온다) → Create User If Unique → (중복이면) Handle Existing Account. 이벤트 `REGISTER`(identity_provider=corp) + `LOGIN`.
- 만들어진 로컬 사용자: `emailVerified=true`(trustEmail), `federationLink` 없음(LDAP 연합과 다르다), `GET /users/{id}/federated-identity` = `[{identityProvider, userId(IdP 쪽 id), userName}]`, `credentials` 비어 있음 → direct grant 는 `Invalid user credentials`.
- 매퍼 없이는 IdP 의 커스텀 클레임(`dept`) 도, `identity_provider` 같은 표시도 토큰에 없다.

### 매퍼와 syncMode
- 매퍼 config `syncMode`: `INHERIT`(IdP 설정 따름)/`IMPORT`(첫 로그인만)/`FORCE`(로그인마다). IdP 의 `syncMode` 기본 IMPORT.
- 실험: dept→속성(INHERIT), hardcoded role `external`, advanced role(`claims=[{key: dept, value: data}]` → `data-reader`, FORCE). 첫 로그인에 속성 `dept=data`, 역할 둘 다. IdP 에서 dept 를 ops 로 바꾸고 다시 로그인하면 **속성은 그대로(IMPORT)**, FORCE 인 advanced 매퍼는 조건이 깨져 `data-reader` 를 **뺀다**. IdP 를 FORCE 로 바꾸면 INHERIT 속성 매퍼도 ops 로 갱신되고 이름 같은 프로필도 IdP 값으로 덮인다.

### 기존 계정 연결
- 같은 이메일의 로컬 사용자가 있으면 `login-idp-link-confirm`("User with email … already exists. How do you want to continue?") → `submitAction=linkAccount` → "Authenticate to link your account with Corp SSO" 로그인 폼(로컬 username/password 로 재인증; 틀리면 "Invalid username or password.") → 기존 사용자로 로그인, 새 사용자는 안 생기고 `FEDERATED_IDENTITY_LINK` 이벤트.
- Admin 으로 직접: `POST /users/{id}/federated-identity/{alias} {userId, userName}` / `DELETE`. 연결돼 있으면 IdP 로그인이 곧바로 그 로컬 사용자다.

### 외부 토큰 저장
- IdP `storeToken=true` 면 IdP 가 준 토큰 응답을 저장하고 `GET /realms/<r>/broker/<alias>/token`(브로커 realm 의 access token 으로) 으로 돌려준다. 단 사용자에게 내장 클라이언트 `broker` 의 `read-token` 역할이 있어야 하고 없으면 403 "Client not authorized to retrieve tokens from identity provider". 응답은 IdP 가 발급한 access/refresh/id token 그대로(`iss` 가 IdP).

### 로그아웃 체인
- IdP config `logoutUrl` 이 있으면 브로커 RP 로그아웃(`id_token_hint`) 이 302 로 IdP 의 logout 엔드포인트(`state`, `id_token_hint`=IdP ID token) 로 가고, IdP 는 `…/broker/<alias>/endpoint/logout_response?state=` 로 돌려보내며, 그 뒤 `post_logout_redirect_uri` 로 간다. 양쪽 세션이 모두 사라진다.

### 그 외
- 모르는 `kc_idp_hint` 는 무시(일반 로그인 폼). IdP `enabled=false` 면 링크가 사라진다.
- SAML(`providerId: saml`) 은 같은 모델에 `singleSignOnServiceUrl`, 서명/암호화 설정이 들어가고 매퍼 이름이 `saml-*` 이다(여기선 OIDC 만 실행).

## 헷갈렸던 점 / 함정
- 컨테이너가 자기 자신을 IdP 로 부르므로 URL 이 둘로 갈린다: 브라우저가 가는 `authorizationUrl` 은 `http://127.0.0.1:18190`, 서버가 부르는 `tokenUrl`/`jwksUrl` 은 `http://localhost:8080`.
- **ID token 의 `iss` 는 token 엔드포인트의 Host 가 아니라 authorization 요청의 Host** 를 따른다(`127.0.0.1:18190`). `issuer` 를 localhost:8080 으로 두면 "Wrong issuer from token".
- userinfo 는 Host 로 issuer 를 검사해서 localhost:8080 호출이 "Invalid token issuer" 로 실패 → `disableUserInfo=true`(클레임은 ID token 에서).
- 양쪽 realm 모두 User Profile 의 unmanaged attribute 를 켜야 `dept` 가 IdP 사용자에 저장되고 브로커에도 들어온다.
- IdP 사용자를 `update_user(attributes=…)` 만으로 바꾸면 email/이름이 지워져 IdP 가 프로필 갱신 페이지를 띄운다(01장 함정) → 전체 표현으로 PUT.
- 브라우저 세션 하나로 여러 사용자를 번갈아 로그인하면 브로커 SSO 쿠키 때문에 이전 사용자로 바로 code 가 나온다 → 사용자마다 새 세션.
- `login-update-profile` 페이지엔 `<!-- template: -->` 주석이 없다.

## 오해 → 실제
- 오해: 브로커 로그인 사용자의 비밀번호가 로컬에 복사된다 → 실제: credentials 비어 있음, IdP 에만 있다.
- 오해: IdP 사용자 속성이 바뀌면 다음 로그인에 반영된다 → 실제: IMPORT 는 첫 로그인만. FORCE 여야 갱신(그리고 프로필 이름까지 덮인다).
- 오해: `/broker/<alias>/token` 은 storeToken 만 켜면 된다 → 실제: `broker.read-token` 역할도 필요(403).
- 오해: userinfo 를 localhost:8080 으로 부르면 된다 → 실제: issuer 불일치로 실패.

## 대응 테스트
- [tests/test_08_identity_brokering.py](../tests/test_08_identity_brokering.py)

## 참고
- https://www.keycloak.org/docs/latest/server_admin/#_identity_broker (개요, 흐름)
- https://www.keycloak.org/docs/latest/server_admin/#_identity_broker_oidc (OIDC IdP 설정)
- https://www.keycloak.org/docs/latest/server_admin/#_identity_broker_first_login (first broker login, 계정 연결)
- https://www.keycloak.org/docs/latest/server_admin/#_mappers (IdP 매퍼, syncMode)
- https://www.keycloak.org/docs/latest/server_admin/#retrieving-external-idp-tokens (외부 토큰, read-token)
- https://www.keycloak.org/docs/latest/server_admin/#_client_suggested_idp (kc_idp_hint)
