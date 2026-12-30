# 15. 고급 프로토콜, Organizations, 비교

**한 줄 요약**: 26.8 은 표준 token exchange v2·PAR·DPoP·CIBA·Organizations·Workflows 가 모두 기본으로 켜져 있다(`TOKEN_EXCHANGE`(v1) 만 preview). token exchange 로 받은 토큰은 **aud 가 요청한 audience, azp 는 요청한 클라이언트**, sub/sid 는 원래 사용자 그대로이고 `act` 같은 위임 체인은 없다. 클라이언트 정책은 "프로필(executor 묶음) × 조건" 으로 PKCE/FAPI 를 강제하고, PAR 은 파라미터를 미리 밀어 넣은 1회용 request_uri, DPoP 는 토큰을 클라이언트 키에 묶는다. Organizations 는 realm 안의 멀티테넌트 단위(도메인·멤버·IdP·`organization` 클레임) 다.

## 핵심 개념
- **표준 token exchange v2**: 요청 클라이언트에 `standard.token.exchange.enabled=true`. `grant_type=…token-exchange`, `subject_token`(access token 만, refresh 는 "supports access tokens only"), `audience`(subject token 의 aud 에 있는 클라이언트만, 아니면 "Requested audience not available"), `scope` 로 축소(openid 가 빠진다). 응답 `issued_token_type=access_token`, refresh token 없음(`requested_token_type=refresh_token` 은 unsupported). audience 를 안 주면 aud 그대로. 대상 클라이언트는 자기 aud 토큰을 introspect 할 수 있다.
- **클라이언트 정책/프로필**: `client-policies/profiles` PUT(`pkce-enforcer` + `auto-configure`), `client-policies/policies` PUT(조건 `client-access-type: public` → 프로필). public 클라이언트를 만들면 `pkce.code.challenge.method=S256` 이 자동으로 박히고, code_challenge 없는 auth 요청은 redirect 로 `Missing parameter: code_challenge_method`, plain 은 "not matching the configured one". 전역 프로필 `fapi-1-baseline/advanced`, `fapi-2-*`, `oauth-2-1-for-public/confidential-client`, `fapi-ciba`, `saml-security-profile`.
- **PAR**: `…/ext/par/request` 에 클라이언트 인증 + auth 파라미터 POST → 201 `request_uri`(urn:ietf:params:oauth:request_uri:…, 60초). redirect_uri 검증은 push 시점(400), 인증 없으면 401. auth 요청은 `client_id`+`request_uri` 만 → 302 login-actions. 로그인 뒤 재사용·다른 클라이언트 사용은 400 "Invalid Request". `require.pushed.authorization.requests=true` 면 일반 요청은 `Pushed Authorization Request is only allowed.`
- **DPoP**: 클라이언트 `dpop.bound.access.tokens=true`. 증명 JWT(헤더 typ `dpop+jwt` + `jwk`, 클레임 jti/htm/htu/iat, 리소스 호출엔 `ath`=sha256(access token)) 를 `DPoP` 헤더로. 없으면 `DPoP proof is missing`. 토큰은 `token_type=DPoP`, `typ=DPoP`, `cnf.jkt`=JWK thumbprint(RFC 7638). userinfo 는 `Authorization: DPoP …` + 증명 필요(Bearer/증명 없음/다른 키/ath 없음 모두 401). introspection 에 `cnf.jkt`, `token_type: DPoP`. public 클라이언트의 refresh 도 같은 키 증명.
- **CIBA/Device**: discovery `backchannel_authentication_endpoint`, delivery `poll/ping`. 클라이언트 `oidc.ciba.grant.enabled` 가 없으면 401 "Client not allowed OIDC CIBA Grant", 켜도 인증 채널(외부 인증 장치 HTTP) 이 없으면 503 "Failed to send authentication request". Workflows(26.5+) 는 `admin/realms/{r}/workflows` 로 이벤트 기반 자동화.
- **Organizations**: `organizationsEnabled` → 로그인이 identity-first(username 폼 → password 폼). `organizations` POST(name/alias/domains/attributes), `members` POST(본문 = user id, UNMANAGED), `members/{uid}/organizations`, `invite-user`(SMTP 없으면 500). 스코프 `organization`(및 `organization:<alias>`, `organization:*`, 없는 alias 는 invalid_scope) → access/ID 토큰 `organization: ["acme"]`, 멤버 제거 뒤 사라진다. IdP 는 https 만, 조직에 링크(`organizationLinks: autoMembership/membershipType`, PUT 으로 MANAGED), **도메인 리다이렉트는 조직 도메인의 `identityProviderAlias` + `autoRedirect`** (IdP 는 먼저 링크돼 있어야; 옛 IdP 설정 `kc.org.domain`/`redirect.mode.email-matches` 는 PUT 하면 config 에서 사라진다) → 모르는 `@acme.com` 입력 시 303 `/broker/acme-idp/login?…&login_hint=`. 다른 도메인은 로컬 비밀번호 단계.

## 비교와 선택 기준 (문서 기준)
| | Keycloak | Auth0 | Dex | Authentik | Ory(Kratos/Hydra) | Cognito |
|---|---|---|---|---|---|---|
| 형태 | 자체 호스팅, 올인원(IdP+브로커+UMA+LDAP) | SaaS | 경량 OIDC 브로커(사용자 저장 없음) | 자체 호스팅 올인원, 프록시 아웃포스트 | 모듈형(ID/OAuth2 분리) | AWS SaaS |
| 강점 | 기능 폭, 표준 범위(FAPI/DPoP/PAR/CIBA), 무료 | 운영 부담 없음, 확장 Actions | k8s/CI 연동 단순 | UI 쉬움, 앱 프록시 | API 우선, 커스터마이즈 | AWS 통합 |
| 약점 | 운영/업그레이드, UI 커스텀 난이도 | 비용, 락인 | 사용자 관리 없음 | 생태계 작음 | 조립 필요 | 기능 제약, 커스텀 UI 약함 |
선택 기준: 사용자 저장/LDAP/브로커/권한까지 한 곳에 두고 자체 호스팅이면 Keycloak, 운영을 사지 않을 거면 Auth0/Cognito, k8s 도구에 OIDC 만 붙이면 Dex.

## 헷갈렸던 점 / 함정
- 조직 IdP 의 도메인 매핑은 IdP config 가 아니라 도메인 표현의 `identityProviderAlias`. 존재하지 않는 alias 는 "does not exist in realm", 링크 안 된 IdP 는 "not associated with organization".
- token exchange 의 scope 문자열 순서는 고정이 아니다(set 비교). ID token 이 필요하면 직접 grant 에 `scope=openid`.
- DPoP 묶인 토큰은 introspection 할 때도 aud 조건(04장) 이 그대로다.

## 오해 → 실제
- 오해: token exchange 결과에 위임 체인(`act`) 이 들어간다 → 실제: 없다. azp 만 요청 클라이언트.
- 오해: 조직 리다이렉트는 IdP 의 `kc.org.broker.redirect.mode.email-matches` 설정 → 실제: 26.8 은 도메인의 `autoRedirect`+`identityProviderAlias`, 응답은 302 가 아니라 303.
- 오해: PAR request_uri 는 auth 요청 한 번에 소비된다 → 실제: 로그인 완료 뒤 재사용 시 거부(그 전엔 같은 request_uri 로 다시 login-actions 로 간다).

## 대응 테스트
- [tests/test_15_advanced_comparison.py](../tests/test_15_advanced_comparison.py)

## 참고
- https://www.keycloak.org/securing-apps/token-exchange (표준 token exchange)
- https://www.keycloak.org/server/features, https://www.keycloak.org/docs/latest/server_admin/#_client_policies
- https://www.keycloak.org/docs/latest/server_admin/#_managing_organizations (Organizations)
- https://datatracker.ietf.org/doc/html/rfc9126 (PAR), https://datatracker.ietf.org/doc/html/rfc9449 (DPoP), https://openid.net/specs/openid-client-initiated-backchannel-authentication-core-1_0.html (CIBA)
