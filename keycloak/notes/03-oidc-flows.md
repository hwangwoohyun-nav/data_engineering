# 03. OIDC/OAuth2 플로우

**한 줄 요약**: 브라우저 앱은 **authorization code + PKCE**, 서버 간은 **client credentials**, 입력 장치가 없는 CLI/TV 는 **device authorization grant**, 비밀번호를 직접 받는 ROPC(direct grant) 는 레거시다. code 는 1회용이고 재사용하면 Keycloak 이 **그 클라이언트 세션을 지워 refresh 까지 막는다**. refresh token 은 기본적으로 돌려써도 되지만(`revokeRefreshToken=false`), 켜면 재사용 감지 시 최신 토큰까지 무효가 된다. 오류는 클라이언트/redirect_uri 가 맞으면 `redirect_uri?error=…&iss=…` 로 돌아오고, 아니면 Keycloak 오류 페이지다.

## 핵심 개념

### Authorization code
- `GET /protocol/openid-connect/auth?client_id&redirect_uri&response_type=code&scope=openid&state[&nonce&code_challenge…]` → 로그인 → `302 redirect_uri?code=…&state=…&iss=…&session_state=…`. `iss`(RFC 9207) 는 mix-up 방지, `session_state` 는 SSO 세션 id(= 토큰의 `sid`).
- `POST /token grant_type=authorization_code&code&redirect_uri&client_id[&client_secret|&code_verifier]`. 응답: `access_token`, `expires_in`(300), `refresh_token`, `refresh_expires_in`(1800 = SSO idle), `id_token`, `token_type`, `scope`, `session_state`, `not-before-policy`.
- **public 클라이언트의 code 는 `client_id` 만으로 교환된다** → code 를 가로채면 토큰을 받는다. 그래서 PKCE: 클라이언트 속성 `pkce.code.challenge.method=S256` 으로 **강제** 하면 `code_challenge` 없는 요청은 `error=invalid_request&error_description=Missing parameter: code_challenge_method`, `plain` 은 "code challenge method is not matching the configured one", verifier 가 틀리면 `PKCE verification failed: Code mismatch` 이고 **그 code 는 소각**(다시 맞는 verifier 로 해도 `Code not valid`).
- code 재사용 → `invalid_grant` "Code not valid". 그리고 Keycloak 은 탈취로 보고 **해당 클라이언트 세션을 제거** 한다: 같은 세션의 refresh 가 `Session doesn't have required client`. SSO 세션(다른 클라이언트) 은 남는다. redirect_uri 가 요청 때와 다르면 "Incorrect redirect_uri".

### Refresh
- `grant_type=refresh_token` 응답은 code 교환과 같은 모양(ID token 포함) 이고 **새 refresh token** 을 준다. 기본(`revokeRefreshToken=false`) 은 옛 refresh token 도 계속 유효(여러 탭/재시도에 관대).
- `revokeRefreshToken=true` + `refreshTokenMaxReuse=0`: 옛 토큰 재사용 → "Maximum allowed refresh token reuse exceeded" 이고 **클라이언트 세션을 지워 최신 토큰도 죽는다**(탈취 감지 시 양쪽 다 끊는 설계). 네트워크 재시도로 중복 요청이 나는 클라이언트는 `refreshTokenMaxReuse` 를 1~2 로.
- refresh token 은 JWT(`typ=Refresh`, `sid`, `azp`, `scope`, `aud_x`, `prov`) 지만 클레임이 거의 없고 서버 세션에 의존한다. 05장(세션)·04장(offline) 에서 이어진다.

### Direct grant (ROPC) / client credentials
- `grant_type=password` 는 `directAccessGrantsEnabled` 가 꺼지면 400 `unauthorized_client` "Client not allowed for direct access grants". 브라우저 플로우가 주는 것(MFA, 브로커, consent, required action) 을 다 건너뛰므로 테스트/레거시 용도.
- `grant_type=client_credentials` 는 `serviceAccountsEnabled` 가 꺼지면 401 `unauthorized_client`. 모르는 grant 는 `unsupported_grant_type`.

### 요청 파라미터의 효과
| 파라미터 | 동작 (실험) |
|---|---|
| `state` | 응답에 그대로 돌아온다(오류 응답에도). CSRF 방지 |
| `nonce` | ID token 의 `nonce` 로 돌아온다. ID token 재사용 방지 |
| `prompt=none` | SSO 쿠키가 있으면 폼 없이 code, 없으면 `redirect_uri?error=login_required&state&iss` (silent refresh 패턴) |
| `prompt=login` | SSO 가 있어도 **재인증 폼**: 사용자는 `kc-attempted-username` 으로 고정되고 비밀번호만 받는다 |
| `max_age=N` | `auth_time + N` 이 지났으면 재인증 폼. `0` 이어도 같은 초 안이면 통과 |
| `login_hint` | 새 세션의 로그인 폼 username 을 미리 채운다 |
| `prompt=consent` | `consentRequired=false` 면 그냥 통과 |
| `response_mode` | `query`(기본) / `fragment`(`R#code=…`) / `form_post`(자동 제출 HTML `<FORM METHOD="POST" ACTION=redirect_uri>` 에 hidden code/iss/state/session_state) |
| `response_type=token`(implicit) | 기본 off: `error=unauthorized_client&error_description=…Implicit flow is disabled…` (fragment 로) |
- ID token 에는 `auth_time` 이 있다(세션의 인증 시각; `max_age` 판단 기준).

### 오류 응답의 두 종류
- 클라이언트와 redirect_uri 가 검증되면 **redirect_uri 로** `error`(`unsupported_response_type`, `invalid_request`, `login_required`, `unauthorized_client`, `access_denied` …) + `error_description` + `state` + `iss`.
- 클라이언트를 모르거나(`Client not found.`) redirect_uri 가 안 맞으면(`Invalid parameter: redirect_uri`) 돌아갈 곳이 없으니 **400 오류 페이지**. 이벤트엔 `LOGIN_ERROR` 가 `client_not_found` / `invalid_request` / `not_allowed` 로 남는다.

### Device authorization grant (RFC 8628)
- 클라이언트 속성 `oauth2.device.authorization.grant.enabled=true`(없으면 "Client is not allowed to initiate OAuth 2.0 Device Authorization Grant"). `POST device_authorization_endpoint {client_id[,secret], scope}` → `device_code`, `user_code`(`XXXX-XXXX`), `verification_uri`(`/realms/<r>/device`, 코드 입력 폼 `device_user_code`), `verification_uri_complete`(`?user_code=`), `expires_in` 600, `interval` 5.
- 기기는 `POST /token grant_type=urn:ietf:params:oauth:grant-type:device_code&device_code` 를 폴링: 승인 전 `authorization_pending`, interval 보다 빨리 부르면 `slow_down`, 모르는 코드는 `Device code not valid`.
- 사용자는 브라우저에서 verification URI → 로그인 → `required-action?execution=OAUTH_GRANT`(**"Grant Access to <client>" 동의 페이지, consentRequired 와 무관하게 항상**) → `/device/status` "Device Login Successful". 그 뒤 폴링이 전체 토큰 응답(ID/refresh 포함, `sid` 있음 = 사용자 세션) 을 주고 device_code 는 소각된다.

## 헷갈렸던 점 / 함정
- 테스트용 공개 클라이언트에 PKCE 를 강제하면 `browser_login` 에 `code_challenge`/`code_challenge_method` 를 꼭 넘겨야 한다. 안 넘기면 로그인 폼이 아니라 바로 302 오류.
- `revokeRefreshToken` 을 켠 뒤 "최신 토큰도 안 된다" 는 버그가 아니라 설계다.
- `max_age=0` 로 "항상 재인증" 을 기대하면 같은 초에 로그인한 세션은 통과한다. 강제는 `prompt=login`.
- device flow 의 폴링 테스트는 `interval`(5초) 을 기다려야 하고, 두 번 연속 부르면 `slow_down` 뒤 다음 응답도 밀린다.

## 오해 → 실제
- 오해: code 재사용은 400 만 나고 세션은 그대로 → 실제: 그 클라이언트 세션이 삭제돼 refresh 까지 `Session doesn't have required client`.
- 오해: `prompt=login` 은 username/password 폼을 다시 보여 준다 → 실제: SSO 세션이 있으면 사용자가 고정된 재인증 폼(비밀번호만).
- 오해: `max_age=0` 은 항상 재인증 → 실제: 같은 초 안이면 통과. 2초 뒤 `max_age=1` 은 재인증.
- 오해: device flow 승인 페이지는 consentRequired 일 때만 → 실제: 항상 "Grant Access" 를 묻는다.

## 대응 테스트
- [tests/test_03_oidc_flows.py](../tests/test_03_oidc_flows.py)

## 참고
- https://www.keycloak.org/securing-apps/oidc-layers (지원 플로우·엔드포인트)
- https://www.keycloak.org/docs/latest/server_admin/#_oidc-auth-flows (authorization code, implicit, direct grant, client credentials, device)
- https://www.keycloak.org/docs/latest/server_admin/#_proof-key-for-code-exchange , `#_refresh-token-revocation` (refresh token 재사용)
- https://datatracker.ietf.org/doc/html/rfc7636 (PKCE), https://datatracker.ietf.org/doc/html/rfc8628 (device), https://datatracker.ietf.org/doc/html/rfc9207 (`iss`)
- https://openid.net/specs/openid-connect-core-1_0.html#AuthRequest (`prompt`, `max_age`, `login_hint`, `nonce`)
