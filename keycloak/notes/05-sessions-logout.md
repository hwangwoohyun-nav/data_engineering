# 05. 세션과 로그아웃

**한 줄 요약**: 로그인하면 사용자당 **SSO 세션 하나**(`sid`, 쿠키 `KEYCLOAK_IDENTITY`) 가 생기고 그 아래에 클라이언트마다 **클라이언트 세션**이 붙는다. refresh token 의 수명은 사실상 이 세션의 idle/max 다. 로그아웃은 세션을 지우는 일이고, 세션을 지운 사실을 앱에 알리는 통로가 back-channel(서버→서버 `logout_token`)/front-channel(브라우저 iframe) 이다. Keycloak 26 은 세션을 DB 에 저장하므로 **재시작해도 로그인은 유지된다**.

## 핵심 개념

### 세션 모델
- 브라우저 로그인 → 쿠키 `AUTH_SESSION_ID`(인증 진행), `KEYCLOAK_IDENTITY`(SSO 세션 토큰), `KEYCLOAK_SESSION`, `KC_AUTH_SESSION_HASH`. 같은 브라우저로 다른 클라이언트에 가면 폼 없이 code 가 나오고 **`sid`/`session_state` 가 같다**.
- Admin: `GET /users/{id}/sessions`(online, `clients` 맵, `rememberMe`), `GET /clients/{id}/user-sessions`, `GET /client-session-stats`(클라이언트별 active/offline 수), `DELETE /sessions/{sid}`(세션 하나), `POST /users/{id}/logout`(전부, offline 포함), offline 은 `GET /users/{id}/offline-sessions/{clientUuid}` 로 따로.
- 세션을 지우면 그 세션의 모든 클라이언트 refresh token 이 `Session not active`, 브라우저는 다시 로그인 폼.

### 수명
| 설정 | 기본 | 의미 |
|---|---|---|
| `ssoSessionIdleTimeout` | 1800 | 마지막 활동(refresh 등) 뒤 이 시간 지나면 세션 만료 = `refresh_expires_in` |
| `ssoSessionMaxLifespan` | 36000 | 로그인 뒤 절대 수명. access token `expires_in` 도 여기에 잘린다 |
| `ssoSessionIdleTimeoutRememberMe`/`…MaxLifespanRememberMe` | 0(=위 값) | remember me 세션의 값 |
| `clientSessionIdleTimeout`/`MaxLifespan` | 0 | 클라이언트 세션 전용 수명(realm 공통) |
| 클라이언트 `client.session.idle.timeout` | – | 그 클라이언트 세션만. 만료되면 `Token is not active` 이고 **SSO 세션과 다른 클라이언트는 산다** |
| `offlineSessionIdleTimeout` | 30일 | offline 세션 |

### 로그아웃 방식
1. **RP-initiated**(`end_session_endpoint`, OIDC RP-Initiated Logout 1.0)
   - `GET ?id_token_hint=<ID token>&post_logout_redirect_uri=<등록된 URI>&state=` → 302 로 돌아간다. URI 는 클라이언트 속성 `post.logout.redirect.uris`(`+` 면 redirect URIs 와 같게) 에 있어야 하고, 없으면 400 "Invalid redirect uri" + `LOGOUT_ERROR invalid_redirect_uri`.
   - 파라미터 없이 GET → "Do you want to log out?" 확인 페이지(hidden `session_code`, 버튼 `confirmLogout`) → "You are logged out".
   - `POST {client_id, client_secret, refresh_token}` → 204 (브라우저 없이 세션 종료; `LOGOUT` 이벤트).
2. **back-channel**(클라이언트 속성 `backchannel.logout.url`): Keycloak 이 그 URL 로 `logout_token` 을 form POST 한다. 헤더 `typ=logout+jwt`, 클레임 `iss, aud=<client>, sub, sid, jti, iat, exp(+120s), typ=Logout, events={"http://schemas.openid.net/event/backchannel-logout":{}}`, `nonce` 없음. RP 로그아웃·Admin logout·세션 삭제 모두 호출한다. **수신기가 죽어 있어도 로그아웃은 204** (서버 로그에 "Some clients have not been logged out" 경고만).
3. **front-channel**(`frontchannelLogout=true` + `frontchannel.logout.url`): RP 로그아웃 응답이 302 가 아니라 **200 페이지**가 되고 안에 `<iframe src="<url>?sid=…&iss=…">` 가 들어 있다(브라우저가 각 앱의 로그아웃 URL 을 로드). 이 페이지가 나온 시점에 Keycloak 세션은 이미 없다.

### Remember me
- realm `rememberMe=true` → 로그인 폼에 `rememberMe` 체크박스. 켜고 로그인하면 세션 `rememberMe=true`, `refresh_expires_in` 이 `ssoSessionIdleTimeoutRememberMe`, `KEYCLOAK_IDENTITY` 가 세션 쿠키가 아니라 만료 시각이 있는 쿠키가 된다. 추가로 `KEYCLOAK_REMEMBER_ME="username:alice"`(1년) 로 다음 로그인 폼에 username 을 채운다.

### 사용자당 세션 수 제한
- 인증 플로우 실행기 **User session count limiter**(`user-session-limits`): browser 플로우를 복사해 `forms` 서브플로우 끝에 REQUIRED 로 넣고 config `userRealmLimit`/`userClientLimit`(0=무제한)/`behavior`("Deny new session" | "Terminate oldest session")/`errorMessage`. Deny 면 로그인 폼에 errorMessage 가 뜨고 이벤트 `LOGIN_ERROR generic_authentication_error`. Terminate 는 초과분을 **모두** 끊는다(2개 있으면 2개).
- **브라우저 플로우의 실행기라서 direct grant 로는 제한이 안 걸린다**(직접 플로우에도 따로 넣어야 한다).

### 지속 세션
- 26 의 `persistent-user-sessions` 기본 on: online 세션도 `offline_user_session`(offline_flag 0)/`offline_client_session` 에 저장되고 캐시는 앞단일 뿐. `docker restart` 뒤에도 사용자 세션·offline 세션이 남고 online/offline refresh 둘 다 200.

## 헷갈렸던 점 / 함정
- python-keycloak 의 플로우 API 는 **(payload, flow_alias) 순서**다(`copy_authentication_flow({"newName": …}, "browser")`). 실행기 config 생성 메서드는 없어서 `POST /authentication/executions/{id}/config` 로 직접. 서브플로우 alias 는 `"<flow> forms"` 같은 displayName 이고, 실행기 requirement 변경은 그 서브플로우 alias 로 PUT 한다.
- 실행기를 top-level 에 REQUIRED 로 넣으면 ALTERNATIVE 들과 섞여 플로우가 깨진다(400 페이지). forms 서브플로우 안에 넣는다.
- 만료됐지만 아직 정리되지 않은 세션이 **세션 수 제한에 집계**된다(Admin 목록엔 안 보임). 제한 실험 전엔 `user_logout` 으로 비운다.
- `host.docker.internal` 은 docker 기본 브리지 게이트웨이(172.17.0.1) 다. compose 네트워크 게이트웨이(172.22.0.1) 에 수신기를 바인딩하면 Connection refused.
- `get_sessions()` 는 online 만, `[0]` 로 집지 말고 `sid` 로 찾는다(이전 테스트가 남긴 세션이 섞인다).

## 오해 → 실제
- 오해: Keycloak 을 재시작하면 로그인 세션이 날아간다 → 실제: 26 은 DB 에 저장(persistent-user-sessions) 하므로 유지된다.
- 오해: 세션 수 제한은 realm 설정이다 → 실제: 인증 플로우의 실행기이고 browser 플로우에만 걸린다(direct grant 는 통과).
- 오해: back-channel 수신기가 실패하면 로그아웃이 실패한다 → 실제: 204, 경고 로그만.
- 오해: front-channel 로그아웃도 302 로 post_logout_redirect_uri 로 간다 → 실제: iframe 이 든 200 페이지(브라우저가 로드한 뒤 이동).

## 대응 테스트
- [tests/test_05_sessions_logout.py](../tests/test_05_sessions_logout.py)

## 참고
- https://www.keycloak.org/docs/latest/server_admin/#_timeouts (세션 타임아웃)
- https://www.keycloak.org/securing-apps/oidc-layers#_logout_endpoint , `#_backchannel_logout`, `#_frontchannel_logout`
- https://openid.net/specs/openid-connect-rpinitiated-1_0.html , https://openid.net/specs/openid-connect-backchannel-1_0.html , https://openid.net/specs/openid-connect-frontchannel-1_0.html
- https://www.keycloak.org/docs/latest/server_admin/#_user_session_limits
- https://www.keycloak.org/docs/latest/server_admin/#_remember-me
- https://www.keycloak.org/server/caching#_persistent_user_sessions
