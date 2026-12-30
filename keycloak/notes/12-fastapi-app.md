# 12. 애플리케이션 연계: FastAPI

**한 줄 요약**: 앱은 두 얼굴을 가진다. 브라우저를 상대하는 **RP(relying party)** 는 Authlib 로 code flow 를 돌려 토큰을 서버 세션에 두고 브라우저엔 불투명 쿠키만 준다. API 를 상대하는 **리소스 서버** 는 bearer 토큰을 JWKS 로 **로컬에서** 검증한다(매 요청 Keycloak 에 묻지 않는다; 대신 로그아웃된 토큰도 exp 까지 통과한다). 갱신은 refresh_token, 서비스 간 호출은 client_credentials, 게이트웨이는 쿠키→bearer 릴레이, 세션 종료 통지는 back-channel logout 으로 받는다. 앱 코드는 [app/fastapi_app.py](../app/fastapi_app.py).

## 핵심 개념

### RP (Authlib)
- `oauth.register("keycloak", server_metadata_url=<issuer>/.well-known/openid-configuration, client_id, client_secret, client_kwargs={"scope": "openid profile email"})`.
- `/login` → `authorize_redirect(request, redirect_uri)`: state/nonce 를 만들어 `request.session` 에 저장하고 302. `/callback` → `authorize_access_token(request)`: state 검증 + code 교환 + **id_token 검증(서명·iss·aud·nonce)**, `token["userinfo"]` 에 클레임. 모르는 state 는 `MismatchingStateError`.
- 세션: 토큰은 서버 dict 에, 브라우저엔 `HttpOnly` 쿠키(불투명 id). Starlette `SessionMiddleware` 는 itsdangerous 가 필요해 여기선 dict + `request.scope["session"]` 로 Authlib 가 요구하는 인터페이스만 맞췄다.
- 갱신: `expires_at` 이 10초 안이면 `grant_type=refresh_token` 으로 교체(jti 가 바뀐다). RP 로그아웃: `end_session_endpoint?id_token_hint&post_logout_redirect_uri` 로 보내고 로컬 세션 삭제 → Keycloak 세션(sid) 도 사라지고 다음 로그인은 폼을 다시 탄다.

### 리소스 서버 (PyJWT)
- `PyJWKClient(certs_url, cache_keys=True, lifespan=…, cooldown_duration=…)` + `jwt.decode(token, key, algorithms=["RS256"], audience=API_AUD, issuer=ISSUER, options={"require": [...]})` + `typ == "Bearer"` 검사.
- **JWKS 는 캐시**: 5 요청에 1 조회. 모르는 `kid`(키 회전) 가 오면 한 번 재조회하되 직전 조회로부터 `cooldown_duration`(기본 30초) 안이면 재조회하지 않고 "Unable to find a signing key that matches" → 회전 직후 잠깐 401 이 날 수 있다(새 키는 priority 만 올려 두고 토큰 발급은 뒤에, 또는 cooldown 조정).
- 거부 사례: 헤더 없음 401, 서명 변조 "Signature verification failed", refresh token(HS512) "Unable to find a signing key", audience 매퍼 없는 클라이언트의 토큰/ID token "Audience doesn't match", aud 가 맞아도 `typ` 이 ID/Logout 이면 거부.
- 역할 가드: `realm_access.roles` 에 역할 없으면 403.
- 로그아웃(refresh_token 폐기) 뒤에도 access token 은 exp 까지 200. introspection 은 `active: false` 를 안다 → 즉시 차단이 필요하면 introspection(매 요청 Keycloak 왕복) 이나 짧은 수명 + 짧은 갱신.

### back-channel logout 수신
- 클라이언트 `backchannel.logout.url`, `backchannel.logout.session.required=true`. 관리자 로그아웃·RP 로그아웃 때 Keycloak 이 `logout_token`(헤더 typ `logout+jwt`, **클레임 typ `Logout`**, aud=client, `sid`, `events: {backchannel-logout}`, nonce 없음, 2분) 을 POST. 앱은 서명/aud/typ/events 를 검증하고 sid 가 같은 세션을 지운다. 실패는 400. access/ID token 을 넣어도 aud 나 typ 에서 거부된다.

### 서비스 간 호출과 게이트웨이
- 백엔드 잡은 세션 없이 `client_credentials`(service account) 토큰으로 API 를 부른다(`preferred_username=service-account-<client>`, azp=client). 토큰은 만료 전까지 캐시.
- 게이트웨이/BFF: 브라우저 쿠키 세션의 access token 을 bearer 로 바꿔 내부 API 로 전달(필요하면 먼저 갱신).

## 헷갈렸던 점 / 함정
- `request.form()` 은 python-multipart 가 있어야 한다(없으면 500 → Keycloak 로그 "Logout for client 'web' failed: NoHttpResponseException"). raw body 를 `parse_qs` 로 읽었다.
- 컨테이너가 호스트 앱을 부르므로 앱은 docker 브리지 게이트웨이(172.17.0.1) 에 바인딩하고 Keycloak 엔 `host.docker.internal:<port>` 로 적는다. redirect URI 는 앱의 외부 URL(172.17.0.1) 과 같아야 한다.
- 직접 grant 에 `scope=openid` 를 안 주면 id_token 이 없다.
- PyJWT 2.15 의 `cooldown_duration` 때문에 키 회전 직후 재조회가 막힌다.
- Keycloak 은 로그인마다 새 세션을 만들므로(직접 grant 포함) "세션이 0" 이 아니라 그 sid 가 사라졌는지 본다.

## 오해 → 실제
- 오해: 리소스 서버는 매 요청마다 Keycloak 에 물어본다 → 실제: JWKS 를 한 번 받아 로컬 검증. Keycloak 이 잠시 죽어도 검증은 된다. 대가로 로그아웃/폐기를 모른다.
- 오해: 모르는 kid 가 오면 바로 JWKS 를 다시 받는다 → 실제: cooldown 안이면 안 받는다.
- 오해: logout token 의 typ 클레임은 `logout+jwt` → 실제: 그건 헤더, 클레임은 `Logout`.
- 오해: 토큰 변조는 "Signature verification failed" → 실제: 끝 3글자를 바꾸면 base64 padding 오류("Invalid crypto padding") 가 먼저 난다.

## 대응 테스트
- [tests/test_12_fastapi_app.py](../tests/test_12_fastapi_app.py), 앱 [app/fastapi_app.py](../app/fastapi_app.py)

## 참고
- https://docs.authlib.org/en/latest/client/starlette.html (Authlib Starlette/FastAPI client)
- https://pyjwt.readthedocs.io/en/stable/usage.html#retrieve-rsa-signing-keys-from-a-jwks-endpoint (PyJWKClient)
- https://www.keycloak.org/securing-apps/oidc-layers (Keycloak OIDC 앱 연계 가이드)
- https://openid.net/specs/openid-connect-backchannel-1_0.html (Back-Channel Logout: logout token 검증 규칙)
- https://www.keycloak.org/docs/latest/server_admin/#_oidc-logout (Keycloak 로그아웃 옵션)
