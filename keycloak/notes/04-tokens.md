# 04. 토큰 해부와 검증

**한 줄 요약**: access/ID/refresh token 은 모두 realm 키로 서명된 JWT 다. 리소스 서버가 JWKS 로 서명·`exp`·`iss`·`aud` 만 검사하면 **로그아웃/취소를 모른다**(stateless). 즉시 반영이 필요하면 introspection 또는 짧은 수명 + refresh. 26.8 의 introspection 은 **호출 클라이언트가 토큰 `aud` 에 있어야** `active=true` 라서 audience 매퍼가 사실상 필수다. 키는 priority 로 로테이션하고(옛 키는 PASSIVE 로 검증만), notBefore 로 시점 이전 토큰을 일괄 무효화한다.

## 핵심 개념

### 토큰 구조
- 헤더 `{alg: RS256, typ: JWT, kid}`; realm 의 활성 서명 키 중 **priority 가 가장 높은** 키가 서명한다. `GET /realms/<r>/protocol/openid-connect/certs`(JWKS) 엔 공개키(RSA `sig`, RSA-OAEP `enc`) 만 있고 AES/HMAC 키는 안 보인다. Admin `GET /keys` 엔 4개(RS256, RSA-OAEP, HS512, AES) 가 모두 ACTIVE 로 보인다.
- 검증(PyJWT): `PyJWKClient(jwks_uri).get_signing_key_from_jwt(token)` 으로 `kid` 에 맞는 키를 찾아 `jwt.decode(token, key, algorithms=["RS256"], audience=…, issuer=…)`. `aud` 불일치는 `InvalidAudienceError`, `iss` 불일치는 `InvalidIssuerError`, 만료는 `ExpiredSignatureError`.
- ID token: `typ=ID`, `aud=<client>`, `sid` 는 access token 과 같고 `scope` 는 없다. **ID token 은 클라이언트가 소비**, access token 은 리소스 서버가 소비.

### 수명
| 설정 | 기본 | 효과 |
|---|---|---|
| realm `accessTokenLifespan` | 300 | `exp-iat` = `expires_in` |
| 클라이언트 `access.token.lifespan` | – | realm 값 override |
| `ssoSessionIdleTimeout` | 1800 | `refresh_expires_in` (online refresh token) |
| `offlineSessionIdleTimeout` | 2592000(30일) | offline token 의 `refresh_expires_in`/`exp` |
- access token 이 만료돼도 refresh token 은 따로 살아 있어 `grant_type=refresh_token` 은 200.

### Introspection (RFC 7662)
- `POST /token/introspect {token, client_id, client_secret}` → `active`, `client_id`, `username`, `typ`(Bearer/Refresh/Offline), `sid`, `aud`, `scope`, 토큰 클레임 전부. 모르는 토큰은 `{"active": false}` 뿐(오류 아님).
- **호출 클라이언트가 토큰의 `aud` 에 없으면 `active=false`** (서버 로그 `INTROSPECT_TOKEN_ERROR … Client 'x' is not in the token audience`). 기본 `aud` 는 `account` 뿐이라 자기 토큰도 못 본다 → audience 매퍼로 자기 클라이언트(또는 리소스 서버 클라이언트) 를 `aud` 에 넣는다. refresh token 은 `aud` 검사 없이 introspect 된다.
- public 클라이언트는 403 `Client not allowed.`.

### 로그아웃·취소와 "stateless" 검증의 간극
- RP 로그아웃(`end_session_endpoint` + refresh_token) 뒤: 서명 검증은 통과, introspection `active=false`, userinfo 401 `invalid_token`, refresh `Session not active`.
- `revocation_endpoint`(RFC 7009): refresh token 취소 = 세션 종료(그 access token 도 inactive). access token 취소 = **그 토큰만**(introspect/userinfo 거부, 세션과 refresh 는 산다; 서명 검증은 여전히 통과).
- notBefore: realm 또는 클라이언트의 `notBefore`(epoch 초) 이전에 발급된 토큰은 introspect inactive, refresh 는 `Stale token`. 새 토큰 응답의 `not-before-policy` 에 값이 실린다. Admin 의 `push-revocation` 은 **admin URL 이 등록된 어댑터에 밀어 넣는 것**이라 Keycloak 자체 판단엔 영향 없다(여기선 200 `{}` 이고 토큰은 그대로 active). 클라이언트 단위는 `PUT /clients/{id}` 의 `notBefore` 로 설정.

### 키 로테이션
1. 새 `rsa-generated` 컴포넌트를 더 높은 `priority` 로 추가 → 새 토큰은 새 `kid`, JWKS 엔 둘 다 → 옛 토큰도 검증된다.
2. 옛 키 `active=false` → PASSIVE(서명엔 안 쓰고 검증만, JWKS 에 남음). 
3. 옛 키 `enabled=false` → JWKS 에서 빠진다(Admin 목록엔 DISABLED 로 남음). 옛 access token 은 introspect inactive, PyJWKClient 는 `kid` 를 못 찾는다. 옛 refresh token 도 못 쓴다.
4. 활성 RS256 키가 없어지면 realm 이 자동으로 새 키를 만든다.

### 알고리즘
- 클라이언트 `access.token.signed.response.alg`/`id.token.signed.response.alg` 로 토큰별 알고리즘 지정. ES256 을 요구하면 EC 키가 **priority -100 으로 자동 생성**된다.
- HS256 은 realm 의 HMAC 키(자동 생성, type OCT) 로 서명한다. **클라이언트 secret 이 아니므로** 리소스 서버가 로컬 검증할 수 없고 introspection 으로만 확인 → HS 는 쓸 이유가 거의 없다.
- lightweight access token(`client.use.lightweight.access.token.enabled`): 클레임이 `azp exp iat iss jti scope sid typ` 뿐(sub 도 없다). 전체 정보는 introspection 응답에서.

### Offline token
- `scope=offline_access`(기본 realm 역할 `offline_access` 가 default role 이라 아무나 됨) → refresh token `typ=Offline`, 30일 idle, DB `offline_user_session.offline_flag=1`, Admin `GET /users/{id}/offline-sessions/{clientUuid}`.
- 온라인 세션 로그아웃은 offline 세션과 무관하지만, **Admin 의 user logout(모든 세션) 과 consent revoke 는 offline 세션도 지운다**(`Offline user session not found`).

## 헷갈렸던 점 / 함정
- introspection 이 `active=false` 만 주고 이유를 안 알려 준다. 서버 로그(`INTROSPECT_TOKEN_ERROR`) 를 봐야 audience 문제인 걸 안다. Admin 이벤트 API 에는 안 남는다(로그만).
- JWKS 키 순서는 불안정하다(set 으로 비교).
- 키 컴포넌트를 지우고 다음 테스트로 넘어가면 그 사이 발급된 토큰은 모두 무효가 되므로 로테이션 테스트는 토큰을 새로 받는다.
- `push-revocation` 을 "서버에서 토큰 무효화" 로 오해하기 쉽다. 실제로는 어댑터 통보이고 무효화는 `notBefore` 값이 한다.

## 오해 → 실제
- 오해: confidential 클라이언트는 자기 토큰을 항상 introspect 할 수 있다 → 실제: 토큰 `aud` 에 없으면 `active=false` (기본 `aud=account` 라 매퍼 필요).
- 오해: HS256 은 클라이언트 secret 으로 서명한다 → 실제: realm HMAC 키. secret 으로 `jwt.decode` 하면 `InvalidSignatureError`.
- 오해: `push-revocation` 이 notBefore 를 현재 시각으로 올린다 → 실제: realm `notBefore` 는 그대로(0), 토큰도 active. 값은 `update_realm(notBefore=)` 로 직접.
- 오해: access token 취소(revocation endpoint) 는 세션을 끝낸다 → 실제: 그 토큰만. refresh 는 200.

## 대응 테스트
- [tests/test_04_tokens.py](../tests/test_04_tokens.py)

## 참고
- https://www.keycloak.org/docs/latest/server_admin/#_timeouts (세션/토큰 수명)
- https://www.keycloak.org/docs/latest/server_admin/#realm_keys (키 priority/active/enabled, 로테이션)
- https://www.keycloak.org/docs/latest/server_admin/#_offline-access
- https://www.keycloak.org/securing-apps/oidc-layers#_token_introspection_endpoint , `#_revocation_endpoint`
- https://www.keycloak.org/docs/latest/release_notes/#lightweight-access-tokens (lightweight access token)
- https://datatracker.ietf.org/doc/html/rfc7662 (introspection), https://datatracker.ietf.org/doc/html/rfc7009 (revocation), https://datatracker.ietf.org/doc/html/rfc7517 (JWK)
