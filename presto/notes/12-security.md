# 12. 보안 — 비밀번호 인증(HTTPS) 과 파일 기반 접근 제어

**한 줄 요약**: 인증은 **HTTPS 위에서만** 켜진다(`http-server.authentication.type=PASSWORD` + keystore). 비밀번호 파일(PBKDF2/bcrypt) 과 접근 제어 규칙(`rules.json`) 은 `refresh-period` 로 재시작 없이 갱신된다. 인증된 principal 과 `X-Presto-User` 헤더의 user 는 별개라서, principal 규칙이 없으면 alice 로 로그인해 bob 행세를 할 수 있다.

## 핵심 개념
- **구성** (`--profile secure`, 단일 노드, 호스트 포트 18092 = 컨테이너 8443):
  - `config.properties`: `http-server.authentication.type=PASSWORD`, `http-server.https.enabled=true`, `http-server.https.port=8443`, `http-server.https.keystore.path`, `http-server.https.keystore.key=${ENV:...}`. http 포트(8080) 는 노드 간 통신용으로 남긴다.
  - `password-authenticator.properties`: `password-authenticator.name=file`, `file.password-file`, `file.refresh-period=1s`.
  - `access-control.properties`: `access-control.name=file`, `security.config-file`, `security.refresh-period=1s`.
  - keystore 는 `keytool -genkeypair`(CN=localhost, SAN 에 127.0.0.1) 로, 인증서는 `keytool -exportcert -rfc` 로 뽑아 클라이언트 `verify=` 에 준다 (`scripts/make-secure-files.sh`, 산출물은 `.presto/secure/` gitignore).
- **비밀번호 파일 형식**: 한 줄에 `user:해시`. bcrypt(`$2y$`, cost ≥ 8) 또는 **PBKDF2 = `iterations:salt_hex:hash_hex`** (`PBKDF2WithHmacSHA256` 우선, SHA1 fallback). `hashlib.pbkdf2_hmac("sha256", pw, salt, 10000, dklen=32)` 로 만들 수 있어 htpasswd 가 없어도 된다.
- **클라이언트**: `prestodb.dbapi.connect(http_scheme="https", auth=BasicAuthentication(user, pw))`, 자체 서명 인증서는 `conn._http_session.verify = "presto.crt"`. 안 주면 `SSLError`. 틀린 비밀번호/없는 사용자는 HTTP `401 Access Denied: Invalid credentials`. `/v1/info` 같은 REST 도 401 이다 (healthcheck 는 컨테이너 안 http 포트로).
- **principal ≠ user**: Basic 인증의 사용자가 principal, `X-Presto-User` 가 user 다. 기본 규칙엔 principal 규칙이 없어 **alice 비밀번호로 user=bob 이 된다** (`current_user = bob`). `rules.json` 에 `"principals": [{"principal": "(.*)", "principal_to_user": "$1", "allow": true}]` 를 넣으면 `Access Denied: Principal alice cannot become user bob`.
- **catalog 규칙**: 위에서 첫 매치. `allow` = `all`/`read-only`/`none`. bob 은 tpch·memory `read-only`, 나머지 `none` → `SHOW CATALOGS` 에서 jmx 가 아예 안 보이고 `Cannot access catalog jmx`. read-only 는 SELECT 만: `Cannot create table`, `Cannot insert into table`.
- **schema 규칙**: `owner` 만 다룬다 (CREATE/DROP/ALTER SCHEMA). alice `owner: true`, 나머지 false → bob 은 `Cannot create schema`/`Cannot drop schema`. 테이블 단위 규칙은 이 플러그인에 없다 (Trino 의 tables/columns 규칙과 다른 점).
- **refresh**: `rules.json` 에 bob 의 memory `all` 규칙을 넣으면 1~2초 뒤 CREATE 가 되고, 되돌리면 다시 막힌다. `password.db` 에 carol 을 추가하면 로그인되고 지우면 401. 재시작 없음.
- `system.runtime.queries.user` 로 누가 뭘 실행했는지 남는다.

## 헷갈렸던 점 / 함정
- HTTPS 를 켰어도 컨테이너 안 http 8080 으로는 `X-Presto-User` 만으로 쿼리가 통한다(노드 간 통신 경로). 호스트에 노출하면 인증이 무의미하다. 이 compose 는 8443 만 노출한다.
- 접근 제어는 "규칙에 없으면 거부" 가 아니라 **첫 매치** 다. 마지막 `{"allow": "none"}` 이 없으면 기본 allow-all 처럼 동작한다.
- `SET SESSION` 같은 세션 조작은 규칙과 무관하게 된다.

## 오해 → 실제
- **오해**: 비밀번호로 인증하면 `X-Presto-User` 도 그 사용자로 고정된다.
  **실제**: principal 규칙이 없으면 아무 user 나 쓸 수 있다. 막으려면 `principals` 규칙이 필요하다 (`test_principal_may_become_another_user_unless_principal_rules_say_no`).
- **오해**: `/v1/info` 같은 상태 조회는 인증 없이 된다.
  **실제**: HTTPS 쪽은 전부 401 이다 (`test_https_and_password_are_required`).
- 맞은 예측: 틀린 비밀번호 401, catalog `none` 은 SHOW CATALOGS 에서도 숨김, read-only 의 쓰기 거부, 파일 refresh.

## 대응 테스트
- [tests/test_12_security.py](../tests/test_12_security.py) (`scripts/make-secure-files.sh && docker compose --profile secure up -d` 가 없으면 skip)

## 참고
- 비밀번호 파일 인증: https://prestodb.io/docs/current/security/password-file.html
- Java keystore/TLS: https://prestodb.io/docs/current/security/tls.html
- 파일 기반 시스템 접근 제어: https://prestodb.io/docs/current/security/built-in-system-access-control.html
