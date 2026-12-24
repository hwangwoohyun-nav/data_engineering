# 11. 보안: 인증과 접근 제어

**한 줄 요약**: 인증(누구냐)은 `http-server.authentication.type=PASSWORD` + 파일 비밀번호(bcrypt) 로, **HTTPS 에서만** 동작한다. `allow-insecure-over-http=true` 는 "비밀번호를 평문으로 받는다" 가 아니라 "HTTP 에서는 비밀번호 없이 헤더의 사용자를 믿는다" 라서 개발용 함정이다. 인가(뭘 할 수 있냐)는 파일 기반 접근 제어 `rules.json` 으로 카탈로그 → 스키마 → 테이블(행 필터·열 마스크) → 쿼리 → impersonation → 세션 속성 순으로 규칙을 쓰며, **규칙이 없으면 거부**가 기본이다.

## 핵심 개념
- **구성** (`etc/secure/`, 별도 단일 노드 `learn-trino-secure`, HTTP 18181 / HTTPS 18444): `config.properties` 에 `http-server.authentication.type=PASSWORD`, `internal-communication.shared-secret`(인증을 켜면 필수), `http-server.https.*`(키+인증서를 합친 PEM 하나를 keystore 로), `password-authenticator.properties`(`file`, `file.password-file`), `access-control.properties`(`file`, `security.config-file`, 둘 다 `refresh-period=5s`). 비밀번호 파일은 `user:$2y$10$...` 형식이고 python bcrypt 의 `$2b$` 접두사는 받지 않아 `$2y$` 로 바꿔 쓴다 (`etc/secure/setup.sh` → `.trino/secure/`, gitignore).
- **인증**(`test_password_auth_only_over_https_and_insecure_http_trap`): HTTPS 에서 자격 증명이 없거나 틀리면 401 `Invalid credentials`(모르는 사용자도 같은 메시지). HTTP 로 비밀번호를 보내면 서버가 `Password not allowed for insecure authentication` 으로 거부하고, 그 전에 trino-python-client 가 `TLS/SSL is required for authentication` 으로 막는다(`allow_insecure_auth=True` 로 풀 수 있지만 서버가 또 막는다). 반면 HTTP 로 `X-Trino-User: alice` 만 보내면 **그냥 alice 로 실행된다**.
- **카탈로그 규칙**(`test_catalog_rules_hide_catalogs`): `{"user": "bob", "catalog": "tpch|memory", "allow": "read-only"}` 처럼 정규식 매칭, 첫 규칙이 이긴다. 허용 안 된 카탈로그는 `SHOW CATALOGS` 에서 빠지고 접근하면 `PERMISSION_DENIED: Cannot access catalog jmx`(진짜 없는 카탈로그의 `CATALOG_NOT_FOUND` 와 다르다). `read-only` 면 테이블 규칙이 있어도 INSERT 는 `Cannot insert into table`. 스키마 생성은 `schemas` 규칙의 `owner` 가 있어야 한다.
- **테이블 규칙**(`test_table_rules_row_filter_column_mask_and_default_deny`): `privileges` 외에 `filter`(행 필터, `nationkey = 1` → bob 은 1500 행 중 59 행)와 `columns[].mask`(열 마스크, 타입이 열과 같아야 해서 `CAST(... AS varchar(15))`) 를 준다. EXPLAIN 에 `filterPredicate = (nationkey = bigint '1')` 와 `regexp_replace(phone...)` 가 그대로 박힌다. `privileges: []` 는 `Cannot select from columns [x]`, 규칙이 아예 없으면 `Cannot select from table` 로 거부되고 `SHOW TABLES` 목록과 `DESCRIBE` 에서도 숨는다.
- **쿼리 규칙**(`test_query_rules_limit_visibility_and_kill`): `"allow": ["execute"]` 만 있는 bob 은 `system.runtime.queries` 에서 자기 쿼리만 본다. `kill` 은 queries 규칙의 `kill` **과** `procedures` 규칙의 `system.runtime.kill_query` EXECUTE 둘 다 필요하다(파일 접근 제어를 켜면 프로시저도 기본 거부). bob 의 kill 은 `Cannot kill query`, alice 는 bob 의 실행 중 쿼리를 죽여 bob 쪽이 `ADMINISTRATIVELY_KILLED`.
- **impersonation 과 세션 속성**(`test_impersonation_and_session_property_rules`): alice 자격 증명으로 `X-Trino-User: bob`(클라이언트 `user="bob"`, `auth=BasicAuthentication("alice", ...)`) 를 보내면 `current_user = bob` 이고 bob 의 행 필터가 적용된다. 반대는 `User bob cannot impersonate user alice`. `system_session_properties` 규칙으로 bob 의 `query_max_.*` 설정을 `Cannot set system session property` 로 막는다(연결 시 주든 `SET SESSION` 이든).

## 헷갈렸던 점 / 함정
- 접근 제어 파일을 켜는 순간 **모든 것이 규칙 기반**이다. `system` 카탈로그의 테이블(`system.runtime.queries`), 프로시저(`kill_query`) 도 규칙을 안 주면 거부된다.
- 열 마스크 식의 타입은 열 타입과 정확히 같아야 한다(`varchar` ≠ `varchar(15)` → `TYPE_MISMATCH`).
- 클라이언트의 헤더 사용자(`user=`)와 인증 사용자(`auth=`)가 다르면 impersonation 요청이다. 같은 값이면 평범한 로그인.
- `discovery.uri` 는 HTTP 로 두어도 된다(노드 간 통신은 shared-secret). HTTPS 포트는 호스트의 18443 이 이미 쓰여 18444 로 뺐다.

## 오해 → 실제
- **오해**: `http-server.authentication.allow-insecure-over-http=true` 면 HTTP 로도 비밀번호 인증이 된다.
  **실제**: HTTP 에선 비밀번호를 거부하고 사용자 헤더만 믿는다. 비밀번호 인증은 HTTPS 전용. (`test_password_auth_only_over_https_and_insecure_http_trap`)
- **오해**: 숨겨진 카탈로그에 접근하면 `CATALOG_NOT_FOUND` 다.
  **실제**: `PERMISSION_DENIED: Cannot access catalog`. 목록에서만 빠진다. (`test_catalog_rules_hide_catalogs`)
- **오해**: `queries` 규칙에 `kill` 을 주면 `kill_query` 를 부를 수 있다.
  **실제**: `procedures` 규칙의 EXECUTE 도 있어야 한다. (`test_query_rules_limit_visibility_and_kill`)
- **오해**: 열 마스크는 아무 문자열 식이면 된다.
  **실제**: 열 타입과 같아야 한다. (`test_table_rules_row_filter_column_mask_and_default_deny`)
- **예측 (맞음)**: 규칙 없는 테이블은 거부, 행 필터/열 마스크 동작, impersonation 방향, 세션 속성 거부.

## 대응 테스트
- [tests/test_11_security.py](../tests/test_11_security.py)

## 참고
- 보안 개요: https://trino.io/docs/current/security.html
- 비밀번호 파일 인증: https://trino.io/docs/current/security/password-file.html
- TLS/HTTPS: https://trino.io/docs/current/security/tls.html, 내부 통신: https://trino.io/docs/current/security/internal-communication.html
- 파일 기반 접근 제어: https://trino.io/docs/current/security/file-system-access-control.html
- 사용자 impersonation: https://trino.io/docs/current/security/user-mapping.html
