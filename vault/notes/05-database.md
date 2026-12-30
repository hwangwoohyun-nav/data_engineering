# 05 동적 비밀: database secrets engine + PostgreSQL

한 줄 요약: **`creds/<role>` 을 읽을 때마다 Vault 가 PG 에 진짜 역할을 만들어 주고(사용자명·비밀번호·lease), lease 가 끝나면(만료/revoke/토큰 폐기/언마운트) revocation statement 로 DROP 한다.** 앱마다·실행마다 다른 계정이 생기니 "누가 접속했나" 가 Vault 의 lease 와 PG 의 역할 이름으로 추적된다. revoke 하면 그 계정으로 **열려 있던 연결은 끊기지 않지만** 다음 쿼리부터 권한 오류/`invalid role OID` 로 쓸모가 없어지고 새 연결은 인증 실패다.

대응 테스트: [tests/test_05_database.py](../tests/test_05_database.py) (12개)

## 핵심 개념

### 구성
```
config/pg        연결: plugin_name, connection_url(postgresql://{{username}}:{{password}}@postgres:5432/appdb), username/password(관리자), allowed_roles, username_template
roles/reader     동적 role: db_name, creation_statements, revocation_statements, default_ttl, max_ttl
static-roles/x   static role: username(이미 있는 PG 사용자), rotation_period | rotation_schedule, rotation_statements
creds/reader     동적 계정 발급 (lease)           static-creds/x  현재 비밀번호 조회 (lease 없음)
rotate-root/pg   관리자 비밀번호 회전              rotate-role/x   static 즉시 회전
reset/pg         플러그인 연결 재시작
```
- `connection_url` 의 `{{username}}`/`{{password}}` 는 템플릿으로 저장되고 `read` 에 비밀번호는 안 나온다. `verify_connection`(기본 true) 이라 틀린 비밀번호면 설정 자체가 거부된다.
- 관리자 계정은 compose 의 superuser(vaultadmin) 대신 **전용 역할**(`CREATEROLE` + 테이블 SELECT `WITH GRANT OPTION`) 을 만들어 넘겼다. `rotate-root` 가 비밀번호를 바꿔 버리기 때문.

### 동적 role
- 기본 사용자명 `v-<토큰 display_name 8자>-<role 8자>-<난수 20>-<unix time>`(63자 truncate). 루트 토큰이 요청하면 `v-root-reader-…`. 바꾸려면 **연결 설정의 `username_template`**(role 이 아니다. role 에 주면 204 로 조용히 무시된다).
- `creation_statements` 에 `{{name}}`, `{{password}}`, `{{expiration}}` 치환. `VALID UNTIL '{{expiration}}'` 을 넣으면 PG 쪽에도 만료가 걸린다(단 renew 해도 PG 의 VALID UNTIL 은 갱신되지 않는다 — `renew_statements` 가 없으면).
- 응답: `lease_id = <mount>/creds/reader/<id>`, `lease_duration = default_ttl`, `renewable`. `sys/leases/lookup` 으로 ttl/expire_time, `sys/leases/renew` 로 연장(`max_ttl` 상한, 넘으면 경고로 잘림). `default_ttl > max_ttl` 로 role 을 만들어도 거부되지 않고 발급 때 잘린다.
- lease 가 끝나는 경로 4가지 모두 DROP 으로 이어진다: ① `sys/leases/revoke`, ② TTL 만료(expiration manager 가 수 초~수십 초 내), ③ **발급받은 토큰 폐기**(01장의 "자식이 만든 비밀" 의 답: lease 가 있는 비밀은 토큰과 함께 사라진다), ④ 마운트 disable.
- `allowed_roles` 밖의 role 은 `"x" is not an allowed role` 인데 **500** 으로 온다. 없는 role 은 400 `unknown role`.

### revocation statements 함정
플러그인 기본 revocation 은 `REVOKE ALL PRIVILEGES ON ALL TABLES/SEQUENCES IN SCHEMA public` + `REVOKE USAGE ON SCHEMA` + `DROP ROLE` 인데, 관리자 역할이 시퀀스 소유자가 아니면 `permission denied for sequence events_id_seq` 로 **revoke 가 실패하고 lease 와 PG 역할이 남는다**(400). Vault 는 재시도하다 결국 irrevocable 로 분류한다. 해결: role 에 `revocation_statements` 를 명시(여기선 `REVOKE … ON ALL TABLES` + `DROP ROLE IF EXISTS`). **role 을 고치면 이미 발급된 lease 의 폐기에도 적용된다**(폐기 시점에 role 을 읽는다).

### revoke 뒤 열려 있던 연결
PG 는 세션이 살아 있어도 `DROP ROLE` 을 허용한다. 그 세션은 끊기지 않지만 권한이 REVOKE 됐으니 `permission denied for table`, 역할 조회는 `invalid role OID`. 새 연결은 `password authentication failed`. 즉 revoke 는 "즉시 차단" 이 아니라 "다음 쿼리부터 무효" 이고, 실행 중인 긴 쿼리는 끝까지 간다. 강제로 끊으려면 revocation statement 에 `pg_terminate_backend` 를 넣는다.

### rotate-root
`rotate-root/pg` 뒤 설정에 넣었던 비밀번호는 PG 에서 안 통하고 새 비밀번호는 Vault 만 안다(`read` 에도 없음). 사람이 아는 관리자 비밀번호를 없애는 절차. 그 계정이 다른 곳에서도 쓰이면 안 된다.

### static role
- 이미 있는 PG 사용자의 **비밀번호만** 주기적으로 바꾼다(사용자명 고정, lease 없음 → `lease_id ""`, 누가 읽든 같은 값). 등록 즉시 한 번 회전되므로 원래 비밀번호는 바로 무효.
- `rotation_period`(최소 5s) 또는 `rotation_schedule`(cron). `rotate-role/<name>` 로 즉시 회전. `last_vault_rotation`, `ttl`(다음 회전까지) 로 상태를 본다. static role 삭제는 PG 사용자를 지우지 않는다.
- **같은 PG 사용자를 두 static role 이 가질 수 있다.** 두 번째 role 이 등록되며 회전해 첫 role 이 들고 있던 비밀번호가 무효가 된다. 운영 실수 포인트.
- PG 16+ 에선 `CREATEROLE` 만으론 남이 만든 역할을 `ALTER ROLE … PASSWORD` 못 한다(`permission denied to alter role`) → `GRANT <user> TO <mgr> WITH ADMIN OPTION`.

## 헷갈렸던 점 / 함정
- hvac `configure()` 의 추가 인자(`connection_url`, `username`, `password`, `password_authentication`) 는 `**kwargs` 로 그대로 전달된다. `password_authentication="scram-sha-256"` 을 줘야 PG 가 scram 으로 비밀번호를 저장한다.
- 연결 설정을 갱신할 때 `password` 를 생략하면 저장된 값이 유지된다(rotate-root 뒤에도 안전).
- psycopg 로 DDL(`CREATE ROLE … PASSWORD %s`) 은 바인딩이 안 된다(`syntax error at or near "$1"`).
- 모듈 끝에 `v-%`/`learn_%` 역할을 `DROP OWNED` + `DROP ROLE` 로 치운다. 언마운트가 lease 를 모두 폐기하므로 보통은 남지 않는다.

## 오해 → 실제
- 오해: 세션이 열려 있으면 revoke(DROP ROLE) 가 실패하거나 lease 가 남는다. → 실제: DROP 은 성공하고 lease 도 사라진다. 열려 있던 세션이 다음 쿼리에서 `permission denied`/`invalid role OID` 로 깨질 뿐이다.
- 오해: 기본 사용자명은 `v-token-<role>-…` 이다. → 실제: `v-<토큰 display_name>-<role>-…` → 루트 토큰이면 `v-root-reader-…`.
- 오해: `username_template` 은 role 설정이다. → 실제: 연결(`config/<name>`) 설정. role 에 주면 204 로 **경고도 없이** 무시된다.
- 오해: `default_ttl > max_ttl` 인 role 은 생성이 거부된다. → 실제: 생성되고 발급 때 `max_ttl` 로 잘리며 경고.
- 오해: `allowed_roles` 위반은 400 이다. → 실제: 500.
- 오해: 같은 PG 사용자를 두 static role 이 못 가진다. → 실제: 가질 수 있고, 서로의 비밀번호를 무효화한다.
- 오해: 기본 revocation statement 면 충분하다. → 실제: 관리자 역할 권한이 모자라면 폐기가 실패해 lease 가 남는다. 명시하고, 폐기 때 role 을 다시 읽는 점을 이용해 고칠 수 있다.

## 참고
- database secrets engine: https://developer.hashicorp.com/vault/docs/secrets/databases
- PostgreSQL 플러그인(기본 statements, username_template): https://developer.hashicorp.com/vault/docs/secrets/databases/postgresql
- API(config/roles/static-roles/creds/rotate-root): https://developer.hashicorp.com/vault/api-docs/secret/databases , https://developer.hashicorp.com/vault/api-docs/secret/databases/postgresql
- username template 문법: https://developer.hashicorp.com/vault/docs/concepts/username-templating
- lease API: https://developer.hashicorp.com/vault/api-docs/system/leases
