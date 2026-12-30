# 10. PostgreSQL GSSAPI

**한 줄 요약**: PostgreSQL 은 libpq 가 `postgres/<host>@REALM` 서비스 티켓으로 인증하고(`pg_hba` `gss`), 프린시펄 이름이 그대로 DB 역할 이름이 된다(realm 은 `include_realm`/`krb_realm`/`map` 으로 다룬다). 같은 GSS 컨텍스트로 세션을 암호화(`gssencmode`, `hostgssenc`) 하고, 양쪽이 허용하면 TGT 를 위임받아 백엔드가 내 이름으로 다른 서버에 다시 붙는다(dblink/postgres_fdw 의 double hop).

## 핵심 개념
- **인증** (`test_gss_authentication`): `KRB5CCNAME` 에 TGT 만 있으면 비밀번호 없이 접속된다. `pg_stat_gssapi` 의 내 행이 `(gss_authenticated, principal, encrypted, credentials_delegated)` 를 보여 주고, 서버 로그엔 `connection authenticated: identity="alice@LEARN.LOCAL" method=gss (pg_hba.conf:13)` 와 `connection authorized: … GSS (authenticated=yes, encrypted=no, delegated_credentials=no, principal=…)` 가 남는다. `user=` 에 다른 역할을 대면 인증은 돼도 "provided user name (bob) and authenticated user name (alice) do not match" 로 거부. 티켓이 없으면 libpq 가 "GSSAPI continuation error: … No credentials were supplied" 로 서버까지 가기 전에 실패하고, `gssencmode=require` 면 "GSSAPI encryption required but no credential cache".
- **GSS 암호화** (`test_gss_encryption_modes`): `gssencmode=require` 는 TLS 없이 세션을 GSS wrap 으로 암호화한다(`encrypted=true`). 서버는 `hostgssenc`(암호화된 연결만 매치) / `hostnogssenc`(평문만) 로 강제한다: `db_enc` 는 `hostgssenc … gss` + `hostnogssenc … reject` 라 평문은 "pg_hba.conf rejects connection … no encryption".
- **서비스 프린시펄** (`test_service_principal_resolution`): `<krbsrvname>/<host 파라미터 문자열>@<realm>` 이다. `hostaddr` 로 IP 를 주고 `host=localhost` 로 이름을 주면 `postgres/localhost` 를 찾고, `host=127.0.0.1` 이면 `postgres/127.0.0.1` 을 찾다 "Server … not found in Kerberos database". `krbsrvname=other` 도 마찬가지. KDC 로그엔 `TGS_REQ … alice@LEARN.LOCAL for postgres/localhost@LEARN.LOCAL`.
- **pg_ident 매핑과 realm 필터** (`test_ident_map_and_realm_filter`): `gss include_realm=1 map=learnmap` 이면 시스템 사용자 이름이 `bob@LEARN.LOCAL` 그대로이고 `pg_ident.conf` 의 `learnmap bob@LEARN.LOCAL bobby`(정확 매치) 또는 `/^alice@LEARN\.LOCAL$`(정규식) 로 DB 역할에 대응한다. 맵에 없으면 `no match in usermap "learnmap" for user "bob" authenticated as "bob@LEARN.LOCAL"`. `krb_realm=OTHER.LOCAL` 규칙은 다른 realm 프린시펄을 인증 성공 뒤에 거부한다(로그엔 authenticated 줄 다음 FATAL).
- **자격 위임** (`test_credential_delegation`): 클라이언트 `gssdelegation=1` + forwardable TGT + 서버 `gss_accept_delegation=on`(PG16+, 기본 off, reload 로 바뀜) 셋이 다 있어야 `credentials_delegated=true`. 그러면 백엔드가 위임받은 TGT 로 `dblink('host=localhost … user=alice')` 를 Kerberos 로 연다 → 안쪽 세션도 `alice@LEARN.LOCAL`. 위임 없이는 "password or GSSAPI delegated credentials required" (비슈퍼유저는 비밀번호나 위임 자격 필수). forwardable 이 아닌 TGT 면 `gssdelegation=1` 이어도 조용히 위임이 빠진다.
- **keytab 회전** (`test_keytab_rotation`): `ktadd` 로 서버 keytab 을 새로 뽑으면 kvno 가 오른다. 클라이언트가 캐시한 옛 kvno 서비스 티켓은 서버가 못 풀어 "Request ticket server postgres/localhost@LEARN.LOCAL kvno 2 not found in keytab; ticket is likely out of date", 클라이언트엔 "Key version is not available" 만 온다. `kdestroy` 뒤 새 서비스 티켓을 받으면 된다. 서버는 접속마다 keytab 을 읽으므로 재시작은 필요 없다(단, 옛 키를 남기려면 `ktadd -norandkey` 나 `-keepold`).

## 실습 순서
```bash
cd kerberos && scripts/pg-keytab.sh            # postgres/localhost 프린시펄 + .kerberos/pg/pg.keytab
docker compose --profile pg up -d --wait pg    # 127.0.0.1:15490, pg/pg_hba.conf · pg/pg_ident.conf · pg/init.sql
kinit alice
uv run python -c "import psycopg; print(psycopg.connect('host=localhost hostaddr=127.0.0.1 port=15490 dbname=postgres user=alice gssencmode=require').execute('select * from pg_stat_gssapi where pid = pg_backend_pid()').fetchone())"
uv run pytest tests/test_10_postgresql_gssapi.py -v
```

## 헷갈렸던 점 / 함정
- 컨테이너 안 `/etc/krb5.conf` 가 `includedir /etc/krb5.conf.d` 를 가리키는데 그 디렉터리가 없으면 서버 쪽 GSS 가 "Included profile directory could not be read" 로 전부 실패한다. compose 가 tmpfs 로 빈 디렉터리를 만들어 둔다.
- keytab 은 컨테이너의 postgres(uid 999) 가 읽어야 하므로 644 로 둔다(실습용; 운영에선 소유자를 맞춘다). `.kerberos/` 는 gitignore.
- `host=localhost` 는 `::1` 을 먼저 시도해 "Connection refused" 가 오류 메시지에 섞인다. 테스트는 `hostaddr=127.0.0.1` 로 못 박는다(서비스 프린시펄은 여전히 `host=` 문자열).
- psycopg[binary] 는 `gssencmode` 를 명시하지 않으면 "default might be 'disable'" 경고를 낸다. 항상 명시.
- `gss_accept_delegation` 은 PG16 에서 생겼고 기본 off. 15 이하는 항상 받았다.
- `gssdelegation=1` 로 위임하면 같은 `prefer` 라도 그 연결은 암호화가 안 붙는 경우가 있었다(관찰). 암호화가 필요하면 `require`.

## 오해 → 실제 (테스트로 확인)
- **오해**: 서버 설정 없이 클라이언트가 `gssdelegation=1` 만 주면 위임된다.
  **실제**: 서버 `gss_accept_delegation=on` 이 아니면 `credentials_delegated=false`. (`test_credential_delegation`)
- **오해**: keytab 을 바꾸면 서버를 재시작해야 한다.
  **실제**: 서버는 접속마다 읽는다. 재시작 없이도 새 keytab 이 쓰이고, 깨지는 건 클라이언트가 캐시한 옛 티켓이다. (`test_keytab_rotation`)
- **오해**: 서비스 프린시펄은 접속한 IP 로 정해진다.
  **실제**: `host=` 파라미터 문자열이다. IP 를 host 로 주면 `postgres/127.0.0.1` 을 찾는다. (`test_service_principal_resolution`)

## 대응 테스트
- [tests/test_10_postgresql_gssapi.py](../tests/test_10_postgresql_gssapi.py)

## 참고
- GSSAPI 인증: https://www.postgresql.org/docs/current/gssapi-auth.html
- GSSAPI 암호화: https://www.postgresql.org/docs/current/gssapi-enc.html
- pg_hba.conf(hostgssenc/hostnogssenc, include_realm/krb_realm/map): https://www.postgresql.org/docs/current/auth-pg-hba-conf.html
- pg_ident.conf: https://www.postgresql.org/docs/current/auth-username-maps.html
- libpq 파라미터(gssencmode/krbsrvname/gssdelegation): https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-PARAMKEYWORDS
- gss_accept_delegation / krb_server_keyfile: https://www.postgresql.org/docs/current/runtime-config-connection.html#RUNTIME-CONFIG-CONNECTION-AUTHENTICATION
- pg_stat_gssapi: https://www.postgresql.org/docs/current/monitoring-stats.html#MONITORING-PG-STAT-GSSAPI-VIEW
