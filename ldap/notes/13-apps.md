# 13. 앱 연계: Grafana 와 PostgreSQL

**한 줄 요약**: 앱의 LDAP 로그인은 거의 항상 같은 순서다 — **서비스 계정으로 bind → 로그인 이름으로 사용자 검색(필터) → (그룹 검색) → 찾은 DN 으로 사용자 비밀번호 bind**. Grafana 는 `ldap.toml` 로 이 순서를 그대로 밟고 그룹 DN 을 조직 역할로 매핑하며(역할은 로그인/sync 때만 갱신), PostgreSQL 은 `pg_hba.conf` 의 `ldap` 메서드로 simple bind(prefix/suffix 로 DN 조립) 또는 search+bind 를 하되 **역할은 PostgreSQL 에 미리 있어야** 한다. 서버(`-d stats`) 로그에 이 순서가 그대로 찍히므로 연동 문제는 그 로그로 푼다.

## 핵심 개념

- **Grafana(`config/apps/ldap.toml`, env `GF_AUTH_LDAP_*`)**: `bind_dn`/`bind_password`(`${ENV}` 치환 가능) 로 서비스 계정 bind, `search_filter="(uid=%s)"` 는 서버 로그에 `(|(uid=alice))` 로 감싸여 보인다. `group_search_filter="(&(objectClass=groupOfNames)(member=%s))"` + `group_search_filter_user_attribute="dn"` 로 그룹을 찾고(memberOf 속성이 있으면 `member_of` 로 대신), `[[servers.group_mappings]]` 가 위에서부터 첫 매치로 `org_role`(Admin/Editor/Viewer) 과 `grafana_admin` 을 준다(`"*"` 는 기본값). 마지막에 사용자 DN 으로 bind. `/api/user` 는 `isExternal: true, authLabels: ["LDAP"]`. 없는 사용자는 검색만 하고 bind 까지 안 가며 401.
- **Grafana 역할 갱신**: LDAP 그룹을 바꾸면 `/api/admin/ldap/<login>`(LDAP 를 직접 조회) 은 바로 바뀌지만 Grafana DB 의 역할은 **다음 로그인 또는 sync**(`POST /api/admin/ldap/sync/<id>`, `GF_AUTH_LDAP_SYNC_CRON`) 까지 옛 값이다. LDAP 에서 지워진 사용자는 로그인 즉시 401 이고 sync 는 400 "User not found in LDAP. Disabled the user…" 로 비활성화한다. `/api/admin/ldap/status` 가 연결 상태.
- **PostgreSQL(`config/apps/pg_hba.conf`, `-c hba_file=`)**: `host <db> all all ldap ldapserver=ldap ldapprefix="uid=" ldapsuffix=",ou=people,…"` 는 검색 없이 DN 을 조립해 bind(simple bind), `ldapbasedn= ldapsearchfilter="(mail=$username)" ldapbinddn= ldapbindpasswd=` 는 search+bind(로그인 이름이 uid 가 아니어도 됨, 서비스 계정 비밀번호가 hba 파일에 평문). 비밀번호 검증만 LDAP 가 하고 **역할(`CREATE ROLE alice LOGIN`) 은 PostgreSQL 에 있어야** 한다. 실패 메시지는 `LDAP authentication failed for user "alice"`(메서드가 드러난다) 또는 `role "bob" does not exist`. 서버 로그엔 `LDAP login failed for user …` 가 남는다. 컨테이너 안에선 `ldapserver` 가 compose 호스트명이라 호스트의 psql 도 같은 규칙을 탄다.
- **공통 패턴**: 서비스 계정은 읽기 전용 최소 권한(검색 속성 + 그룹), 필터는 반드시 로그인 이름을 이스케이프(`(uid=%s)` 에 `*` 가 들어가면 안 되므로 앱이 이스케이프하는지 확인), 그룹→역할 매핑은 앱 쪽, TLS 는 `use_ssl`/`start_tls`(`ldaptls=1`/`ldapscheme=ldaps`) 에 CA 를 앱 컨테이너에도 넣어야 한다. 디버깅은 slapd 로그의 BIND/SRCH 순서와 `err=` 로.

## 헷갈렸던 점 / 함정

- Grafana 의 `[servers.attributes] member_of = "memberOf"` 는 6장에서 본 대로 seed 그룹엔 memberOf 가 없으므로 group_search 가 필요했다(없으면 모두 Viewer).
- Grafana 는 사용자 검색과 그룹 검색을 **사용자 bind 전에** 한 연결에서 하고, 그 연결로 사용자 bind 까지 한다(연결 재사용).
- `docker exec` 에 heredoc 을 넘기려면 `-i` 가 필요하다(없으면 조용히 빈 입력).

## 오해 → 실제

- **오해**: PostgreSQL 의 LDAP 실패는 클라이언트에 `password authentication failed` 로만 보인다.
  **실제**: `LDAP authentication failed for user "…"` 로 메서드가 드러난다. `test_postgres_simple_bind_builds_dn_from_prefix_suffix`.
- **오해**: PostgreSQL 은 역할이 없으면 LDAP 에 가지 않는다.
  **실제**: LDAP bind 를 먼저 하고 나서 `role "bob" does not exist`. 같은 테스트.
- 맞은 예측: Grafana 로그인 순서(svc bind → 검색 → 그룹 → 사용자 bind), 역할은 sync/재로그인까지 옛 값, 삭제된 사용자 즉시 401, simple bind 는 검색 없음, search+bind 는 mail 로도 로그인.

## 대응 테스트
- [tests/test_13_apps.py](../tests/test_13_apps.py) (`docker compose --profile apps up -d`: Grafana 13.4.1 `:13900`, PostgreSQL 19 `:13901`)

## 참고
- Grafana LDAP authentication: https://grafana.com/docs/grafana/latest/setup-grafana/configure-security/configure-authentication/ldap/
- Grafana Admin LDAP API: https://grafana.com/docs/grafana/latest/developers/http_api/admin/#ldap-sync
- PostgreSQL LDAP Authentication (pg_hba): https://www.postgresql.org/docs/current/auth-ldap.html
