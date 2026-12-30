# 09. User Federation: LDAP

**한 줄 요약**: LDAP 연합은 Keycloak 이 사용자 저장소로 LDAP 를 "뒤에" 두는 것이다(브로커링이 로그인 자체를 다른 IdP 에 넘기는 것과 다르다). 기본은 **import 모드**: LDAP 사용자를 처음 조회/로그인할 때 Keycloak DB 로 복사(`user_entity.federation_link`) 하고 비밀번호만 LDAP 에서 검증한다. 수정 방향은 `editMode`(READ_ONLY/WRITABLE/UNSYNCED) 가, LDAP 그룹·역할·속성은 매퍼가, 변경 반영은 sync(full/changed) 와 캐시 정책이 정한다. 실험은 ldap 주제의 OpenLDAP 이미지를 `--profile ldap` 으로 띄워서 한다.

## 핵심 개념

### Provider = component
- `POST /admin/realms/{r}/components {providerType: org.keycloak.storage.UserStorageProvider, providerId: ldap, config: {connectionUrl, bindDn, bindCredential, usersDn, usernameLDAPAttribute, rdnLDAPAttribute, uuidLDAPAttribute(entryUUID), userObjectClasses, editMode, importEnabled, syncRegistrations, vendor, …}}`. `POST /testLDAPConnection {action: testConnection|testAuthentication}` 으로 미리 확인(실패는 400 `AuthenticationFailure`).
- 만들면 기본 매퍼가 함께 생긴다: username→`uid`, email→`mail`, **first name→`cn`**(vendor `other`; AD 는 givenName), last name→`sn`, creation/modify date, Kerberos principal. 그래서 `firstName` 이 "Alice Kim"(cn 전체) 이 되고, WRITABLE 에서 firstName 을 바꾸면 `cn` 이 바뀐다. givenName 을 쓰려면 매퍼를 바꾼다.
- import 된 사용자에겐 `LDAP_ENTRY_DN`, `LDAP_ID`(entryUUID), `createTimestamp`, `modifyTimestamp` 속성이 붙는다.

### import 와 sync
- `importEnabled=true`(기본): 조회(`GET /users`) 만 해도 DB 로 들어온다. 비밀번호는 DB `credential` 테이블에 없고(0행) 표시용 `password` 만 credentials 목록에 보인다. 로그인은 LDAP bind.
- `POST /user-storage/{id}/sync?action=triggerFullSync|triggerChangedUsersSync` → `{added, updated, removed, failed, status}`. changed sync 는 `modifyTimestamp` 기준. **LDAP 에서 바꾼 값은 sync 전엔 import 사본에 안 보인다**(캐시를 지워도 DB 값).
- `importEnabled=false`: DB 행이 없고 사용자 id 가 `f:<component id>:<uid>` 형태. 로그인·세션은 된다. 명시적 full sync 는 "4 imported users" 라고 말하지만 DB 엔 안 남는다.
- provider 를 지우면 import 된 사용자도 전부 사라진다.

### editMode
| 모드 | KC 에서 프로필 수정 | KC 에서 비밀번호 | 신규 사용자 |
|---|---|---|---|
| READ_ONLY | 400 `error-user-attribute-read-only` | 400 "Can't reset password as account is read only" | (syncRegistrations 와 무관) 불가 |
| WRITABLE | LDAP 속성에 쓴다(cn 등) | LDAP `userPassword` 에 쓴다. **평문으로 전달**되어 slapd 가 ppolicy hash 를 안 하면 평문 저장 | `syncRegistrations=true` 면 LDAP 에 entry 생성, 삭제도 LDAP 로 |
| UNSYNCED | KC 로컬 사본만 바뀜(LDAP 그대로) | 로컬 credential 생성(DB 1행), 이후 **로컬 비밀번호가 LDAP 비밀번호를 가린다**(LDAP 비밀번호는 400) | 로컬만 |

### 매퍼
- `group-ldap-mapper`(ou=groups 의 groupOfNames → KC 그룹 + 멤버십, `POST /user-storage/{id}/mappers/{m}/sync?direction=fedToKeycloak` 으로 그룹 import), `role-ldap-mapper`(같은 entry 를 realm 역할로), `user-attribute-ldap-mapper`(`always.read.value.from.ldap=true` 면 조회 때마다 LDAP 값). READ_ONLY 그룹 매퍼라도 KC 쪽에서 그룹을 **더하는** 건 되고(LDAP member 는 안 바뀜) LDAP 에서 온 멤버십을 빼는 건 400 "Not possible to delete LDAP group mappings as mapper mode is READ_ONLY".

### LDAP 다운
- import 된 사용자 조회·UNSYNCED 로컬 비밀번호 로그인은 LDAP 없이 바로 된다. LDAP 비밀번호 로그인은 연결 타임아웃(5초) 뒤 `StorageUnavailableException` → **500 unknown_error**(401/400 이 아니다). 없는 사용자 검색은 빈 결과.

### 캐시
- `cachePolicy` DEFAULT 는 import 를 꺼도 사용자 캐시에 남아 LDAP 변경이 안 보인다(`POST /clear-user-cache` 또는 NO_CACHE/EVICT_*). import 된 사본은 캐시를 지워도 DB 값이므로 sync 나 `always.read.value.from.ldap` 매퍼가 필요하다.

## 헷갈렸던 점 / 함정
- `userObjectClasses` 에 `posixAccount` 를 넣으면 WRITABLE 신규 생성이 "object class 'posixAccount' requires attribute 'uidNumber'"(65) 로 실패 → MUST 속성이 있는 objectClass 는 매퍼로 채우거나 빼야 한다.
- 실패한 테스트가 provider 를 남기면 다음 provider 와 같은 사용자가 겹쳐 `f:` id 와 409 "email already exists" 가 섞인다 → provider 는 context manager 로 반드시 지운다.
- 비밀번호 틀림은 direct grant 400 `Invalid user credentials`(06장의 401 과 다르게 이 realm/클라이언트 조합에선 400) 이고 LDAP 다운은 500.
- ldap 주제의 서버(13890) 와 포트가 겹치지 않게 13990 으로 띄웠다. Keycloak 컨테이너는 `ldap://openldap:389`.

## 오해 → 실제
- 오해: import 를 끄면 사용자는 Keycloak DB 에 없다 → 실제: 맞다(행 0, id `f:…`). 단 세션·동의 같은 부수 데이터는 DB 에 남고, full sync 를 돌려도 import 되지 않는다.
- 오해: READ_ONLY 면 KC 에서 그룹 멤버십도 못 바꾼다 → 실제: 추가는 KC 로컬에만 되고, LDAP 에서 온 멤버십 삭제만 막힌다.
- 오해: LDAP 가 죽으면 LDAP 사용자 로그인이 401 로 빨리 실패한다 → 실제: 5초 타임아웃 뒤 500.
- 오해: WRITABLE 비밀번호 변경은 해시돼 저장된다 → 실제: Keycloak 은 평문을 보내고 해시는 LDAP 서버(ppolicy `olcPPolicyHashCleartext`) 몫이다.

## 대응 테스트
- [tests/test_09_ldap_federation.py](../tests/test_09_ldap_federation.py) (`docker compose --profile ldap up -d --wait`)

## 참고
- https://www.keycloak.org/docs/latest/server_admin/#_ldap (LDAP/AD 연합, editMode, sync, 캐시)
- https://www.keycloak.org/docs/latest/server_admin/#_ldap_mappers (매퍼)
- https://www.keycloak.org/docs/latest/server_admin/#_user-storage-federation (User storage SPI 개요)
- https://www.keycloak.org/docs-api/latest/rest-api/index.html#_user_storage_provider (sync REST)
