# 01. Realm, 사용자, 그룹, 사용자 프로필

**한 줄 요약**: 사용자 데이터의 모양은 **User Profile** 이 정한다. 선언하지 않은 속성은 Admin API 가 **오류 없이 버리고**, 기본 프로필은 `username`(3~255자) 외에 `email/firstName/lastName` 을 *사용자 역할* 에 필수로 두어 **값이 비면 로그인 때 `Account is not fully set up`** 이 난다(VERIFY_PROFILE). 임시 비밀번호·VERIFY_EMAIL 같은 required action 도 같은 메시지. brute force 잠금은 `enabled` 를 건드리지 않는 별도 상태이고, 1초 안의 연속 실패는 횟수와 무관하게 잠근다. 내보내기는 `kc.sh export`(사용자·해시·개인키 포함) 와 Admin API partial export(사용자 없음) 가 다르다.

## 핵심 개념

### Realm representation
- `id`(UUID) 와 `realm`(이름) 이 다르다. URL/`iss` 엔 이름이 쓰인다.
- 로그인 옵션 기본값: `registrationAllowed=false`, `loginWithEmailAllowed=true`, `duplicateEmailsAllowed=false`, `resetPasswordAllowed=false`, `rememberMe=false`, `verifyEmail=false`, `editUsernameAllowed=false`. **`duplicateEmailsAllowed=true` 로 바꾸면 `loginWithEmailAllowed` 가 조용히 `false` 가 된다**(이메일이 유일하지 않으면 이메일 로그인이 불가능하므로).
- 수명 기본값(새 realm): access token 300초(master 는 60초), SSO idle 1800 / max 36000, offline idle 30일. 서명 알고리즘 `RS256`, 기본 역할 `default-roles-<realm>`.
- required action 종류(`/authentication/required-actions`): `UPDATE_PASSWORD`, `VERIFY_EMAIL`, `CONFIGURE_TOTP`, `UPDATE_PROFILE`, `VERIFY_PROFILE`, `webauthn-register` … 이 기본 enabled, `TERMS_AND_CONDITIONS` 는 꺼져 있다. 사용자에 `requiredActions` 로 붙이면 다음 브라우저 로그인 때 강제되고, **direct grant(ROPC) 에선 수행할 UI 가 없어 `invalid_grant: Account is not fully set up`**(이벤트 `resolve_required_actions`) 으로 끝난다.

### User Profile (선언적 사용자 속성)
- `GET/PUT /admin/realms/{realm}/users/profile`: `attributes[]`(name, displayName, validations, permissions{view,edit}, required{roles|scopes}, annotations, group) 와 `groups[]`. 기본 4개: `username`(length 3~255, 금지 문자, IDN homograph), `email`(email, max 255, **required roles=[user]**), `firstName`, `lastName`(max 255, 금지 문자, **required roles=[user]**).
- `unmanagedAttributePolicy` 가 없으면(기본) 선언 안 한 속성은 **Admin API 가 400 을 주지 않고 그냥 버린다**(`attributes: null`, 검색 `q=dept:x` 도 0). `ENABLED`(관리자/사용자 모두) · `ADMIN_VIEW` · `ADMIN_EDIT` 로 열 수 있다. 24 이전 버전에서 넣던 임의 속성이 업그레이드 뒤 사라져 보이는 원인.
- 검증기: `options`(허용값) → `error-invalid-value`, `pattern`(+`error-message`) → 그 메시지, `length`, `email`, `integer`, `double`, `uri`, `local-date`, `person-name-prohibited-characters`, `username-prohibited-characters`, `up-username-not-idn-homograph` … 400 응답은 `{"field","errorMessage","params"}`.
- `required.roles=["admin"]` 은 관리자가 만들거나 고칠 때 필수, `["user"]` 는 사용자 자신이 편집/등록할 때 필수 — 그리고 **로그인 때 `VERIFY_PROFILE` 이 사용자 컨텍스트로 프로필을 검사** 하므로 email/firstName/lastName 이 빈 사용자는 브라우저에서 프로필 폼이 뜨고 direct grant 는 거부된다. 기존 사용자에겐 소급해 막지 않고(조회는 됨) **다음 쓰기** 때 걸린다.
- **`attributes` 가 든 PUT 은 프로필 전체 교체다**: email/firstName/lastName 도 User Profile 에선 속성이라, `{"attributes": {"dept": [...]}}` 만 보내면 세 필드가 지워지고 다음 로그인이 `Account is not fully set up` 이 된다. 속성을 고칠 땐 현재 값을 읽어 합쳐서 보낸다. `attributes` 없이 `{"firstName": "x"}` 만 보내면 그 필드만 바뀐다.
- `GET /users/{id}?userProfileMetadata=true` 로 속성 선언을 같이 받는다. `editUsernameAllowed=false` 면 username 은 read-only 라 변경 시 400 `error-user-attribute-read-only`.

### 자격 증명과 비밀번호 정책
- `PUT /users/{id}/reset-password {type: password, value, temporary}`. `temporary=true` → `requiredActions=["UPDATE_PASSWORD"]`. 저장 형식(`/users/{id}/credentials`): `credentialData={"algorithm":"argon2","hashIterations":5,"additionalParameters":{memory 7168, parallelism 1, hashLength 32, type id, version 1.3}}`, `secretData` 에 해시+salt. 26 기본은 argon2id (옛 realm 은 pbkdf2-sha512 가 남아 있을 수 있고 다음 로그인 때 재해시).
- `passwordPolicy`: `"length(8) and digits(1) and notUsername()"` 문자열. 종류는 `serverInfo.passwordPolicies`(length, maxLength, digits, lowerCase, upperCase, specialChars, notUsername, notEmail, notContainsUsername, regexPattern, passwordHistory, forceExpiredPasswordChange, hashIterations, hashAlgorithm, passwordAge, passwordBlacklist). 위반 시 관리자 reset-password 가 400 `{"error":"invalidPasswordMinLengthMessage","error_description":"Invalid password: minimum length 8."}`.
- 비밀번호가 없는 사용자/없는 사용자/틀린 비밀번호는 모두 `Invalid user credentials` (사용자 존재 여부를 응답으로 구분할 수 없게). 이벤트에는 `user_not_found` / `invalid_user_credentials` / `user_disabled`(`Account disabled` 는 응답에도 구분됨) 가 따로 남는다.

### 그룹
- 계층은 `path`(`/eng/data`) 로 식별하고 `subGroupCount` 로 자식 수를 본다. 최상위 같은 이름은 409 `Top level group named 'eng' already exists`, **다른 부모 아래 같은 이름은 허용**. 속성은 그룹에 붙지만 자식에게 상속되지 않는다(역할 매핑은 상속된다 — 06장).
- `get_group_members(parent)` 에 하위 그룹 멤버는 안 나온다(직접 멤버만). `GET /group-by-path/{path}`.

### 검색과 페이지네이션
- `search=` 는 username/email/firstName/lastName 의 **prefix** 매칭(`ed` 는 `Zed` 를 못 찾고 `*Zed*` 처럼 와일드카드로 infix). `username=`/`email=` 도 prefix, `exact=true` 로 정확 일치. `q=attr:value` 는 **선언된** 속성 검색. `first/max` 페이지, `/users/count?search=`. python-keycloak `get_users` 는 `max` 를 안 주면 100개씩 전부 가져온다.

### brute force
- `bruteForceProtected=true` + `failureFactor`(기본 30), `waitIncrementSeconds` 60, `maxFailureWaitSeconds` 900, `maxDeltaTimeSeconds` 43200(실패 간격이 이보다 길면 카운트 리셋), `quickLoginCheckMilliSeconds` 1000 / `minimumQuickLoginWaitSeconds` 60, `permanentLockout`, `maxTemporaryLockouts`, `bruteForceStrategy` MULTIPLE|LINEAR.
- 상태는 `GET /attack-detection/brute-force/users/{id}` → `numFailures, disabled, failedLoginNotBefore, numTemporaryLockouts, lastIPFailure`. 잠겨도 **사용자 `enabled` 는 true 그대로**, 응답은 똑같이 `Invalid user credentials`(이벤트 `user_temporarily_disabled`). 해제는 `DELETE` 같은 경로(또는 `/attack-detection/brute-force/users` 전체).
- **quick login**: 같은 사용자 실패가 1초 안에 두 번 오면 failureFactor 전이라도 `minimumQuickLoginWaitSeconds` 동안 잠근다. 스크립트/테스트에서 빠르게 반복 로그인하면 "3번 안 됐는데 잠겼다" 가 이것.

### 내보내기/가져오기
| | Admin API `POST /partial-export?exportClients&exportGroupsAndRoles` | `kc.sh export --realm r --file f --users same_file` |
|---|---|---|
| 사용자 | 없음 | 포함(해시된 credentials, 그룹 경로) |
| 키 | 없음(`privateKey` 없음) | **개인키 포함** |
| 클라이언트 secret | 마스킹 | 평문 |
| 실행 | 서버에 요청 | 별도 JVM. 서버가 떠 있는 컨테이너에선 `--http-port=8081 --http-management-port=9001` 처럼 포트를 바꿔야 `Address already in use` 가 안 난다. `--users` 는 파일이면 `same_file|skip`, 디렉터리면 `different_files|realm_file` |
- 같은 서버에 다른 이름으로 import(`POST /admin/realms`) 하려면 **모든 `id` 를 떼야** 한다. 안 떼면 역할/클라이언트 id 가 원본과 겹쳐 409 `Duplicate resource error`(DB `KEYCLOAK_ROLE` unique 위반). 떼고 넣으면 비밀번호 해시가 그대로 옮겨져 같은 비밀번호로 로그인되고, **JWKS 의 `kid` 까지 같다**(키 쌍 복제) — 운영 복제 때는 키 컴포넌트를 빼서 새로 만들게 한다.
- `POST /partialImport {ifResourceExists: FAIL|SKIP|OVERWRITE, users, groups, clients, roles…}` 는 기존 realm 에 더한다. 그룹엔 `path` 가 있어야 한다(없으면 500 NPE). 두 번째 실행은 `skipped`.

## 헷갈렸던 점 / 함정
- 테스트용 사용자는 **email/firstName/lastName 을 꼭 채운다**. 안 채우면 비밀번호가 맞아도 `Account is not fully set up`. `conftest.create_user` 가 채운다.
- username 2글자(`ab`) 도 400. 이름 규칙은 realm 설정이 아니라 User Profile 의 `username` 검증기.
- 연속 로그인 실험은 1.2초 간격으로. quick-login 잠금이 먼저 걸린다.
- `kc.sh export` 가 파일을 다 쓰고도 포트 충돌로 rc≠0 으로 끝날 수 있다(파일은 있음). 포트를 바꿔 깨끗하게 돌린다.

## 오해 → 실제
- 오해: `kc.sh export` 는 서버가 떠 있는 컨테이너에서 그냥 된다 → 실제: 관리 포트 충돌 `Address already in use` 로 실패. `--http-port`/`--http-management-port` 를 바꿔 준다.
- 오해: 영구 비밀번호를 주고 requiredActions 가 비면 direct grant 가 된다 → 실제: 프로필 필수 필드(email/firstName/lastName) 가 비어 있으면 VERIFY_PROFILE 때문에 여전히 `Account is not fully set up`.
- 오해: 3번 실패 전엔 잠기지 않는다 → 실제: 1초 안 2번 실패는 quick-login 으로 바로 잠긴다.
- 오해: `duplicateEmailsAllowed` 만 바뀐다 → 실제: `loginWithEmailAllowed` 가 같이 꺼진다.
- 오해: `update_user(id, {"attributes": {...}})` 는 속성만 더한다 → 실제: email/firstName/lastName 까지 지워진다(02장 탐색 중 발견).

## 대응 테스트
- [tests/test_01_realm_users_groups.py](../tests/test_01_realm_users_groups.py)

## 참고
- https://www.keycloak.org/docs/latest/server_admin/#user-profile (User Profile, unmanaged attributes, 검증기)
- https://www.keycloak.org/docs/latest/server_admin/#proc-creating-user_server_administration_guide , https://www.keycloak.org/docs/latest/server_admin/#_password-policies
- https://www.keycloak.org/docs/latest/server_admin/#password-guess-brute-force-attacks
- https://www.keycloak.org/docs/latest/server_admin/#proc-managing-groups_server_administration_guide
- https://www.keycloak.org/server/importExport (kc.sh export/import)
- https://www.keycloak.org/docs-api/latest/rest-api/#_users (search/exact/q), `#_realms_admin` (partial-export, partialImport)
