# 12. 인증과 인가: 토큰, 사용자/그룹, 정책, 역할

**한 줄 요약**: 인증은 두 겹이다. **frontend** 는 세션 쿠키(`/logIn`, native 사용자는 `corpUserCredentials` 의 salt+hash, JaaS `user.props` 의 `datahub`) 로 사용자를 확인하고 GMS 에는 시스템 클라이언트 비밀(`__datahub_system`) 로 붙는다. **GMS** 는 `METADATA_SERVICE_AUTH_ENABLED=true` 일 때만 모든 API 에 `Authorization: Bearer <PAT>` 를 요구하고(기본 false 인 quickstart 에선 토큰을 보내도 **무시**되어 actor 가 항상 `__datahub_system`), 인가는 항상 **정책(policy)** 으로 한다: 역할(Admin/Editor/Reader) 도 정책의 actor 조건일 뿐이고, 정책 캐시는 5초마다 갱신된다.

## 핵심 개념

- **Personal Access Token**: GraphQL `createAccessToken(type PERSONAL, actorUrn, duration ONE_HOUR|ONE_DAY|…|NO_EXPIRY(기본 금지), name)` → JWT(`eyJ…`, `DATAHUB_TOKEN_SERVICE_SIGNING_KEY` 로 서명, GMS 와 system-update 가 같은 키). `listAccessTokens` 는 `ownerUrn` 필터가 있어야 하고 검색 인덱스를 보므로 비동기. `revokeAccessToken(tokenId)` 는 즉시 401. 만들 권한은 `GENERATE_PERSONAL_ACCESS_TOKENS`(기본 정책 "All Users - Base Platform Privileges" 로 모두에게).
- **GMS 인증 켜기**: `METADATA_SERVICE_AUTH_ENABLED=true` 로 GMS 를 다시 띄우면 `/health`, `/config` 만 열려 있고 `/entities`, `/aspects`, `/openapi/*`, `/api/graphql` 은 토큰 없거나 틀리면 401. 토큰이 있으면 `me` 가 토큰 주인이고 쓴 aspect 의 `createdby` 도 그 사용자. frontend 는 영향 없다(시스템 클라이언트). **재시작 직후엔 정책 캐시가 비어 유효한 토큰도 몇 초 동안 403** 이다.
- **CLI/SDK 토큰**: `DatahubClientConfig(server, token)`, `DatahubRestEmitter(gms, token=)`, CLI 는 `DATAHUB_GMS_TOKEN` 환경 변수 또는 `datahub init`(`~/.datahubenv`, `--profile`). 1.9 CLI 엔 전역 `--token` 옵션이 **없다**(rc 2).
- **native 사용자**: 관리자가 `createInviteToken(input:{roleUrn?})` → 사용자가 frontend `POST /signUp {fullName, email, password, title, inviteToken}`(username = email, `@` 가 없으면 "Email must not be empty"). 비밀번호 재설정은 `createNativeUserResetToken(userUrn)` → `POST /resetNativeUserCredentials {email, password, resetToken}`. `removeUser` 는 hard delete 라 로그인이 바로 400. `getInviteToken` 은 호출마다 새 토큰.
- **역할**: `listRoles` 의 `urn:li:dataHubRole:Admin|Editor|Reader`, `batchAssignRole(roleUrn, actors)` → 사용자의 `roleMembership` aspect. 역할은 내장 정책("Readers - Metadata Policy" 등, `editable: false`) 의 `actors.roles` 로만 의미가 있다. Reader 는 읽기만: `addTag` 는 `UNAUTHORIZED`(code 403).
- **정책**: `createPolicy(PolicyUpdateInput{type METADATA|PLATFORM, name, state ACTIVE|INACTIVE, privileges[], actors{users, groups, roles, allUsers, allGroups, resourceOwners(+resourceOwnersTypes)}, resources{filter{criteria[{field TYPE|URN|DOMAIN|TAG|…, values, condition EQUALS}]}} | allResources}})`. `dataHubPolicyInfo` aspect 로 저장되고 `authorization.defaultAuthorizer.cacheRefreshIntervalSecs=5` 뒤 반영된다(측정 ≈7초). **소유자 조건**(`resourceOwners`) 은 캐시와 무관하게 즉시: 기본 "Asset Owners - Metadata Policy" 덕에 소유자가 되는 순간 태그를 붙일 수 있다. `updatePolicy` 는 `actors` 의 Boolean 필드(`allUsers/allGroups/resourceOwners`) 를 다 줘야 한다(`Null value for NonNull`). `deletePolicy(urn)`.
- **그룹**: `createGroup(id, name)` → `urn:li:corpGroup:<id>`, `addGroupMembers(groupUrn, userUrns)` → 사용자 쪽 **`nativeGroupMembership`**(인제스천으로 온 그룹은 `groupMembership`). 정책 `actors.groups` 에 쓴다.
- **시스템 사용자** `urn:li:corpuser:__datahub_system`: frontend/actions/system-update 가 쓰는 계정. `authentication.systemClientId`. `VIEW_AUTHORIZATION_ENABLED`(`authorization.view.enabled`, 기본 false) 를 켜면 읽기(엔터티 페이지/검색) 도 정책으로 제한된다.

## 헷갈렸던 점 / 함정

- GMS 인증이 꺼진 기본 상태에선 잘못된 토큰도 200 이다. 토큰이 "먹는지" 를 기본 quickstart 에서 테스트할 수 없다.
- GraphQL 스키마 introspection 을 한 질의에 많이 넣으면 `BadFaithIntrospection` 으로 거부된다. 타입별로 나눠 묻는다.
- `signUp` 의 오류는 대부분 500(중복 사용자, 잘못된 초대 토큰) 이라 원인을 응답으로 알 수 없다.
- 정책 변경은 5초 캐시, 역할 부여도 정책 캐시를 탄다. 테스트는 `wait_for` 로 기다린다. 반면 소유권 변경은 즉시.
- GMS 를 `docker compose up -d --no-deps --wait datahub-gms` 로 다시 띄우는 데 15초쯤 걸리지만 `--wait` 가 끝나도 정책 캐시가 빈 상태라 첫 요청이 403 일 수 있다.

## 오해 → 실제

- **오해**: 인증이 꺼져 있어도 토큰을 보내면 actor 는 토큰 주인으로 기록된다.
  **실제**: 무시된다. `createdby` 는 `__datahub_system`, `me` 도 시스템 사용자. `test_pat_is_ignored_while_gms_auth_disabled`.
- **오해**: `datahub --token <PAT> get …` 으로 CLI 에 토큰을 준다.
  **실제**: 1.9 엔 `--token` 이 없다. `DATAHUB_GMS_TOKEN` 또는 `datahub init`. `test_gms_auth_required_toggle`.
- **오해**: Reader 역할을 주면 적어도 태그 정도는 붙일 수 있다.
  **실제**: Reader 정책엔 VIEW 계열만 있어 `addTag` 가 403. `test_roles_and_metadata_policies`.

## 스스로 답해볼 질문

- 정책을 만들었는데 바로 안 먹는다면? → 5초 캐시(`cacheRefreshIntervalSecs`). 소유자 조건만 즉시.
- UI 로그인은 되는데 CLI 가 401 이라면? → GMS 인증이 켜진 것. PAT 를 만들어 `DATAHUB_GMS_TOKEN` 으로.

## 대응 테스트

- [tests/test_12_auth.py](../tests/test_12_auth.py) (마지막 테스트가 GMS 를 두 번 재생성한다, 약 1분)

## 참고

- 인증 개요/개념: https://docs.datahub.com/docs/authentication , https://docs.datahub.com/docs/authentication/concepts
- 메타데이터 서비스 인증: https://docs.datahub.com/docs/authentication/introducing-metadata-service-authentication
- PAT: https://docs.datahub.com/docs/authentication/personal-access-tokens , GraphQL 토큰 관리 https://docs.datahub.com/docs/api/graphql/token-management
- 사용자 추가(초대/native): https://docs.datahub.com/docs/authentication/guides/add-users
- 인가/정책/역할/그룹: https://docs.datahub.com/docs/authorization , https://docs.datahub.com/docs/authorization/policies , https://docs.datahub.com/docs/authorization/roles , https://docs.datahub.com/docs/authorization/groups
- CLI 설정(`datahub init`): https://docs.datahub.com/docs/cli#init
