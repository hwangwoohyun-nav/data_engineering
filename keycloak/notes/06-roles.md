# 06. 역할과 권한 매핑

**한 줄 요약**: 역할은 realm 역할(전역) 과 클라이언트 역할(그 앱 전용) 두 종류이고, composite 역할·그룹·default-roles 는 모두 "역할을 간접적으로 받는 통로" 다. 토큰의 `realm_access.roles`/`resource_access.<client>.roles` 는 **effective**(간접 포함) 이고 Admin 의 `role-mappings/realm` 은 **direct** 만이다. composite 역할을 지우면 그걸 통해 받던 역할은 토큰에서 사라지지만 하위 역할 자체는 남는다. 역할은 토큰 발급 시점에 계산되므로 이미 발급된 access token 엔 반영되지 않는다.

## 핵심 개념

### 역할 종류와 기본 역할
- realm 역할: `POST /roles {name, description, attributes}`. 클라이언트 역할: `POST /clients/{uuid}/roles`. 역할 표현: `composite`, `clientRole`, `containerId`(realm id 또는 client uuid), `attributes`(토큰엔 **안 실린다**).
- 새 realm 의 역할: `default-roles-<realm>`(composite: `offline_access`, `uma_authorization`, `account.manage-account`, `account.view-profile`), `offline_access`, `uma_authorization`. realm 의 `defaultRole` 이 가리키고 새 사용자는 이 역할 하나만 direct 로 받는다.
- 그래서 아무것도 안 준 사용자의 토큰: `realm_access.roles = [default-roles-…, offline_access, uma_authorization]`, `resource_access.account.roles = [manage-account, manage-account-links, view-profile]`(`manage-account` 가 다시 `manage-account-links` 를 품은 composite).
- default-roles 에 역할을 추가하면 **기존 사용자도** 즉시 받는다(composite 이므로). 사용자별로 복사되는 게 아니다.

### Composite 역할
- `POST /roles/{name}/composites [roleReps]` 로 realm 역할과 클라이언트 역할을 섞어 품을 수 있다. 조회는 `/composites`(둘 다) 또는 `/composites/clients/{uuid}`.
- 사용자에게 composite 를 주면 토큰엔 composite 이름과 하위 역할이 모두 실린다. direct 조회(`users/{id}/role-mappings/realm`) 엔 composite 만, effective 조회(`…/realm/composite`) 엔 하위까지.
- composite 에서 하위를 빼거나 composite 역할을 **삭제**하면 다음 토큰부터 하위 역할이 빠진다. 하위 역할은 그대로 존재한다.

### 그룹 역할 매핑
- 그룹에 realm/클라이언트 역할을 매핑하면 멤버가 받고, **하위 그룹 멤버는 상위 그룹의 역할을 상속**한다. 역시 direct 엔 안 보이고 effective 와 토큰엔 보인다.
- `GET /roles/{name}/users` 는 직접 매핑된 사용자만, `GET /roles/{name}/groups` 는 매핑된 그룹.

### 토큰에 실리는 방식
- `roles` 클라이언트 스코프(기본 default) 의 매퍼 3개: `realm roles`(`oidc-usermodel-realm-role-mapper`, claim `realm_access.roles`, multivalued), `client roles`(`resource_access.${client_id}.roles`), `audience resolve`. claim 이름과 `usermodel.realmRoleMapping.rolePrefix`(예: `r_`) 를 바꾸면 `roles: ["r_analyst", …]` 처럼 평평하게 만들 수 있다.
- `fullScopeAllowed=false` 면 **scope mapping 에 있는 역할만** 실린다: realm 역할은 `clients/{uuid}/scope-mappings/realm`, 다른 클라이언트의 역할은 `scope-mappings/clients/{other}`. 자기 클라이언트의 역할은 항상 실리고, `default-roles`/`offline_access`/`account.*` 는 매핑하지 않으면 빠진다. (full scope 는 deprecated 경고가 서버 로그에 찍힌다.)

### Impersonation
- `POST /admin/realms/<r>/users/{id}/impersonation` → `{redirect, sameRealm}` + 응답 쿠키 `KEYCLOAK_IDENTITY`/`KEYCLOAK_SESSION`. 그 쿠키로 authorization endpoint 에 가면 폼 없이 그 사용자의 code 가 나오고, 토큰엔 impersonator 표시가 **없다**(이벤트 `IMPERSONATE` 의 `impersonator`/`impersonator_realm` 으로만 추적).
- realm 사용자에게 `realm-management.impersonation` 만 주면 impersonation 은 되지만 `GET /users` 는 403(`view-users` 필요). 같은 realm 안에서 impersonation 하면 **impersonator 의 세션이 끝나** 같은 토큰이 401 이 된다(master admin 은 다른 realm 이라 영향 없음).

### 리소스 서버 가드 (FastAPI)
- `HTTPBearer` → `jwt.decode(token, PyJWKClient 키, audience=client, issuer=…)` → `realm_access.roles` 또는 `resource_access[client].roles` 에 필요한 역할이 있는지. 헤더 없으면 401(fastapi 0.170; 옛 버전은 403), 서명/aud 실패 401, 역할 부족 403.
- 역할을 새로 줘도 **이미 발급된 토큰엔 없다**. 즉시성이 필요하면 짧은 수명 + refresh 또는 introspection.

### 역할 vs 그룹 vs 속성
- 역할: 앱이 검사하는 권한 단위(토큰에 실린다, 스코프 매핑 대상). 그룹: 사람을 묶는 조직 단위(역할·속성을 상속시키는 도구, 토큰엔 기본적으로 안 실림 → `groups` 매퍼). 속성: 사용자 데이터(부서·tenant 등, 매퍼로 claim). 권한 판단은 역할, 소속은 그룹, 라우팅/필터 값은 속성으로 두는 게 보통이다.

## 헷갈렸던 점 / 함정
- python-keycloak 의 `get_composite_client_roles_of_role(client_id, role_name)` 은 **클라이언트 역할**의 composites 용이다. realm 역할이 품은 클라이언트 역할은 `GET /roles/{name}/composites/clients/{uuid}` 로. 사용자에게 클라이언트 역할을 주는 메서드는 `assign_client_role`(단수).
- 역할 attribute 로 메타데이터를 토큰에 넣으려 하면 안 된다(안 실림).
- `realm roles` 매퍼를 바꾸면 realm 의 모든 클라이언트에 영향(스코프 공유). 실험 후 되돌린다.

## 오해 → 실제
- 오해: composite 역할을 지우면 하위 역할 매핑(역할 자체) 도 사라진다 → 실제: 토큰의 하위 역할만 빠지고 역할은 남는다. 사용자 direct 매핑엔 원래 composite 만 있었다.
- 오해: default-roles 는 사용자 생성 시점에 복사된다 → 실제: composite 라 기존 사용자도 바뀐 내용을 바로 받는다.
- 오해: impersonation 권한만 있어도 그 사용자 목록은 볼 수 있다 → 실제: 403(view-users 별도). 그리고 같은 realm 의 impersonation 은 impersonator 세션을 끝낸다.
- 오해: FastAPI `HTTPBearer` 는 헤더가 없으면 403 → 실제: 0.170 은 401.

## 대응 테스트
- [tests/test_06_roles.py](../tests/test_06_roles.py)

## 참고
- https://www.keycloak.org/docs/latest/server_admin/#assigning-permissions-and-access-using-roles-and-groups (역할·그룹·composite·default roles)
- https://www.keycloak.org/docs/latest/server_admin/#_role_scope_mappings (scope mapping, full scope)
- https://www.keycloak.org/docs/latest/server_admin/#_protocol-mappers
- https://www.keycloak.org/docs/latest/server_admin/#_impersonation
- https://www.keycloak.org/docs/latest/server_admin/#_roles-vs-groups (역할 vs 그룹)
- https://fastapi.tiangolo.com/reference/security/ (HTTPBearer)
