# 11. Admin REST API, 이벤트, 관리 권한

**한 줄 요약**: Admin API 는 `/admin/realms/{realm}/…` 아래의 REST 하나이고 python-keycloak/kcadm.sh 는 그 래퍼다. 26.x 는 관리 토큰이 **경량(역할 클레임 없음)** 이라 `kc-admin-api` 클라이언트 스코프가 넣는 audience 로 통하고, service account 로 쓰려면 그 스코프를 붙여야 한다. 누가 무엇을 했는지는 로그인 이벤트/관리자 이벤트로 남고, 관리 권한은 realm-management 의 역할(거칠게) 또는 admin-permissions v2(리소스 단위로) 로 나눈다. `manage-users` 만 있어도 비밀번호 재설정·삭제·역할 매핑이 된다.

## 핵심 개념

### Admin API 토큰
- `admin-cli` 로 받은 토큰: `aud = <base>/admin/realms/<realm>`, `scope` 에 `kc-admin-api`, `resource_access`/`realm_access` 없음. 스코프 `kc-admin-api` 의 `oidc-admin-api-audience-mapper` 가 audience 를 넣는다(권한은 서버가 DB 의 역할로 본다).
- service account(client_credentials) 토큰은 기본 스코프에 `kc-admin-api` 가 없어 `realm-management` 역할이 있어도 **401**. `kc.add_client_default_client_scope(client, kc-admin-api 스코프)` 뒤 200. python-keycloak 은 `KeycloakAdmin(client_id, client_secret_key, realm_name)` 로 같은 흐름.
- realm 사용자로도 Admin API 를 쓴다(`user_realm_name=realm`).

### 이벤트
- `GET/PUT /events/config`: `eventsEnabled`, `enabledEventTypes`(비면 기본 집합; 지정하면 그 타입만), `eventsExpiration`(초; 삭제는 주기 작업이라 바로 사라지지 않는다), `adminEventsEnabled`, `adminEventsDetailsEnabled`(representation 포함), `eventsListeners`(`jboss-logging`, `email`, `micrometer-user-event-metrics`, `workflow-event-listener`).
- `GET /events?type=&user=&client=&dateFrom=`: `type`, `error`, `details`(username, grant_type, token_id, …), 최신 먼저. `GET /admin-events?operationTypes=&resourceTypes=`: `operationType`(CREATE/UPDATE/DELETE/ACTION), `resourcePath`, `authDetails`(realmId/clientId/userId 는 호출자 = master 의 admin), `representation`. `DELETE /events` 와 `DELETE /admin-events` 는 따로.

### kcadm.sh
- `kcadm.sh config credentials --server … --realm master --user admin` 뒤 `get realms/<r>/users -q username=alice --fields username,enabled`, `create … -s key=value -i`(id 만 출력), `get-roles -r <r> --uusername alice`. 404 는 종료코드 1 + stderr "Resource not found for url".

### export / import
- `POST /partial-export?exportClients&exportGroupsAndRoles`: realm 설정·clients·roles·groups·components·identityProviders. **사용자 없음, secret 은 `**********`**.
- `POST /partialImport {ifResourceExists: FAIL|SKIP|OVERWRITE, users, clients, roles, groups, identityProviders}` → `{added, skipped, overwritten, results:[{action, resourceType, resourceName}]}`. FAIL 중복은 409 "already exists". 사용자는 `credentials` 까지 들어오지만 email/이름이 없으면 "Account is not fully set up".
- export 를 그대로 `POST /admin/realms` 하면 id 충돌로 409 "Duplicate resource error" → `id`/`containerId` 를 벗기면 201. 마스킹된 secret 은 새로 생성된다.

### realm-management 역할
- 역할: `realm-admin`, `manage-*`/`view-*`/`query-*`(users, clients, realm, events, identity-providers, authorization, organizations), `create-client`, `impersonation`.
- `manage-users` 만: GET users/realm(realm 은 읽기 허용), reset-password 204, DELETE user 204, realm 역할 매핑 204, logout/sessions OK. clients/roles 목록·클라이언트 생성·impersonation·events·**자기에게 realm-admin 부여** 는 403.

### admin-permissions v2
- realm `adminPermissionsEnabled=true` → `admin-permissions` 클라이언트(resource server) 가 생기고 `authorizationSchema.resourceTypes` = Users(view/manage/map-roles/impersonate/reset-password/…), Groups, Clients, Roles, Organizations.
- 10장 모델 그대로: user policy + `permission/scope {resourceType: "Users", scopes: ["view"]}`(전체) 또는 `resources: [userId]`(특정 사용자). 실험: view 전체 → 목록 OK·수정 403, alice 한 명 manage → alice PUT/reset-password 204·bob 403. 끄면 즉시 403.

### SCIM 2.0 API (26.8, 기본 기능 SCIM_API)
- realm `scimApiEnabled=true` → `/realms/<r>/scim/v2/{Users,Groups,ServiceProviderConfig,ResourceTypes,Schemas}`. 조건: (1) 그 realm 이 발급한 토큰(master 토큰은 "Bearer token required"), (2) **confidential client**(public 은 "Public client not allowed"), (3) `aud` 에 SCIM base URL(`…/realms/<r>/scim/v2`) — audience 매퍼 `included.custom.audience` 로 넣는다, (4) realm-management `view-users`(읽기)/`manage-users`(쓰기).
- Users: POST(201, meta.location)/GET(`filter=userName eq "x"`, startIndex/count)/PATCH(`active` ↔ enabled)/PUT(body 에 id)/DELETE(204 → 404). Groups: 생성은 되지만 `members` 를 주면 "Managing members on updates are not supported".

## 헷갈렸던 점 / 함정
- service account 의 401 은 역할이 아니라 audience 문제(`kc-admin-api` 스코프).
- 로그인 이벤트는 `eventsEnabled` 를 켠 뒤부터만 쌓이고 `enabledEventTypes` 를 지정하면 나머지 타입은 버려진다.
- partial export 는 사용자와 secret 이 없다. 전체 복제는 id 를 벗겨야 한다.
- `partialImport` 의 public client 는 `directAccessGrantsEnabled` 가 꺼진 채 들어온다(`unauthorized_client`).
- SCIM 은 PUT 에 `id` 가 없으면 "Invalid reference to resource", Accept/Content-Type 은 `application/scim+json`.

## 오해 → 실제
- 오해: manage-users 로는 비밀번호를 못 바꾼다(별도 권한) → 실제: 된다. 못 하는 건 클라이언트/realm/이벤트/impersonation 과 권한 상승.
- 오해: service account 에 realm-management 역할을 주면 Admin API 가 된다 → 실제: `kc-admin-api` 스코프가 없으면 401.
- 오해: partial export 로 realm 을 그대로 복제할 수 있다 → 실제: 사용자 없음, secret 마스킹, id 충돌.
- 오해: SCIM 은 master admin 토큰으로 호출한다 → 실제: 그 realm 의 confidential client 토큰 + SCIM URL audience.

## 대응 테스트
- [tests/test_11_admin_api_events.py](../tests/test_11_admin_api_events.py)

## 참고
- https://www.keycloak.org/docs-api/latest/rest-api/index.html (Admin REST API)
- https://www.keycloak.org/docs/latest/server_admin/#admin-cli (kcadm.sh)
- https://www.keycloak.org/docs/latest/server_admin/#configuring-auditing-to-track-events (이벤트)
- https://www.keycloak.org/docs/latest/server_admin/#assembly-exporting-importing_server_administration_guide (export/import, partial import)
- https://www.keycloak.org/docs/latest/server_admin/#_fine_grained_permissions (admin-permissions v2)
- https://www.keycloak.org/docs/latest/server_admin/#_scim (SCIM API)
