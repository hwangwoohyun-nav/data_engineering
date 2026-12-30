# 10. Authorization Services

**한 줄 요약**: 역할 하나로 "누가" 를 가르던 것을 "무엇(resource)에 대해 어떤 행위(scope)를" 까지 중앙에서 결정하게 해 주는 Keycloak 의 인가 엔진(UMA 2.0 기반). 클라이언트를 resource server 로 만들고 resource/scope/policy/permission 을 등록하면, 앱은 사용자 토큰으로 RPT(requesting party token) 를 받아 `authorization.permissions` 클레임이나 `response_mode=decision` 의 true/false 로 판단한다. 결정 전략이 **permission 안(정책들)** 과 **resource server 전체(같은 리소스에 걸린 permission 들)** 두 층이라 하나가 거부하면 전체가 거부되기 쉽다.

## 핵심 개념

### 모델
- `authorizationServicesEnabled=true` 인 클라이언트 = resource server. `/admin/realms/{r}/clients/{id}/authz/resource-server` 아래에 `resource`, `scope`, `policy/<type>`, `permission/scope|resource`, `policy/evaluate`, `settings`(export). 26.8 은 기본 리소스/정책이 없다.
- resource: name/type/uris/scopes/owner(기본 resource server, `owner: {id: user}` 로 사용자 소유)/`ownerManagedAccess`(UMA 공유 대상). scope: read/write 같은 행위.
- policy(조건): `role`(required=false 면 하나만), `user`, `group`(extendChildren), `client`, `client-scope`, `time`(notBefore 등), `regex`(클레임 패턴), `aggregate`(정책 묶음), `resource`/`scope` 는 permission 의 내부 타입. 각 정책에 `logic` POSITIVE/NEGATIVE. JS 정책은 `scripts` preview 기능 없이는 404.
- permission: 어떤 resource(또는 `resourceType`)/scope 를 어떤 policy 들이 지키는지. `decisionStrategy` UNANIMOUS(기본)/AFFIRMATIVE/CONSENSUS.

### RPT 받기
- `POST /token` `grant_type=urn:ietf:params:oauth:grant-type:uma-ticket&audience=<rs clientId>` + 사용자 access token(bearer). 응답 `access_token`(aud=resource server, azp=원래 클라이언트, `authorization.permissions=[{rsname, rsid, scopes}]`), `upgraded`.
- `response_mode=permissions`(목록만) / `decision`(`{"result": true}`), `permission=doc:1#read`(여러 개 반복 가능; 되는 것만 부분 허용), `doc:1`(리소스 전체), `#read`(그 스코프를 가진 모든 리소스). 하나도 못 받으면 **403 `access_denied` / `not_authorized`**(빈 목록이 아니다). audience 도 ticket 도 없으면 "You must provide the issuedFor".
- introspection 에 `token_type_hint=requesting_party_token` 을 주면 `permissions`(resource_id/resource_scopes) 가 온다.
- 소유자라고 자동 허용되지 않는다(정책이나 UMA 공유 필요).

### 결정 전략 두 층 (이 장의 질문)
- 역할 정책 하나로 리소스별로 나누려면 permission 을 리소스/스코프마다 만들고 같은 정책을 붙이면 된다(정책은 재사용). 예: `doc:1 read` ← viewers-or-editors, `doc:1 write` ← only-editors, `doc:1 delete` ← only-editors + time(UNANIMOUS → 둘 다 통과해야).
- resource server `decisionStrategy` 가 UNANIMOUS 면 같은 리소스에 걸린 **모든 permission** 이 허용해야 한다. `resourceType=urn:api:doc` 권한("carol 만") 을 하나 추가하자 alice 의 doc:1 read/write 가 통째로 거부됐다. AFFIRMATIVE 로 바꾸면 하나만 허용해도 된다(carol 이 doc:1 전부). `policyEnforcementMode=DISABLED` 는 전부 허용, `PERMISSIVE` 는 정책이 없는 리소스만 허용.
- **typed resource permission**: resource server 소유 리소스(doc:1, type urn:api:doc) 의 permission 은 같은 type 의 사용자 소유 리소스에 상속된다. 전체 목록(`permission` 없음) 엔 안 나오지만 `#read` 나 ticket 으로 물으면 나온다. 사용자 소유 리소스를 `permission=doc:2#read` 로 이름 지정하면 "Resource with id [doc:2] does not exist".

### 평가 API
- `POST …/policy/evaluate {userId, clientId, resources:[{name, scopes}], entitlements}` → 리소스에 걸린 모든 permission 과 그 안의 policy 별 PERMIT/DENY. `entitlements=true` 면 사용자가 받을 수 있는 전부. 단 `clientId` 로 평가하므로 client 정책은 통과한 것처럼 보일 수 있다(실제 RPT 는 토큰의 azp).

### UMA
- PAT = resource server 의 client_credentials 토큰(역할 `uma_protection`). `.well-known/uma2-configuration` 에 `resource_registration_endpoint`(`/authz/protection/resource_set`; `?uri=`, `?matchingUri=true&uri=`(URI 패턴 `/docs/1/*`), `?name=`, `deep=true`) 와 `permission_endpoint`(`/authz/protection/permission` → ticket JWT: permissions, aud=realm, 5분).
- protection API 로 만든 리소스는 `owner` 를 줘도 resource server 소유가 된다(사용자 소유는 admin API).
- 사용자 소유 `ownerManagedAccess` 리소스에 ticket 으로 요청하면 거부 대신 **403 `request_submitted`** 와 함께 ticket 이 남는다(`GET …/permission/ticket?resourceId&granted=false`). 승인은 (1) 소유자가 account API(`PUT /account/resources/{id}/permissions [{username, scopes}]`, 빈 scopes 는 회수; realm `userManagedAccessAllowed` 필요, `Accept: application/json` 없으면 콘솔 HTML) 또는 (2) resource server 가 PAT 로 `PUT …/permission/ticket {granted: true}`. 승인 뒤 RPT 에 `doc:2 read` 가 들어오고 `account/resources/shared-with-me` 에 보인다.
- PEP 패턴: 앱이 요청 URI 로 resource 를 찾고(`matchingUri`) → 사용자 토큰으로 `decision` 을 묻거나 RPT 를 받아 캐시 → 거부면 UMA 면 ticket 을 만들어 `WWW-Authenticate: UMA ticket=` 로 돌려준다.

## 헷갈렸던 점 / 함정
- resource type 권한 하나가 UNANIMOUS 아래에서 모든 doc 를 잠근다(가장 많이 헤맨 부분). type 을 공유하는 사용자 소유 리소스는 RS 리소스의 권한을 상속한다.
- `#read` 전체 조회와 전체 목록의 결과가 다르다(상속 리소스는 스코프 조회에만).
- account API 는 `Accept: application/json` 필수. `account/resources/pending-requests` 는 비어 있고 `account/resources/{id}/permissions/requests` 에 요청이 보였다.
- 평가 API 의 client 정책 PERMIT 을 믿으면 실제 RPT(app 클라이언트) 에서 거부된다.
- 거부는 403 `not_authorized`, 리소스 이름 오타/사용자 소유 리소스 이름 지정은 400 `invalid_resource`.

## 오해 → 실제
- 오해: permission 들은 서로 독립이라 하나만 허용하면 그 스코프는 허용된다 → 실제: resource server UNANIMOUS 면 같은 리소스의 다른 permission 이 거부하면 전체 거부.
- 오해: 리소스 소유자는 자동으로 자기 리소스에 접근한다 → 실제: 정책/공유 없이는 거부.
- 오해: protection API 의 `owner` 로 사용자 소유 리소스를 만든다 → 실제: 무시되고 RS 소유.
- 오해: UMA 요청은 바로 거부된다 → 실제: `request_submitted` 로 ticket 이 남고 소유자/RS 가 승인하면 열린다.

## 대응 테스트
- [tests/test_10_authorization_services.py](../tests/test_10_authorization_services.py)

## 참고
- https://www.keycloak.org/docs/latest/authorization_services/ (Authorization Services Guide: 모델, 정책, permission, decision strategy)
- https://www.keycloak.org/docs/latest/authorization_services/#_service_overview (UMA, PAT, protection API, permission ticket)
- https://www.keycloak.org/docs/latest/authorization_services/#_service_obtaining_permissions (RPT 요청 파라미터)
- https://www.keycloak.org/docs/latest/authorization_services/#_resource_typed_permission (typed resource permission)
