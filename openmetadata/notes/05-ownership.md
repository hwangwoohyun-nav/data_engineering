# 05. 사용자·팀·소유권·도메인·데이터 프로덕트

**한 줄 요약**: 사람(User) 은 팀 트리(`Organization > BusinessUnit > Division > Department > Group`, Group 아래는 못 둠) 에 속하고, 자산의 **소유자는 "사용자 여럿" 또는 "Group 팀 하나"** 만 허용된다(엔티티 규칙으로 강제). 소유자/도메인은 상위(database → schema → table → column) 에서 `inherited: true` 로 내려오고, 소유자를 지우면 상속값으로 떨어진다. Domain/subdomain 은 자산을 비즈니스 영역으로 묶고, Data Product 는 **자기 도메인(또는 하위) 의 자산만** 담을 수 있다.

## 핵심 개념

### 사용자와 팀
- `POST /users {name, email, teams?: [teamId], isAdmin?}`; 팀을 안 주면 `Organization` 소속. `POST /teams {name, teamType, parents?: [teamId]}`; 부모를 안 주면 `Organization`.
- 팀 유형 규칙은 서버가 400 으로 막는다: `Team X of type Group can't be of parent of team Y of type Group/Department`. `GET /teams/hierarchy?isJoinable=false` 가 트리(`children`) 를 준다.
- 팀원 추가 `PUT /teams/{id}/users` 본문은 **EntityReference 목록**(`[{"id","type":"user"}]`; id 문자열 목록은 `400 Invalid request format`), 제거 `DELETE /teams/{id}/users/{userId}`. `fields=users,userCount`. 팀을 soft delete 하면 팀원은 Organization 으로 돌아간다.

### 소유권
- `PATCH /tables/{id}` 의 `/owners` 에 `[{"id","type":"user"|"team"}]`. 규칙:
  - Group 이 아닌 팀: `400 Team of type Department can't own entities. Only Team of type Group can own entities.`
  - 팀 둘, 또는 사용자+팀: `400 errorType RULE_VIOLATION, Rule [Multiple Users or Single Team Ownership] validation failed`. 사용자 여럿은 OK.
- **상속**: database 에 소유자를 두면 자기 소유자가 없는 schema/table(및 열) 이 `owners[].inherited: true` 로 같은 소유자를 보여 준다. 자기 소유자가 있으면 그대로. 소유 팀을 지우면(soft) 상속값으로 떨어진다. 검색 인덱스에도 상속 소유자가 `inherited: true` 로 들어간다.
- 자산 목록: `GET /teams/{id}/assets`, `GET /users/{id}/assets` (소유 기준; 테이블을 소유하면 그 열 `tableColumn` 도 나온다).
- 검색: `owners` 는 **nested** 매핑이라 `{"nested": {"path": "owners", "query": {"term": {"owners.name.keyword": name}}}}` 로 걸어야 한다(그냥 `term` 은 0건). 비정규화된 `ownerDisplayName`(keyword, lowercase) 에 `match` 하거나 facet `sterms#ownerDisplayName` 을 써도 된다.
- Follower: `PUT /tables/{id}/followers` 본문은 userId 문자열, 응답은 change event(`eventType: entityUpdated`). `fields=followers`, `DELETE /tables/{id}/followers/{userId}`.

### 도메인과 데이터 프로덕트
- `POST /domains {name, domainType: Aggregate|Source-aligned|Consumer-aligned, parent?: 도메인 FQN}` → subdomain FQN `부모.자식`. 자산엔 `PATCH /domains` 로 `[{"id","type":"domain"}]`(2.x 는 복수 `domains`). database 에 도메인을 주면 하위 테이블이 `inherited: true` 로 받는다. `GET /domains/{id}/assets`, `GET /domains/assets/counts`(FQN → 수), 자식은 `fields=children`(`/domains/hierarchy` 의 `children` 은 비어 온다).
- `POST /dataProducts {name, domains: [도메인 FQN], dataProductType?, visibility?}` 뒤 `PUT /dataProducts/{name}/assets/add {"assets": [...], "dryRun": false}`. 다른 도메인의 자산은 `400 {status: failure, failedRequest[].message: Rule [Data Product Domain Validation] ...}`. 자산 쪽엔 `fields=dataProducts` 로 보인다. (POST 때 `assets` 를 같이 줘도 적용되지 않았다 → `assets/add` 를 쓴다.)

## 헷갈렸던 점 / 함정
- 소유자 PATCH 에서 `path: /owners/1` 처럼 인덱스로 추가하면 규칙 위반 뒤 `An array item index is out of range` 가 나올 수 있다. `/owners` 전체를 `replace` 하는 편이 안전하다.
- 사용자를 hard delete 하면 그 사용자가 소유한 자산은 상위 상속 소유자로 보인다(없으면 빈 목록).
- `PUT /teams/{id}/users` 는 "추가" 가 아니라 **목록 설정에 가깝다**: 기존 팀원을 빼고 새 목록만 주면 빠진 사람은 팀에서 제외된다. 기존 팀원을 포함해서 보낸다.

## 오해 → 실제
- **오해**: 소유자는 사용자든 팀이든 여럿을 섞어 둘 수 있다.
  **실제**: "사용자 여럿" 또는 "Group 팀 하나" 만 된다. 팀 둘/사용자+팀은 `RULE_VIOLATION` (`test_ownership_rules`).
- **오해**: 검색 인덱스의 `owners.name.keyword` 에 `term` 을 걸면 소유자로 필터된다.
  **실제**: `owners` 가 nested 라 0건. `nested` 쿼리나 `ownerDisplayName` 을 써야 한다 (`test_ownership_rules`).
- **오해**: `GET /domains/hierarchy` 가 subdomain 트리를 준다.
  **실제**: 최상위 도메인만 오고 `children` 은 비어 있다. 자식은 `GET /domains/{id}?fields=children` (`test_domains_and_data_products`).
- **오해**: `POST /dataProducts` 의 `assets` 로 자산을 바로 담을 수 있다.
  **실제**: 응답 `assets: null`, 목록 비어 있음. `PUT /dataProducts/{name}/assets/add` 로 넣는다.

## 대응 테스트
- [tests/test_05_ownership.py](../tests/test_05_ownership.py)

## 참고
- 공식 문서: https://docs.open-metadata.org/latest/how-to-guides/admin-guide/teams-and-users , https://docs.open-metadata.org/latest/how-to-guides/data-governance/domains-&-data-products , https://docs.open-metadata.org/latest/main-concepts/metadata-standard/schemas/entity/teams/team
