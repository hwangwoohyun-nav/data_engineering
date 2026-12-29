# 06. 역할·정책·권한, 봇, 토큰

**한 줄 요약**: 권한은 **Policy(= Rule 목록: resources × operations × effect allow/deny × 조건식)** 를 **Role** 에 묶어 사용자/팀에 주고, 거기에 팀 자체의 정책(Organization 의 `OrganizationPolicy`: 소유자는 전부 `isOwner()`, 소유자 없으면 소유자 지정 `noOwner()`, 누구나 `ViewAll`) 을 합쳐 평가한다. 새 사용자는 Organization 기본 역할 `DataConsumer`(설명/태그/용어/티어 편집 + 보기) 를 **상속**하고, `deny` 는 `allow` 보다 우선하며, 관리자(`isAdmin`) 는 정책을 타지 않는다. Bot 은 `isBot` 사용자 + JWT 인증 메커니즘을 Bot 엔티티로 감싼 것이고 토큰을 재발급/폐기하면 옛 토큰은 즉시 401 이다.

## 핵심 개념

### 모델
- `Rule {name, resources: ["table"|"All"...], operations: ["EditDescription", "Delete", "ViewAll", "All"...], effect: allow|deny, condition?: "isOwner()"}`. 리소스별 가능한 operation 은 `GET /policies/resources`, 조건 함수는 `GET /policies/functions`(`isOwner`, `noOwner`, `matchAnyTag`, `matchAllTags`, `matchTeam`, `inAnyTeam`, `hasAnyRole`, `hasDomain`, `matchAnyCertification` …). 등록되지 않은 함수는 정책 생성 시 `400 Function 'nope' is not allowed in policy expressions`.
- `POST /policies {name, rules}` → `POST /roles {name, policies: [정책 이름]}` → 사용자 `PATCH /roles` 또는 팀 `defaultRoles`/`policies`.
- 기본값: Organization 팀 `defaultRoles=[DataConsumer]`, `policies=[OrganizationPolicy]`.
  | 정책 | 규칙 |
  |---|---|
  | DataConsumerPolicy | All 리소스에 `EditCertification/EditDescription/EditGlossaryTerms/EditTags/EditTier/ViewAll` allow, task/conversation 생성 |
  | DataStewardPolicy | 위 + `EditDisplayName/EditLineage/EditOwners`, `Trigger` |
  | OrganizationPolicy | `isOwner()` → All, `noOwner()` → EditOwners(테이블/대시보드 등), 전원 ViewAll |
  | TeamOnlyPolicy | `!matchTeam()` → deny All (팀 밖에선 아무것도 못 보게 할 때) |
  | DefaultBotPolicy | bot/webhook Create·Delete deny, All EditDisplayName deny, ingestionPipeline 상태 편집 allow |

### 평가 결과 (DataConsumer 사용자로 로그인해 확인)
- 사용자 생성 시 `createPasswordType: ADMIN_CREATE, password, confirmPassword` 를 주면 basic 로그인 가능. `GET /users/{id}?fields=roles,inheritedRoles` 에서 직접 역할은 없고 `inheritedRoles=[DataConsumer]`. **상속 역할은 JWT `roles` 에 실리지 않고**(`[]`), 직접 준 역할/Admin 만 실린다. 역할을 바꾸면 **다시 로그인**해야 토큰에 반영된다.
- 결과: 보기 200, 설명 PATCH 200, 삭제 `403 Principal: CatalogPrincipal{name='u'} operations [Delete] not allowed`. 소유자가 없는 테이블에 자기를 소유자로 PATCH 는 200(`noOwner()`), 소유자가 되면 삭제도 200(`isOwner()` → All). 남이 소유한 테이블의 소유자 변경은 403 `[EditOwners]`.
- 조건부 deny: 정책 `{resources: [table], operations: [EditDescription, EditTags], effect: deny, condition: "matchAnyTag('PII.Sensitive')"}` 를 역할로 주면 PII 태그가 붙은 테이블의 설명 편집이 `403 ... operation EditDescription denied by role R, policy P, rule deny-pii-desc`(어느 규칙이 막았는지 메시지에 나온다). DataConsumerPolicy 의 allow 가 있어도 **deny 가 이긴다**. 태그 없는 테이블은 허용.
- `isAdmin: true` 로 PATCH 하면 토큰 `roles` 에 `Admin` 이 들어가고 정책과 무관하게 전부 허용.

### 권한 조회/디버그 API
- 내 권한: `GET /permissions`(리소스별), `GET /permissions/table/name/{fqn}` → `permissions[]{operation, access: allow|notAllow|conditionalAllow, rule}` (어떤 규칙이 허용했는지 포함).
- 관리자 디버그: `GET /permissions/debug/evaluate?user=&resource=table&resourceId=&operation=EditOwners` → `allowed`, `finalDecision: DENIED|ALLOWED`, `evaluationSteps[]{source: TEAM_ROLE|USER_ROLE|TEAM_POLICY..., sourceEntity, policy, rule}`. `GET /permissions/debug/user/{username}` 로 사용자가 어디서 어떤 정책을 받는지.

### Bot 과 토큰
- bot 사용자: `POST /users {name, email, isBot: true, botName, authenticationMechanism: {authType: JWT, config: {JWTTokenExpiry: Unlimited|OneHour|1|7|30|60|90}}}` → 응답 `authenticationMechanism.config.JWTToken`. Bot 엔티티: `POST /bots {name, botUser: 사용자 이름}`(`provider: user`).
- 재발급 `PUT /users/generateToken/{userId} {"JWTTokenExpiry": "7"}` → 새 JWT(`isBot: true`, `roles: [DefaultBotRole]`). **옛 토큰은 즉시** `401 The given token does not match the current bot's token!`(bot 은 토큰을 하나만 가진다). 폐기 `PUT /users/revokeToken {"id"}` → 401.
- 새 bot 은 `DefaultBotRole` 이지만 Organization 소속이라 DataConsumer 를 상속해 설명 편집은 된다. DisplayName 편집/bot 생성은 DefaultBotPolicy 의 deny.
- 이 레포의 ingestion 은 `IngestionBotRole`(IngestionBotPolicy: 거의 All) 인 `ingestion-bot` 토큰을 쓴다. 운영에서는 커넥터용 bot 을 따로 만들고 필요한 operation 만 주는 것이 권장.

## 헷갈렸던 점 / 함정
- 역할 변경은 다음 로그인(토큰 발급) 부터. 기존 토큰으로는 옛 역할로 평가된다 → 테스트는 역할을 바꾼 뒤 `login()` 을 다시 한다.
- 상속 역할(팀 기본 역할) 은 JWT 에 없지만 서버가 평가 때 팀을 따라가 적용한다. JWT `roles` 만 보고 "역할이 없다" 고 판단하면 틀린다.
- PATCH 로 `/owners` 를 바꾸면 `EditOwners` 로, `/description` 은 `EditDescription` 으로 operation 이 결정된다(필드별). 한 PATCH 에 여러 필드가 섞이면 전부 허용돼야 한다.
- 403 메시지에 어떤 역할/정책/규칙이 거부했는지 나오므로 디버깅은 메시지부터.

## 오해 → 실제
- **오해**: 새 사용자의 JWT `roles` 에 `DataConsumer` 가 들어 있다.
  **실제**: `[]`. 팀에서 상속된 역할은 토큰에 실리지 않고 서버가 평가 시 적용한다 (`test_new_user_inherits_data_consumer`).
- **오해**: 관리자로 승격한 사용자의 토큰 `roles` 는 `["Admin"]` 뿐이다.
  **실제**: 직접 준 역할 + `Admin` 이 함께 실린다 (`test_admin_promotion`).
- **오해**: bot 토큰을 재발급해도 만료 전인 옛 토큰은 계속 유효하다(JWT 는 상태가 없으니).
  **실제**: 서버가 bot 의 현재 토큰과 대조하므로 옛 토큰은 즉시 401 (`test_bot_user_bot_and_token_lifecycle`).

## 대응 테스트
- [tests/test_06_roles_policies.py](../tests/test_06_roles_policies.py)

## 참고
- 공식 문서: https://docs.open-metadata.org/latest/how-to-guides/admin-guide/roles-policies , https://docs.open-metadata.org/latest/how-to-guides/admin-guide/roles-policies/authorization (평가 규칙), https://docs.open-metadata.org/latest/how-to-guides/admin-guide/bots , https://docs.open-metadata.org/latest/main-concepts/metadata-standard/schemas/entity/policies/policy
