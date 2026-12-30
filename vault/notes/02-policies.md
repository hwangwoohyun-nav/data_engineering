# 02 ACL 정책: capability, glob, 우선순위, 파라미터 제약, sudo

한 줄 요약: **정책은 "경로 → capability 집합" 목록이고, 요청 경로마다 가장 구체적인(가장 긴 접두사) 규칙 하나를 고른 뒤, 토큰이 가진 여러 정책의 그 결과를 합집합으로 합친다. `deny` 가 하나라도 있으면 deny, 아무 규칙도 없으면 deny.** 두 정책이 충돌하면 "넓은 허용 + 좁은 deny" 는 deny 가 이기고, 같은 경로의 허용끼리는 합쳐진다.

대응 테스트: [tests/test_02_policies.py](../tests/test_02_policies.py) (10개)

## 핵심 개념

### capability ↔ HTTP 동사
| capability | 동사 | 비고 |
|---|---|---|
| `create` | POST/PUT (대상이 **없을 때**) | 있는 키에 쓰면 update 라서 create 만으론 403 |
| `update` | POST/PUT (대상이 있을 때) | update 만으론 PATCH 불가 |
| `patch` | PATCH | KV v2 의 JSON merge patch 전용 |
| `read` | GET | 목록(LIST) 은 안 됨 |
| `delete` | DELETE | |
| `list` | LIST (= `GET ?list=true`) | KV v2 는 `metadata/` 경로에 걸어야 한다 |
| `sudo` | — | 루트 보호 경로에 추가로 필요 |
| `deny` | — | 다른 capability 를 전부 무효화 |

KV v2 는 정책 경로가 API 경로다: 값은 `<mount>/data/<key>`, 목록/메타는 `<mount>/metadata/<key>`, 삭제 관련은 `delete/`·`undelete/`·`destroy/`(03장). `vault kv get m/k` 라고 쳐도 정책은 `m/data/k` 에 걸어야 한다.

### glob
- `*` 는 **끝에서만** 접두사 glob: `apps/*` 는 `apps/a`, `apps/a/b/c` 모두 (깊이 무관) 하지만 `apps` 자체는 아니다.
- `+` 는 **정확히 한 세그먼트**: `teams/+/config` 는 `teams/x/config` 만. `teams/x/y/config`, `teams/config` 는 안 맞는다.
- 가운데 `*`(`mid/*/config`) 는 **거부되지 않지만 glob 이 아니라 글자 그대로의 `*`** 다. 조용히 아무것도 안 맞는 정책이 된다.

### 우선순위
1. 요청 경로에 대해 정책 안에서 가장 긴 접두사(가장 구체적인) 규칙 **하나**만 고른다. `data/*`(전부 허용) 와 `data/prod/*`(read) 가 있으면 `data/prod/x` 는 read 만. 상위 규칙과 **합쳐지지 않는다**.
2. 토큰이 가진 정책 여럿은 그 결과를 **합집합**한다: 정책 A 가 read, 정책 B 가 create/update 면 셋 다 된다.
3. 어느 정책이든 `deny` 가 나오면 deny. 넓은 glob 허용(정책 A `data/*` read) + 좁은 deny(정책 B `data/shared` deny) → `data/shared` 는 deny, `data/else` 는 read.
4. 어떤 규칙도 없으면 deny. `sys/capabilities-self` 가 `["deny"]` 를 돌려준다. 루트 토큰은 어떤 경로든(존재하지 않는 경로조차) `["root"]`.

`sys/capabilities-self`(default 정책에 포함) / `sys/capabilities`(다른 토큰, token 또는 accessor 로) 로 "이 토큰이 이 경로에서 뭘 할 수 있나" 를 물을 수 있다. 디버깅의 첫 수단.

### 파라미터 제약 (쓰기 본문 검사)
```hcl
path "kv/strict" {
  capabilities        = ["create", "update", "read"]
  allowed_parameters  = { "user" = [], "env" = ["dev", "stage"] }  # 키 화이트리스트, [] 는 값 무제한, "*" = [] 는 모든 키
  required_parameters = ["user"]
  denied_parameters   = { "password" = [] }                         # denied 가 allowed 보다 우선
}
```
- allowed 밖의 키, 값 목록 밖의 값, required 누락, denied 키 → 모두 403.
- **`required_parameters` 는 GET 에도 적용된다.** GET 엔 본문이 없으니 required 가 있으면 read capability 가 있어도 403. allowed/denied 만 있으면 읽기는 그대로.

### sudo
`sys/audit`, `sys/audit/*`, `sys/seal`, `sys/rotate`, `sys/raw` 같은 경로는 해당 capability 에 더해 `sudo` 가 있어야 한다(없으면 403). 01장의 `auth/token/create` + `no_parent`/`period` 도 sudo 가 필요했다. 그런데 **`auth/token/create-orphan` 은 경로에 `update` 만 있으면 된다**(문서의 sudo 목록과 달랐다). 실제 보호 여부는 `sys/capabilities-self` 가 아니라 요청으로 확인해야 한다.

### 특수 정책과 저장 API
- `root`: 내용이 없고(루트 토큰은 정책 평가를 안 한다) 수정·삭제 불가(400). `default`: 모든 토큰에 자동 부여, 삭제 불가, 수정은 가능.
- 문법 오류는 400 `failed to parse policy`, 없는 capability(`write`) 는 400 `invalid capability`.
- 이름은 **소문자로 저장**된다(`Learn-X` → `learn-x`). `sys/policies/acl/<name>`(권장) 과 옛 `sys/policy/<name>` 은 같은 것을 본다(응답 키만 `policy` vs `rules`). HCL 대신 JSON(`{"path": {"x/*": {"capabilities": [...]}}}`) 으로도 쓸 수 있다.

## 헷갈렸던 점 / 함정
- "두 정책이 충돌하면 누가 이기나?" 의 답은 **경로 선택은 정책 안에서, 합산은 정책 사이에서**. 즉 한 정책 안의 넓은/좁은 규칙은 좁은 것만 적용되고, 정책 사이에선 각자의 결과를 합친다(deny 우선).
- KV v2 에서 `create` 만 주면 "두 번째 쓰기부터 403" 이라 CI 에서 첫 실행만 성공하는 식으로 헷갈린다. 보통 `create`+`update` 를 같이 준다.
- `hvac` 의 kv v2 `patch()` 는 내부에서 read 를 먼저 하므로 `read` 도 필요하다(없으면 patch 권한이 있어도 Forbidden).

## 오해 → 실제
- 오해: `*` 를 가운데 쓰면 정책 저장이 거부된다. → 실제: 저장되고 글자 `*` 로 해석된다. `mid/*/config` 는 `mid/x/config` 에 deny.
- 오해: 파라미터 제약은 쓰기에만 걸리고 읽기는 그대로다. → 실제: `required_parameters` 는 GET 에도 걸려 read 가 403 이 된다.
- 오해: `auth/token/create-orphan` 은 sudo 경로다. → 실제: `update` 만으로 200(고아 토큰 생성). sudo 가 필요한 건 `auth/token/create` 의 `no_parent`/`period` 쪽이었다.

## 참고
- 정책 개념(문법, 우선순위, 파라미터 제약, sudo 경로): https://developer.hashicorp.com/vault/docs/concepts/policies
- `sys/policies/acl`: https://developer.hashicorp.com/vault/api-docs/system/policies
- `sys/capabilities-self`: https://developer.hashicorp.com/vault/api-docs/system/capabilities-self
- KV v2 정책 경로: https://developer.hashicorp.com/vault/docs/secrets/kv/kv-v2#acl-rules
