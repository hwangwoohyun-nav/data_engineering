# 01 토큰: service/batch, accessor, TTL/renew, 부모-자식 트리, role

한 줄 요약: **토큰은 "정책 묶음 + 수명" 이고 만든 토큰(부모) 아래 트리로 매달린다.** 부모를 폐기하면 자식·손자 토큰이 연쇄 폐기되지만, 자식이 KV 에 쓴 데이터는 남는다(사라지는 건 토큰에 매인 것: 자식 토큰, cubbyhole, lease 가 있는 동적 비밀 → 06장). TTL 은 요청값·`explicit_max_ttl`·마운트 `max_lease_ttl`(768h) 중 가장 작은 것으로 잘리고, 잘리면 오류가 아니라 **경고**가 온다.

대응 테스트: [tests/test_01_tokens.py](../tests/test_01_tokens.py) (16개)

## 핵심 개념

### service vs batch
| | service `hvs.` | batch `hvb.` |
|---|---|---|
| 저장 | 저장소에 기록(폐기·조회·accessor 가능) | 저장 안 함(암호화된 blob 자체가 토큰) |
| accessor | 있음 | `""` |
| renew | 가능(`renewable`) | 불가 |
| 자식 토큰 | 정책이 허용하면 가능 | 불가 |
| 폐기 | `revoke`/`revoke-accessor` | 없음. **만료로만** 사라진다 (`revoke` 요청은 조용히 아무것도 안 함) |
| 용도 | 일반 | 대량·짧은 수명(람다·배치 워커), 저장소 부하 없음 |

### accessor
토큰 값 없이 그 토큰을 가리키는 핸들. `lookup-accessor`(토큰 `id` 는 `""` 로 가려짐), `renew-accessor`, `revoke-accessor`, `auth/token/accessors` 목록. 운영자가 "이 토큰 끊어" 를 토큰 값 모른 채 하는 수단이자 감사 로그에 찍히는 식별자(09장).

### 정책 상속
- 자식 토큰 정책은 **부모의 부분집합**이어야 한다(`child policies must be subset of parent`, 400). 정책을 안 주면 부모 정책을 그대로 받는다(루트의 자식은 `["root"]`).
- 명시한 정책엔 `default` 가 자동으로 붙는다(`no_default_policy` 로 뺄 수 있다).
- `default` 정책에는 `auth/token/create` 가 **없다**. 자식 토큰을 만들려면 정책에 `path "auth/token/create" { capabilities = ["update"] }` 를 줘야 한다. 들어 있는 것: `lookup-self`/`renew-self`/`revoke-self`, `cubbyhole/*`, `sys/capabilities-self`, `sys/leases/renew|lookup`, `sys/wrapping/*`, `sys/tools/hash`.

### 부모-자식 트리와 폐기
- `revoke` → 자식, 손자까지 전부 폐기. KV 데이터는 남는다(KV 는 lease 가 아니다). cubbyhole 은 토큰마다 따로 있고 부모도 못 보며 토큰과 함께 사라진다.
- `revoke-orphan`(sudo) → 그 토큰만 폐기하고 자식은 `orphan: true` 로 살려 둔다.
- 고아 토큰 만들기: `no_parent`(= create 에 `no_parent`, 또는 sudo 경로 `create-orphan`) 는 **root/sudo 필요**. 일반 토큰이 하면 `root or sudo privileges required to create orphan token`(400). 또는 role 에 `orphan = true`.

### TTL 규칙
- 요청 `ttl` 없음 → 마운트 `default_lease_ttl`(시스템 기본 768h = 32일). 요청이 마운트 `max_lease_ttl`(768h) 을 넘으면 거기서 잘리고 경고. `vault read sys/auth/token/tune` 으로 본다.
- `explicit_max_ttl`: 생성 시점부터 절대 상한. renew 증분이 넘으면 `TTL of "1h" exceeded the effective max_ttl of "1m30s"; TTL value is capped accordingly` 경고와 함께 잘린다. **오류가 아니므로 클라이언트가 warnings 를 안 보면 모른다.**
- `renewable: false` → renew 가 `lease is not renewable`(400).
- 루트 토큰은 `ttl 0`, `expire_time null`. lease 가 등록돼 있지 않아 renew 하면 `invalid lease ID`.
- periodic 토큰(`period=30s`, root/sudo 또는 role): renew 할 때마다 증분과 무관하게 **period 로 리셋**, `explicit_max_ttl 0`. 갱신만 계속하면 영원히 산다(장기 데몬용. 12장 Agent 가 이걸 쓴다).
- `num_uses=N`: N 번 쓰면 폐기. `lookup-self` 도 1회로 센다(루트가 `lookup` 하는 건 아님). 마지막 사용 직후엔 루트 lookup 에 `num_uses: -1` 이 잠깐 보이고 1초 안에 사라진다(폐기는 요청 뒤 비동기).
- 만료된 토큰은 즉시 403(폐기 자체는 expiration manager 가 뒤에 한다).

### 토큰 role (`auth/token/roles/<name>`, 토큰은 `auth/token/create/<name>`)
- `allowed_policies`/`disallowed_policies`(+glob): 벗어나면 `token policies (["root"]) must be subset of the role's allowed policies`. 정책을 안 주면 allowed 전부.
- `orphan = true` 면 **sudo 없이** 고아 토큰. `renewable`, `path_suffix`(토큰 `path` 가 `auth/token/create/<role>/<suffix>` 로 찍혀 감사 로그에서 구분), `token_type`(`batch` 강제 가능).
- `token_explicit_max_ttl`: 토큰의 `explicit_max_ttl` 필드엔 **복사되지 않고(0)** TTL 을 잘라서(경고) 적용한다.
- `token_bound_cidrs`: 그 role 로 만든 토큰은 지정 대역 밖에서 오면 토큰이 맞아도 403 `permission denied`. **`auth/token/create` 엔 이 파라미터가 없다**. 모르는 파라미터는 오류가 아니라 `Endpoint ignored these unrecognized parameters` 경고로 **무시**된다.

## 헷갈렸던 점 / 함정
- 호스트에서 컨테이너로 보내는 요청의 출발지 IP 는 compose 네트워크 게이트웨이(브리지, 여기선 172.24.0.1) 다. 127.0.0.1 이 아니다. CIDR 실험은 `docker network inspect vault_default` 의 서브넷으로.
- 400(`InvalidRequest`) 와 403(`Forbidden`) 의 경계: 권한 자체가 없으면 403, 권한은 있는데 요청 내용이 규칙에 어긋나면(부분집합 위반, sudo 필요, role 정책 위반) 400. hvac 예외 클래스가 다르다.
- "잘림" 은 전부 경고다: TTL 상한 초과, 모르는 파라미터. 스크립트는 `warnings` 를 로그에 남겨야 한다.

## 오해 → 실제
- 오해: batch 토큰도 정책만 있으면 자식 토큰을 만들 수 있다. → 실제: 못 만든다(`permission denied`). 그리고 `revoke` 해도 안 사라진다. 만료가 유일한 끝이다.
- 오해: 부모 정책 위반·고아/periodic 생성 권한 부족은 403 이다. → 실제: **400** (`child policies must be subset of parent`, `root or sudo privileges required to create orphan/periodic token`). 단 sudo 경로 자체(`create-orphan`) 는 403.
- 오해: 루트 토큰 renew 는 `not renewable` 로 거부된다. → 실제: `invalid lease ID`. 루트 토큰은 lease 가 등록돼 있지도 않다.
- 오해: `token_bound_cidrs` 를 `auth/token/create` 에 주면 토큰에 묶인다. → 실제: 파라미터가 없어서 경고와 함께 **무시**되고 토큰은 어디서나 쓸 수 있다. role 의 `token_bound_cidrs` 로만 된다.
- 오해: role 의 `token_explicit_max_ttl` 은 토큰의 `explicit_max_ttl` 에 들어간다. → 실제: 0 그대로. 상한은 TTL 을 잘라서(경고) 적용된다.
- 오해: `num_uses` 를 다 쓰면 그 요청과 함께 즉시 사라진다. → 실제: 잠깐 `num_uses: -1` 상태가 보이고 비동기로 폐기된다(`wait_for`).

## 참고
- 토큰 개념: https://developer.hashicorp.com/vault/docs/concepts/tokens
- token auth API(create/roles/lookup/renew/revoke): https://developer.hashicorp.com/vault/api-docs/auth/token
- lease/TTL 개념: https://developer.hashicorp.com/vault/docs/concepts/lease
- 기본 정책(default): https://developer.hashicorp.com/vault/docs/concepts/policies#default-policy
