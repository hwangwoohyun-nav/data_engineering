# 04 인증 메서드와 Identity: userpass, AppRole, entity/alias/group

한 줄 요약: **인증 메서드는 "증명 → 토큰" 변환기이고, Identity 는 그 토큰들이 누구의 것인지 묶는 층이다.** 로그인하면 (alias → entity) 가 자동으로 만들어지고, 사람(userpass) 과 앱(AppRole) 을 한 entity 의 두 alias 로 묶으면 둘 다 같은 `entity_id` 와 같은 entity/group 정책(`identity_policies`) 을 받는다. identity 정책은 토큰에 복사되지 않고 **요청마다 평가**되므로 entity/group 을 고치면 이미 발급된 토큰에 즉시 반영된다.

AppRole 의 secret_id 가 비밀번호와 다른 점: 서버가 만들어 주고(pull), 사용 횟수(`secret_id_num_uses`)·수명(`secret_id_ttl`)·출발지(`secret_id_bound_cidrs`) 가 붙고, response wrapping 으로 "받는 쪽만 한 번 열 수 있게" 배달할 수 있다. 즉 사람이 외우는 비밀이 아니라 **배포 파이프라인이 흘려보내는 1회용 티켓**이다.

대응 테스트: [tests/test_04_auth_identity.py](../tests/test_04_auth_identity.py) (11개)

## 핵심 개념

### 로그인의 공통 모양
- `POST auth/<mount>/login[/<name>]` 은 **토큰 없이** 호출한다. 응답 `auth` 블록: `client_token`, `policies`(= `token_policies` ∪ `identity_policies`), `metadata`, `entity_id`, `lease_duration`.
- 토큰의 `path` 는 `auth/<mount>/login/alice`, `display_name` 은 `<mount>-alice` → 감사 로그에서 출처가 보인다.
- 실패는 400 `invalid username or password`. 없는 사용자도 같은 메시지(존재 여부를 숨긴다).
- 인증 마운트 tune 의 `max_lease_ttl` 이 로그인 토큰 TTL 상한(사용자 `token_ttl=10h` 를 줘도 2h 에서 잘리고 경고). `default_lease_ttl` 은 `token_ttl` 미지정 시 값.
- 인증 메서드를 disable 하면 그 메서드로 받은 토큰이 **전부 즉시 폐기**된다.

### AppRole
```
operator:  role 만들기(token_policies, secret_id_num_uses, secret_id_ttl, secret_id_bound_cidrs)
           role_id 읽기(고정, 공개돼도 되는 "아이디")  →  CI 이미지/설정에 굽는다
           secret-id 발급(요청마다 새 값, accessor 동봉)  →  배포 때 흘려보낸다 (가능하면 -wrap-ttl 로)
app:       POST auth/approle/login {role_id, secret_id} → 토큰
```
- `secret_id_num_uses=2` → 3번째 로그인 400 `invalid role or secret ID`(틀린 role_id 도 같은 메시지). 다 쓴 secret_id 는 accessor 목록에서도 사라진다.
- `secret_id_ttl=2s` → 지나면 거부. secret_id `metadata`(`host=worker-1`) 는 토큰 `metadata` 로 실려 감사 로그에 남는다.
- accessor 로 조회(`secret_id` 값은 안 보임)/파기(`destroy_secret_id_accessor`).
- `secret_id_bound_cidrs`: 밖에서 로그인하면 400 `source address "172.24.0.1" unauthorized by CIDR restrictions on the role`. 발급 때 `cidr_list` 는 role 의 CIDR 부분집합이어야 한다(위반은 **500**).
- `bind_secret_id=false` 면 role_id 만으로 로그인(대신 CIDR 같은 다른 제약이 하나는 있어야 한다. 하나도 없으면 **500** `at least one constraint should be enabled on the role`). `role_id` 는 `role/<name>/role-id` 로 원하는 값으로 바꿀 수 있다.
- wrapped secret_id: `generate_secret_id(wrap_ttl="60s")` → `wrap_info.token`(1회용), `creation_path` 로 어디서 만든 것인지 검증. unwrap 은 **wrapping 토큰을 `X-Vault-Token` 으로** 보낸다(토큰 없이 body 에만 넣으면 403). 두 번째 unwrap 은 400 `wrapping token is not valid or does not exist` → 중간에서 누가 먼저 열면 앱이 알아챈다(06장).

### Identity
- 첫 로그인에 entity(`entity_xxxx`) + alias(이름 = userpass 는 사용자명, AppRole 은 **role_id**, `mount_accessor` 로 어느 마운트인지) 가 자동 생성. 같은 사용자 재로그인은 같은 entity.
- 내가 만든 entity 에 alias 를 붙이면 기존 자동 entity 에서 **alias 가 옮겨온다**(다음 로그인의 `entity_id` 가 바뀐다).
- entity `policies` 와 group `policies` 는 로그인 응답의 `identity_policies` 로, 인증 메서드 role/user 의 정책은 `token_policies` 로 따로 보인다. 토큰 `lookup` 의 `policies` 엔 token_policies 만 있고 identity 쪽은 그때그때 계산.
- entity/group 정책 변경, 그룹 멤버 제거 → **이미 발급된 토큰에 즉시 적용**(토큰에 복사된 게 아니다).
- `disabled: true` entity → 로그인도 기존 토큰도 403 `permission denied`(이유를 안 알려준다). 다시 켜면 그 토큰이 살아난다. entity **삭제**는 그 entity 의 토큰을 폐기한다(비동기, `wait_for`).
- 템플릿 정책: `{{identity.entity.name}}`, `{{identity.entity.metadata.team}}`, `{{identity.entity.aliases.<accessor>.name}}`, `{{identity.groups.names.<g>.…}}` 가 경로에 치환된다. "각자 자기 경로만" 을 정책 하나로.

## 헷갈렸던 점 / 함정
- hvac `sys.unwrap(token=…)` 은 body 로 토큰을 보내는 방식이라 클라이언트 자체에 유효한 토큰이 있어야 한다. 토큰이 없는 클라이언트라면 `client(token=wrapping_token).sys.unwrap()`.
- AppRole 의 몇몇 검증 오류(제약 없음, CIDR 부분집합 위반) 가 500 으로 온다. 재시도 로직이 500 을 "서버 장애" 로 보고 반복하면 안 된다.
- `update_entity` 는 PUT 이라 `name`/`policies`/`metadata` 를 안 보내면 지워진다. 읽어서 통째로 다시 보낸다.
- 한 모듈에서 alice 의 alias 를 임시 entity 로 옮기면 그 뒤 alice 로그인의 entity 가 바뀐다. 테스트 순서 의존.

## 오해 → 실제
- 오해: wrapping 토큰을 두 번 unwrap 하면 403 이다. → 실제: 헤더 토큰으로 unwrap 하면 **400 `wrapping token is not valid or does not exist`**. (토큰 없이 body 에만 넣는 방식이 403.)
- 오해: AppRole role 검증 실패(제약 없음, CIDR 부분집합) 는 400 이다. → 실제: **500 Internal Server Error** 로 온다.
- 오해: disabled entity 는 `entity disabled` 메시지로 거부된다. → 실제: 그냥 `permission denied`.

(그 외 — 로그인 무인증·정책 합성, secret_id num_uses/ttl, 같은 사용자 같은 entity, 두 alias 한 entity 와 identity_policies 분리, group 정책 합성, 템플릿 치환, tune max TTL 잘림, entity 삭제·메서드 disable 로 토큰 폐기 — 는 예측대로였다.)

## 참고
- userpass: https://developer.hashicorp.com/vault/docs/auth/userpass , API: https://developer.hashicorp.com/vault/api-docs/auth/userpass
- AppRole: https://developer.hashicorp.com/vault/docs/auth/approle , API: https://developer.hashicorp.com/vault/api-docs/auth/approle , 권장 패턴: https://developer.hashicorp.com/vault/tutorials/auth-methods/approle-best-practices
- Identity: https://developer.hashicorp.com/vault/docs/concepts/identity , API: https://developer.hashicorp.com/vault/api-docs/secret/identity
- 템플릿 정책: https://developer.hashicorp.com/vault/docs/concepts/policies#templated-policies
- response wrapping: https://developer.hashicorp.com/vault/docs/concepts/response-wrapping
