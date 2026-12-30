# 06 Lease, Cubbyhole, Response Wrapping

한 줄 요약: **lease 는 "이 비밀은 언제 사라지고 누가 만들었나" 를 기록한 수명표**다. 동적 비밀·로그인 토큰은 lease 가 있어 만료/revoke/토큰 폐기/언마운트로 거둬지고, KV·cubbyhole 은 lease 가 없다. response wrapping 은 응답을 1회용 토큰의 cubbyhole 에 넣어 전달하는 것이라, 중간에서 누가 먼저 열면 **수신자의 unwrap 이 실패**해서 들키고, 열어 본 뒤 다시 감싸 보내도 `creation_path` 가 `sys/wrapping/wrap` 으로 바뀌어 들킨다.

대응 테스트: [tests/test_06_leases_wrapping.py](../tests/test_06_leases_wrapping.py) (13개, 05장의 PostgreSQL 설정 재사용)

## 핵심 개념

### lease
- 응답의 `lease_id`(`<mount>/creds/<role>/<id>`), `lease_duration`, `renewable`. KV 응답은 `lease_id ""`/`lease_duration 0` → 폐기 대상이 아니다.
- `sys/leases/lookup`(PUT, body `lease_id`): `issue_time`, `expire_time`, `ttl`, `renewable`, `last_renewal`. `LIST sys/leases/lookup/<prefix>/` 로 id 목록(값은 안 보인다).
- `sys/leases/renew`: `increment` 만큼 연장하되 **issue_time 기준 `max_ttl`** 을 넘으면 경고와 함께 잘린다. 폐기된 lease 는 `lease not found`.
- `sys/leases/revoke`(lease 하나) / `revoke-prefix`(경로 아래 전부, sudo) / `revoke-force`(백엔드 오류 무시, sudo). `revoke-force` 는 Vault 쪽 기록만 지우므로 **PG 역할이 고아로 남는다** → 수동 정리. 재시도 한도를 넘긴 lease 는 `sys/leases?type=irrevocable` 과 `sys/leases/count?type=irrevocable` 에 모인다(`type` 없이 부르면 404). `sys/leases/tidy` 는 202 비동기.
- default 정책에는 `sys/leases/lookup`·`sys/leases/renew` 가 있어 토큰이 **자기 lease 는** 조회/갱신할 수 있지만 `revoke` 는 없다.
- lease 는 만든 토큰에 매달린다: 토큰 폐기 → 그 토큰이 받은 lease 전부 폐기(동적 계정 DROP). 05장과 합치면 "자식이 만든 비밀" 중 lease 있는 것(동적 비밀, 자식 토큰) 은 사라지고 lease 없는 것(KV) 은 남는다.

### cubbyhole
- 토큰마다 따로인 KV. `cubbyhole/*` 는 default 정책에 들어 있다. 부모도, **루트도** 남의 cubbyhole 을 못 본다(경로가 요청 토큰 기준이라 루트는 자기 cubbyhole 을 볼 뿐). 토큰이 죽으면 함께 삭제되고 복구 불가.
- response wrapping 의 저장소가 바로 wrapping 토큰의 cubbyhole 이다.

### response wrapping
```
요청에 X-Vault-Wrap-TTL: 120 (CLI -wrap-ttl=120s, hvac wrap_ttl=)
→ 응답 data/auth 는 비고 wrap_info { token, accessor, ttl, creation_time, creation_path, [wrapped_accessor] }
수신자: POST sys/wrapping/lookup {token}   # 소비하지 않고 creation_path/creation_ttl 확인
        POST sys/wrapping/unwrap (X-Vault-Token: <wrapping 토큰>)  # 원래 응답. 1회
```
- wrapping 토큰: 정책 `response-wrapping`, `num_uses 1`, orphan, TTL = wrap TTL. **어떤 요청이든 이 토큰을 인증에 쓰면(거부되더라도) 1회가 소진**돼 사라진다. unwrap 외엔 쓰지 말 것.
- unwrap 은 wrapping 토큰을 헤더로 쓰거나, 권한 있는 토큰이 body `token` 으로(운영자 대행). 두 번째는 400 `wrapping token is not valid or does not exist`, TTL 지나도 같은 오류.
- `sys/wrapping/lookup` 은 인증 없이 body 토큰으로 가능(소비 안 함). `sys/wrapping/rewrap`(토큰 교체·TTL 연장, 내용·`creation_path` 유지, 옛 토큰 무효) 은 **default 정책에 없고 wrapping 토큰 자신도 못 한다** → 권한 있는 중개자가.
- `sys/wrapping/wrap` 으로 아무 JSON 이나 감쌀 수 있다. 이때 `creation_path` 는 `sys/wrapping/wrap`.
- **변조 탐지**: 수신자는 `lookup` 으로 `creation_path` 가 기대한 경로(예: `auth/approle/role/x/secret-id`, `<kv>/data/db`) 인지 확인한다. 중간자가 unwrap 후 `sys/wrapping/wrap` 으로 다시 감싸면 경로가 달라지고, 원래 토큰을 그대로 넘겼다면 수신자의 unwrap 이 실패한다. 어느 쪽이든 들킨다.
- auth 응답(토큰 생성/로그인) 을 감싸면 `wrapped_accessor` 가 와서 unwrap 하지 않고도 안의 토큰을 폐기/추적할 수 있다.
- CLI: `vault kv get -wrap-ttl=60s …` → `vault unwrap <token>`(두 번째는 rc 2).

## 헷갈렸던 점 / 함정
- PG 권한 정리: superuser 의 `REVOKE` 는 "소유자 명의" 로 실행돼 **관리자 역할(mgr) 이 부여한 권한엔 효과가 없다**. 고아 역할은 권한을 준 역할로 접속해 REVOKE 하거나 상위 grant 를 `CASCADE` 로 거둬야 DROP 된다.
- 픽스처 순서: PG 역할 정리를 마운트 해제(lease 폐기 → DROP) 보다 **뒤에** 돌려야 한다. 먼저 지우면 revocation statement 가 `role does not exist` 로 실패해 언마운트가 막힌다. `reg.add` 에 먼저 등록하면 나중에 돈다.
- `sys/leases/count` 는 `type=irrevocable` 전용이다.

## 오해 → 실제
- 오해: `sys/wrapping/rewrap` 은 lookup 처럼 토큰 없이 body 토큰으로 된다. → 실제: 403. 인증된 토큰에 `sys/wrapping/rewrap` 권한이 있어야 하고(default 에 없음) wrapping 토큰 자신으로도 안 된다.
- 오해: wrapping 토큰으로 다른 요청을 보내면 403 만 나고 토큰은 남는다. → 실제: 거부되면서도 1회 사용이 소진돼 **토큰이 사라진다**. 이후 lookup/unwrap 모두 실패.
- 오해: unwrap 뒤 wrapping 토큰은 즉시 lookup 에서 사라진다. → 실제: 01장 num_uses 와 같이 잠깐 뒤 비동기로 사라진다(`wait_for`).
- 오해: `sys/leases/count` 는 전체 lease 수를 준다. → 실제: `type=irrevocable` 없이는 404.

(그 외 — revoke-prefix 일괄 폐기, revoke-force 뒤 고아 역할, 루트도 못 보는 cubbyhole, 1회용 unwrap·만료, creation_path 변조 탐지, 토큰 폐기 → lease 연쇄 — 는 예측대로였다.)

## 참고
- lease 개념: https://developer.hashicorp.com/vault/docs/concepts/lease
- `sys/leases` API: https://developer.hashicorp.com/vault/api-docs/system/leases
- cubbyhole: https://developer.hashicorp.com/vault/docs/secrets/cubbyhole
- response wrapping 개념: https://developer.hashicorp.com/vault/docs/concepts/response-wrapping , API: https://developer.hashicorp.com/vault/api-docs/system/wrapping-unwrap (lookup/rewrap/wrap 도 같은 섹션)
