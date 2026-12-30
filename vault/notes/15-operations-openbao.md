# 15 운영 한도와 OpenBao 비교

한 줄 요약: **Vault CE 가 주는 운영 수단은 rate limit quota·마운트 tune·remount·플러그인 카탈로그·version-history 까지이고, lease count quota·namespace·control group·HSM/managed keys·복제·Sentinel 은 Enterprise(404 "enterprise-only feature") 다.** OpenBao 2.7(MPL) 은 같은 API/hvac 코드가 그대로 돌고 namespace 를 CE 로 주는 대신 클라우드 플러그인 집합이 작다.

대응 테스트: [tests/test_15_operations_openbao.py](../tests/test_15_operations_openbao.py) (6개; OpenBao 는 `--profile openbao`, `127.0.0.1:18210` 이 없으면 그 테스트만 skip)

## 핵심 개념

### rate limit quota (`sys/quotas/rate-limit/<name>`)
- `path`(마운트/경로, 없으면 전역), `rate`(초당 요청), `interval`(기본 1s), `block_interval`(한 번 넘으면 그 동안 전부 거부), `role`/`inheritable`. 구체적 경로 쿼터가 전역보다 우선.
- 초과 시 **429** `request path "<p>": rate limit quota exceeded`, hvac 는 `RateLimitExceeded`. `sys/quotas/config` 의 `enable_rate_limit_response_headers=true` 면 `X-Ratelimit-Limit/Remaining/Reset` 가 매 응답에, `Retry-After` 는 429 에만 붙는다. `enable_rate_limit_audit_logging` 으로 거부를 감사 로그에.
- 기본 exempt 경로: `sys/health`, `sys/seal-status`, `sys/unseal`, `sys/generate-root/*`, `sys/generate-recovery-token/*` (봉인 해제는 막히면 안 되니까).
- **`sys/quotas/config` POST 는 통째 교체**: 한 필드만 보내면 exempt 목록이 `[]` 가 된다. 바꿀 땐 GET 한 전체를 다시 보낸다.

### Enterprise 전용의 모습
- `sys/quotas/lease-count/*`, `sys/namespaces/*`, `sys/license/status`, `sys/control-group/*` → **404 `{"errors":["enterprise-only feature"]}`** (403 이 아니라 404). `sys/managed-keys`(HSM/클라우드 KMS 키) 는 라우트 자체가 없다(`unsupported path`). 복제(`replication_*_mode`) 는 health 에 `disabled` 로만 보인다.
- CLI `vault namespace list` 는 404 를 `No namespaces found`(rc 2) 로 보여 Enterprise 아님이 가려진다. `X-Vault-Namespace` 헤더는 CE 에서 **무시**되고 루트로 처리된다 → Enterprise 로 옮기면 의미가 바뀐다.
- `sys/version-history`: 노드에 설치됐던 버전과 `timestamp_installed`/`previous_version`. 업그레이드 절차(문서): standby 를 먼저 새 버전으로 올려 재합류시키고 마지막에 active 를 `step-down`. raft 라면 autopilot 의 `upgrade_version` 으로 자동화(Enterprise 는 automated upgrades).

### 마운트 tune (`sys/mounts/<p>/tune`, `sys/auth/<p>/tune`)
- `default_lease_ttl`/`max_lease_ttl`: 마운트 단위 TTL. role 의 `token_ttl=1h` 가 마운트 `max_lease_ttl=90s` 를 넘으면 **90s 로 잘리고 경고** `TTL of "1h" exceeded the effective max_ttl of "1m30s"`. TTL 을 생략한 role 은 마운트 default 를 받는다. 시스템 기본(32d) 보다 긴 max 도 마운트에서 늘릴 수 있다.
- `listing_visibility=unauth`: 토큰 없이 `sys/internal/ui/mounts` 에 노출(UI 로그인 화면). `hidden` 이 기본.
- `audit_non_hmac_request_keys`/`response_keys`: 감사 로그에서 해당 **이름의 키**만 평문. 맵 키(`options`) 를 넣어도 그 안의 `cas` 는 여전히 HMAC → 안쪽 키 이름도 넣는다. 비밀 값(`data.password`) 은 계속 HMAC.
- 바꿀 수 없는 것(type/path) 이나 오타 필드를 보내도 **204 로 조용히 무시**된다. tune 결과는 `read_mount_configuration` 으로 확인한다.

### `sys/remount`
- `{"from","to"}` → `migration_id` 와 경고 "Mount move has been queued", `sys/remount/status/<id>` 가 `success` 가 될 때까지 비동기. 데이터·버전 이력은 유지, 옛 경로는 `no handler for route`(404).
- 정책 문자열은 바뀌지 않으므로 옛 경로를 가리키는 정책의 토큰은 새 경로에 403. 이미 있는 경로/자기 하위 경로로는 400.

### 플러그인 카탈로그 (`sys/plugins/catalog`)
- `detailed[].deprecation_status`: `supported`/`deprecated`/`pending removal`/`removed`. 2.2.3 내장 중 deprecated 는 `auth/pcf`, `secret/ad` 뿐. deprecated 마운트는 되지만 경고 `mount entry associated with deprecated builtin`, pending removal 은 `VAULT_ALLOW_PENDING_REMOVAL_MOUNTS` 없이는 거부(문서). 내장 버전은 `v0.27.0+builtin` 꼴이고 마운트의 `running_plugin_version` 에 보인다. 없는 타입은 `plugin not found in the catalog`.

### OpenBao 2.7.4 (dev, `--profile openbao`, `bao` CLI)
- `sys/health`, kv v2, transit(`vault:v1:` 접두사 그대로), token, approle, 정책: **같은 hvac 코드가 그대로** 돈다. 토큰 접두사는 `hvs.` 가 아니라 옛 **`s.`**.
- **namespace 가 CE**: `POST sys/namespaces/<ns>`, hvac `namespace=` → `X-Vault-Namespace`. 마운트 테이블이 네임스페이스별이고 네임스페이스 토큰은 `s.<random>.<ns id>` 로 헤더 없이도 자기 네임스페이스로 라우팅되지만 루트 경로엔 403. 삭제는 `in-progress` 비동기.
- 플러그인 집합이 작다: secret 은 `kubernetes, kv, pki, rabbitmq, ssh, totp, transit` 뿐(aws/azure/gcp/consul/nomad/terraform/ad/ldap 없음). lease-count quota 도 없음(`unsupported path`). `sys/version-history` 있음.

### 클라우드 KMS/Secrets Manager 와 비교 (테스트 없음, 정리)
- AWS Secrets Manager/GCP Secret Manager 는 "정적 비밀 저장+버전+회전 람다" 에 해당(KV v2 + 회전 스크립트). 동적 비밀(DB/클라우드 계정 발급), transit(암호화 서비스; KMS 와 겹침), PKI, 통합 인증(AppRole/k8s/OIDC) 을 한 API 로 묶는 것이 Vault 의 차별점. 반대로 Vault 는 운영(봉인/HA/업그레이드/감사 장치) 을 직접 져야 한다 → 자동 봉인 해제는 클라우드 KMS 에 의존(11장).

## 헷갈렸던 점 / 함정
- 쿼터 실험 뒤 반드시 삭제한다. 실패한 테스트가 남긴 쿼터가 다음 테스트를 429 로 깨뜨린다(모듈 `kv` 마운트 공유).
- `sys/quotas/config` 를 probe 하다 exempt 목록을 지워 버렸다. 통째 교체 의미라 되돌릴 땐 GET 한 전체를 보낸다.
- Enterprise 경로의 상태 코드는 400 이 아니라 404 다(처음 예측 400). 라우트가 "없는 것" 으로 취급된다.

## 오해 → 실제
- 오해: Enterprise 전용 기능은 400 "enterprise-only feature" 로 거부된다. → 실제: 404 (body 는 같다). managed-keys 는 `unsupported path`.
- 오해: `X-Vault-Namespace` 를 CE 에 보내면 오류. → 실제: 무시되고 루트로 처리(200).
- 오해: `audit_non_hmac_request_keys=["options"]` 면 `options.cas` 가 평문. → 실제: 안쪽 키 `cas` 도 목록에 있어야 한다.
- 오해: tune 에 모르는 필드를 보내면 400. → 실제: 204 무시.
- 오해: OpenBao 네임스페이스 토큰을 헤더 없이 쓰면 거부. → 실제: 토큰 끝의 ns id 로 라우팅돼 lookup-self 는 되고, 루트 경로(sys/mounts) 만 403.
- 오해: OpenBao 토큰도 `hvs.` 접두사. → 실제: `s.`.

(429/헤더/exempt/block_interval, lease-count·namespace Enterprise, TTL 상한 경고, listing_visibility, remount 비동기·정책 미변경, deprecated 경고, OpenBao 에 같은 hvac·namespace CE·작은 플러그인 집합은 예측대로.)

## 참고
- Resource quotas: https://developer.hashicorp.com/vault/docs/enterprise/lease-count-quotas , rate limit API: https://developer.hashicorp.com/vault/api-docs/system/rate-limit-quotas , config: https://developer.hashicorp.com/vault/api-docs/system/quotas-config
- Mount tune: https://developer.hashicorp.com/vault/api-docs/system/mounts#tune-mount-configuration , remount: https://developer.hashicorp.com/vault/api-docs/system/remount , UI mounts: https://developer.hashicorp.com/vault/api-docs/system/internal-ui-mounts
- Plugin catalog/deprecation: https://developer.hashicorp.com/vault/docs/plugins/plugin-management , https://developer.hashicorp.com/vault/docs/updates/deprecation , version-history: https://developer.hashicorp.com/vault/api-docs/system/version-history , 업그레이드: https://developer.hashicorp.com/vault/docs/upgrading
- Enterprise 기능 목록: https://developer.hashicorp.com/vault/docs/enterprise , namespaces: https://developer.hashicorp.com/vault/docs/enterprise/namespaces
- OpenBao: https://openbao.org/docs/ , namespaces: https://openbao.org/docs/concepts/namespaces/ , 플러그인 목록: https://openbao.org/docs/secrets/
