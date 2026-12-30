# 11 Seal: Shamir, rekey, rotate, generate-root, auto-unseal, seal 마이그레이션

한 줄 요약: **unseal 키는 "마스터(루트) 키를 되살리는 조각" 이고, recovery 키는 "마스터 키를 KMS/transit 이 풀어 주는 노드에서 사람의 승인(generate-root·rekey) 에만 쓰는 조각" 이다.** 봉인은 메모리의 마스터 키만 지우고(데이터·토큰은 그대로), rekey 는 조각을 바꾸고(옛 조각 즉시 무효), rotate 는 데이터를 암호화하는 barrier 키의 term 만 올린다(unseal 키는 그대로). Vault 2.0 부터 rekey/generate-root 엔드포인트는 토큰이 필요하다.

대응 테스트: [tests/test_11_seal_rekey_autounseal.py](../tests/test_11_seal_rekey_autounseal.py) (8개; 공용 서버의 키를 바꾸지 않도록 rekey/generate-root/마이그레이션은 호스트 임시 서버(file 저장소), auto-unseal 노드는 `--profile autounseal` 컨테이너 `127.0.0.1:18204`)

## 핵심 개념

### 세 가지 키
| 키 | 무엇 | 어디에 |
|---|---|---|
| unseal 키(Shamir 조각) | 마스터 키를 임계 개수로 복원 | `sys/unseal`, rekey/generate-root 승인 |
| barrier(암호화) 키 | 저장소의 모든 값을 암호화, keyring 에 term 별로 보관 | `sys/rotate` 로 새 term 추가. 옛 term 데이터도 읽힌다 |
| recovery 키 | auto-unseal 노드에서 "사람의 승인" 전용 | generate-root, `rekey -target=recovery`. **unseal 엔 못 쓴다**(넣어도 무시) |

### seal / unseal
- `sys/seal` 은 **sudo** 경로. 봉인되면 health 503, 루트 토큰으로도 모든 API 가 503 `Vault is sealed`. `sys/seal-status`/`sys/unseal` 만 무인증으로 동작.
- 조각은 순서 무관, `progress` 가 임계에 닿는 순간 복원. **틀린 조각은 그 순간에만 드러나며**(`failed to decrypt keys from storage`) 진행이 0 으로 리셋된다. `reset=true` 로 진행을 지울 수 있다.
- unseal 직후 잠깐(post-unseal 설정) 은 500/503 → 테스트는 `lookup-self` 200 을 기다린다.

### rekey (조각 교체, 3/2 → 5/3)
`sys/rekey/init`(shares/threshold → nonce) → `sys/rekey/update` 에 **옛 임계만큼 옛 조각 + nonce**(틀린 nonce 400 `incorrect nonce`) → 마지막 응답에 새 조각 5개. 진행 중엔 두 번 init 불가(`rekey already in progress`). 끝나면 옛 조각은 즉시 무효: 봉인 뒤 옛 조각 2개는 progress 만 오르고 새 임계(3) 에서 복원 실패. 데이터·루트 토큰은 그대로. **cancel(DELETE) 도 2.x 에선 nonce 가 필요**하다 — hvac `cancel_rekey()`/CLI `-cancel` 은 nonce 를 안 보내 400(`failed to cancel rekey: invalid request` 또는 `EOF`).

### rotate (barrier 키)
`sys/rotate` → `sys/key-status.term` +1, `encryptions` 카운터 리셋. unseal 키는 그대로(봉인했다 기존 조각으로 열린다). 자동 회전 `sys/rotate/config`: 기본 `max_operations 3865470566`(≈0.9·2³²), `interval 0`.

### generate-root (루트 토큰 재발급)
`-generate-otp`(28자) → `-init -otp=` (nonce) → 조각을 임계만큼(`-nonce=… -`, stdin) → `encoded_token`(OTP 로 XOR 됨, 그대로는 403) → `-decode -otp=` → 새 루트 토큰(policies `root`, ttl 0). 원래 루트 토큰을 폐기해도 새 것으로 운영. "루트 토큰은 쓰고 바로 폐기, 필요할 때 generate-root" 의 근거.
- **2.0 변경(CVE‑2026‑5807)**: `sys/rekey/*`, `sys/generate-root/*` 가 토큰 필요(무인증 403). 옛 동작은 HCL 최상위 `enable_unauthenticated_access = ["rekey", "generate-root"]`. 공용 서버(기본) 는 403, 임시/auto-unseal 노드엔 이 키를 넣었다.

### transit auto-unseal 노드
- 설정 `seal "transit" { address, key_name, mount_path }`, 토큰은 **`VAULT_TOKEN` 환경 변수**(또는 `token`). compose 의 `VAULT_TRANSIT_SEAL_TOKEN` 은 존재하지 않는 이름이라 토큰이 비어 403 으로 기동 실패했다 → `VAULT_TOKEN` 으로 고침. 상위 Vault 엔 `transit-seal/encrypt|decrypt/autounseal` update 만 있는 periodic 토큰.
- `operator init -recovery-shares=3 -recovery-threshold=2` → `unseal_keys_b64` 는 **빈 배열**, recovery 키 3개. 초기화 직후 이미 unsealed(마스터 키를 transit 로 감싸 저장, 기동 때 decrypt). `seal-status`: `type transit`, `recovery_seal true`, `recovery_seal_type shamir`.
- 재시작 → 자동 unseal. **상위 Vault 가 봉인된 채 재시작하면 "봉인된 채 뜨는" 게 아니라 기동 때 seal 검사(encrypt 테스트 요청) 가 503 으로 실패해 프로세스가 죽는다**(`error parsing Seal configuration … Vault is sealed`). 토큰 권한을 회수해도 같은 식으로 죽는다(403). 상위를 열고 다시 띄워야 한다 → auto-unseal 의 가용성은 상위 Vault/KMS 가용성에 묶인다.
- recovery 키로 generate-root 진행. `rekey -target=recovery` 로 recovery 조각 교체(5/3). barrier rekey(`rekey -init`) 도 되지만 조각은 **1/1 로 강제**되고 승인은 recovery 임계, 결과 `keys_base64` 는 빈 배열(새 루트 키는 seal 로 감싸 저장).

### seal 마이그레이션 (Shamir → transit → Shamir)
저장된 seal 과 설정의 seal 이 다르면 `seal-status.migration: true`, **`type` 은 설정된 seal**. 일반 unseal 은 거부되고 `operator unseal -migrate <옛 조각>` 을 임계만큼 → 열리면서 transit 으로 전환, **옛 unseal 조각이 그대로 recovery 조각이 된다**. 재시작하면 자동 unseal. 되돌리기는 seal 스탠자에 `disabled = "true"` 를 두고 재시작 → recovery 조각으로 `-migrate` → 다시 shamir(unseal 조각 = 그 recovery 조각). 데이터·토큰 변화 없음.

## 헷갈렸던 점 / 함정
- CLI 가 `~/.vault-token` 을 읽어 "토큰 없는" 실험이 깨진다 → 빈 `HOME` 으로 실행. 조각을 stdin 으로 주려면 인자로 `-`.
- hvac `Token.create` 의 orphan 인자는 `no_parent`. hvac `cancel_rekey()` 는 2.x 에서 못 쓴다(nonce).
- raft 합류 중인 노드는 `operator unseal` 이 성공해도 join 이 끝나기 전엔 sealed 로 남는다 → `scripts/up.sh` 가 상태를 확인하고 재시도하도록 고쳤다.

## 오해 → 실제
- 오해: 틀린 unseal 조각은 넣는 즉시 거부된다. → 실제: 임계에 닿을 때 복원 실패로 드러나고 진행이 리셋된다.
- 오해: rekey/generate-root 는 토큰 없이 조각만으로 진행된다. → 실제: 2.0 부터 토큰 필요(403). `enable_unauthenticated_access` 로만 옛 동작.
- 오해: rekey cancel 은 DELETE 한 번이다. → 실제: nonce 를 줘야 204. hvac/CLI 는 400.
- 오해: recovery 키를 unseal 에 넣으면 오류가 난다. → 실제: 200 에 상태만 돌아온다(무시).
- 오해: 상위 Vault 가 봉인된 동안 재시작한 auto-unseal 노드는 봉인 상태로 떠서 기다린다. → 실제: 기동 자체가 실패해 종료된다. 상위를 연 뒤 다시 띄워야 한다.
- 오해: auto-unseal 노드에선 barrier rekey 가 거부된다. → 실제: 1/1 로 강제되어 진행되고 결과 조각은 비어 있다.
- 오해: 마이그레이션 대기 중 `seal-status.type` 은 저장된 seal(shamir) 이다. → 실제: 설정된 seal(transit), `migration: true` 가 표시.
- 오해: transit seal 토큰 env 는 `VAULT_TRANSIT_SEAL_TOKEN`. → 실제: `VAULT_TOKEN`.

## 참고
- Seal/unseal 개념: https://developer.hashicorp.com/vault/docs/concepts/seal , `sys/seal`/`sys/unseal`/`sys/seal-status`: https://developer.hashicorp.com/vault/api-docs/system/seal , https://developer.hashicorp.com/vault/api-docs/system/unseal
- rekey: https://developer.hashicorp.com/vault/api-docs/system/rekey , rotate/key-status: https://developer.hashicorp.com/vault/api-docs/system/rotate , https://developer.hashicorp.com/vault/api-docs/system/key-status
- generate-root: https://developer.hashicorp.com/vault/api-docs/system/generate-root , 2.0 인증 변경(HCSEC-2026-08): https://discuss.hashicorp.com/t/hcsec-2026-08-vault-vulnerable-to-denial-of-service-via-unauthenticated-root-token-generation-rekey-operations/77345
- transit seal: https://developer.hashicorp.com/vault/docs/configuration/seal/transit , 마이그레이션: https://developer.hashicorp.com/vault/docs/concepts/seal#seal-migration
