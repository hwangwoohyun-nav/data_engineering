# 07 Transit (encryption as a service)

한 줄 요약: **Transit 은 키를 절대 밖으로 내주지 않고 암호화/복호화/서명/HMAC 만 대신 해 주는 엔진이다.** 암호문엔 `vault:v<N>:` 로 키 버전이 박혀 있어 키를 rotate 해도 옛 암호문은 그 버전으로 계속 풀린다. 못 풀게 만드는 건 rotate 가 아니라 `min_decryption_version` 을 올리는 것(그 전에 `rewrap` 으로 옮겨 둔다) 이고, 키 재료를 없애는 건 `trim`/삭제다.

대응 테스트: [tests/test_07_transit.py](../tests/test_07_transit.py) (11개)

## 핵심 개념

### 기본
- 평문은 **base64** 로 넘긴다(아니면 400 `illegal base64 data`). 암호문 `vault:v1:<base64>`. 같은 평문도 매번 다른 암호문(난수 nonce). AES-GCM 암호문 길이 = 평문 + 12(nonce) + 16(tag) → 길이는 새 나간다.
- 암호문을 1바이트라도 바꾸면 400 `cipher: message authentication failed`(AEAD). 다른 `context`/`associated_data` 로 풀어도 같은 오류.
- `read key` 에 대칭 키 재료는 절대 안 나온다(버전별 생성 시각만). 비대칭 키는 `public_key` 가 보인다 → 외부 검증 가능.
- **없는 키로 `encrypt` 하면 자동 생성된다**(기본 aes256-gcm96). encrypt 권한만 줘도 키가 생길 수 있다. `decrypt` 는 `encryption key not found`.

### 키 버전
| 설정 | 의미 |
|---|---|
| `rotate` | 새 버전 추가. 새 암호화는 최신 버전, 옛 암호문은 그대로 복호화 |
| `min_decryption_version` | 이 아래 버전 암호문은 복호화·rewrap 거부(`disallowed by policy`). encrypt 에 `key_version` 으로 지정하면 `no such key version` |
| `min_encryption_version` | 새 암호화는 이 버전 이상만(`key_version` 으로 낮추면 거부). 0 = 최신 |
| `rewrap` | 평문 노출 없이 암호문을 최신(또는 지정) 버전으로 재암호화. **min_decryption 을 올리기 전에** 저장된 암호문을 전부 rewrap 하는 게 순서 |
| `trim min_version` | 그 아래 키 재료 영구 삭제(`min_available_version`). min_decryption/min_encryption 보다 작아야 한다. 지운 뒤엔 min_decryption 을 다시 내릴 수 없다 |
| `auto_rotate_period` | 0 또는 **1h 이상**(`5m` → 400) |
| `key_version=1` 로 encrypt | 옛 버전으로도 암호화할 수 있다(min 제약 안에서) |

### 봉투 암호화 (datakey)
`datakey/plaintext/<key>` → 256-bit(`bits=128` 가능) DEK 평문 + DEK 를 KEK 로 감싼 암호문. 앱은 DEK 로 로컬에서 대용량을 암호화하고 **DEK 암호문만** 데이터 옆에 저장, 읽을 때 `decrypt` 로 DEK 를 되찾는다. `datakey/wrapped` 는 암호문만 돌려줘 생성자가 평문 DEK 를 못 본다. Vault 로 큰 데이터를 보내지 않는 유일한 방법.

### HMAC / 서명
- `hmac`: 같은 키 버전이면 결정적, `vault:v1:…`. `verify` 에 `hmac=` 로 확인(`valid: true/false`, 오류 아님). `algorithm=sha2-512` 등.
- `sign`/`verify`: ed25519, ecdsa-p256…, rsa-2048/3072/4096(`signature_algorithm=pss|pkcs1v15`). 틀린 데이터는 `valid: false`.
- 키 타입 능력: ed25519 는 서명만(`message encryption not supported for key type ed25519`), aes 는 서명 불가, RSA 는 둘 다 되지만 평문 길이 제한(넘으면 **500** `message too long for RSA key size`).
- `export/hmac-key/<key>` 로 HMAC 키를 내보내면(exportable 필요) 로컬 `hmac.new(key, msg, sha256)` 과 Vault 의 HMAC 이 일치한다 → 오프라인 검증.

### convergent / derived / AAD
- `derived=true`: 요청의 `context` 로 키를 파생. context 없으면 400 `missing 'context' for key derivation`. 테넌트/고객별 키 분리.
- `convergent_encryption=true`(derived 필수, 아니면 400 `convergent encryption requires derivation to be enabled`; hvac 는 보내기 전 `ParamValidationError`): 같은 평문+context → **같은 암호문** → 암호화된 열로 equality 검색/조인이 가능. 대신 "같은 값" 이라는 사실이 노출된다. derived 만이면 암호문은 매번 다르다.
- `associated_data`(AAD): 암호화되진 않지만 복호화 때 같은 값을 줘야 한다. 레코드 id 를 묶어 암호문 바꿔치기를 막는다.
- `batch_input`: 항목별 결과(`batch_results`). **한 항목이라도 실패하면 HTTP 400** 이지만 본문엔 성공 항목의 암호문도 다 있다(hvac 는 예외로 바꾸니 raw 로 본문을 본다).

### exportable / deletion_allowed / backup
- `exportable`, `allow_plaintext_backup` 은 **켤 수만 있고 끄는 요청은 오류 없이 무시**된다(값 그대로 true). 생성 때 정하는 게 원칙.
- export 불가 키: 400 `private key material is not exportable`. backup 은 exportable 부터 검사(**500** `exporting is disallowed on the policy`) → 그다음 `plaintext backup is disallowed on the policy`(500).
- `deletion_allowed=false`(기본) 면 삭제 400. 켜고 지우면 그 키의 암호문은 영원히 못 푼다(`encryption key not found`).
- `backup` 은 전 버전 키 재료 + 설정을 담은 base64 blob. `restore/<새이름>` 으로 다른 마운트/클러스터에 복원하면 옛 암호문이 그대로 풀린다. 같은 이름이 있으면 **500** `already exists` → `force`.

### 역할 분리 정책
수집 쪽 토큰에 `transit/encrypt/pii` 의 `update` 만 주면 암호화는 되고 `decrypt`·`keys/pii` 읽기는 403. 분석 쪽만 `decrypt`. 평문 키가 Vault 밖에 존재하지 않는 채로 "쓰기만 하는 쪽 / 읽는 쪽" 을 나눈다.

## 헷갈렸던 점 / 함정
- "키를 rotate 하면 옛 암호문은 못 읽나?" → 읽는다. 못 읽게 하려면 `min_decryption_version`. 그 전에 `rewrap`. 그다음 `trim`.
- 400 과 500 이 섞여 있다: 키 없음/base64/정책 위반/변조는 400, RSA 길이 초과·backup 정책·restore 중복은 500. 재시도 로직이 500 을 일시 장애로 보면 영원히 돈다.
- hvac 의 `encrypt_data(batch_input=…)` 은 400 이면 예외라 부분 성공 결과를 못 받는다. 배치는 requests 로.

## 오해 → 실제
- 오해: 같은 평문을 두 번 암호화하면 같은 암호문이다(convergent 아닐 때). → 실제: 다르다(nonce). 같아지는 건 convergent 키뿐.
- 오해: 배치 중 한 항목이 실패해도 200 에 항목별 오류만 온다. → 실제: **400** 인데 본문엔 성공 항목 결과가 들어 있다.
- 오해: `exportable=false`/`allow_plaintext_backup=false` 로 되돌리면 거부 오류가 난다. → 실제: 오류 없이 **무시**된다.
- 오해: 변조/AAD 불일치는 `invalid ciphertext` 다. → 실제: `cipher: message authentication failed`. (`invalid ciphertext` 는 형식 자체가 깨졌을 때.)
- 오해: RSA 평문 길이 초과, backup 정책 위반, restore 이름 충돌은 400 이다. → 실제: 500.
- 오해: min_decryption 아래 버전으로 encrypt 하면 `disallowed by policy` 다. → 실제: `no such key version`(없는 버전 취급).

## 참고
- Transit: https://developer.hashicorp.com/vault/docs/secrets/transit
- Transit API(keys/encrypt/decrypt/rewrap/datakey/hmac/sign/verify/export/backup/restore/trim): https://developer.hashicorp.com/vault/api-docs/secret/transit
- 키 타입과 능력 표: https://developer.hashicorp.com/vault/docs/secrets/transit#key-types
- convergent encryption: https://developer.hashicorp.com/vault/docs/secrets/transit#convergent-encryption
