# 08 PKI secrets engine

한 줄 요약: **PKI 엔진은 CA 다.** root 마운트는 루트 키만 쥐고 중간 CA 의 CSR 에 서명만 해 주고, 중간 마운트가 실제 리프 인증서를 찍는다. 인증서 TTL 은 요청값 → role `max_ttl`(초과하면 오류 없이 잘림) → CA 만료(기본은 오류, issuer 의 `leaf_not_after_behavior=truncate` 면 잘림) 순으로 깎인다. 인증서는 lease 가 아니라서 만료는 인증서 자체에 있고, 무효화는 revoke → CRL 로만 전파된다.

대응 테스트: [tests/test_08_pki.py](../tests/test_08_pki.py) (9개, cryptography 로 체인·확장 검증, 발급 인증서로 HTTPS 서버 기동)

## 핵심 개념

### 계층 만들기
```
root 마운트:  root/generate/internal  (CN=Learn Root CA, ttl 87600h)   → 인증서만 응답, 개인키는 절대 안 나온다
inter 마운트: intermediate/generate/internal → CSR
root 마운트:  root/sign-intermediate  (csr, ttl 43800h, format=pem_bundle) → 중간 인증서(+루트)
inter 마운트: intermediate/set-signed  → 체인 완성. config/urls 로 AIA/CRL DP 설정
```
- 마운트 `max_lease_ttl` 이 기본 32일이라 CA 를 10년으로 만들려면 마운트 tune(`config={"max_lease_ttl": "87600h"}`) 이 먼저다.
- `set-signed` 에 pem_bundle(중간+루트) 을 넣으면 **루트가 키 없는 issuer 로 같이 들어온다**(`mapping` 에 key_id `""`). 이게 `ca_chain` 응답의 재료다. 루트 키는 root 마운트에만 있다.
- `generate-intermediate` 의 `issuer_name` 은 무시된다(아직 issuer 가 없다). set-signed 뒤 `issuer/<id>` 에 `issuer_name` 을 붙인다. 키가 매핑된 issuer 는 `key_id` 로 찾는다.
- `ca/pem`, `ca_chain`, `crl/pem`, `cert/<serial>` 은 **인증 없이** 읽힌다(공개 자료).

### role 과 발급
- role: `allowed_domains`, `allow_subdomains`(깊은 서브도메인 포함), `allow_bare_domains`, `allow_glob_domains`, `allow_wildcard_certificates`(기본 true), `allow_localhost`, `allow_ip_sans`, `allow_any_name`, `key_type`/`key_bits`(발급 키; `any` 면 CSR 의 키 타입을 받는다), `ttl`/`max_ttl`, `server_flag`/`client_flag`(EKU).
- `issue/<role>`: `certificate`, `private_key`(+type), `issuing_ca`, `ca_chain`[중간, 루트], `serial_number`, `expiration`(unix). `lease_id ""` → lease 가 아니다. 개인키는 Vault 에 저장되지 않아 `cert/<serial>` 엔 인증서만 있다.
- `sign/<role>`: 클라이언트가 만든 CSR 에 서명. 응답에 `private_key` 가 없다(키가 서버를 떠나지 않음). role 의 `key_type` 과 CSR 키 타입이 다르면 `role requires keys of type rsa`.
- 이름 검사: CN 과 SAN 모두 role 로 검사. 위반은 400 `common name … not allowed by this role` / `subject alternate name … not allowed by this role`.
- 리프 인증서엔 **basicConstraints 확장이 없다**(CA 가 아니라는 표시조차 안 넣음). EKU 는 `server_flag`/`client_flag` 대로.
- `config/urls` 의 `issuing_certificates`/`crl_distribution_points` 가 리프의 AIA/CRL DP 확장에 들어간다. 클라이언트가 따라갈 수 있는 URL 이어야 한다(여기선 컨테이너 내부 주소).

### TTL 이 깎이는 순서
1. 요청 `ttl` 없으면 role `ttl`(24h).
2. role `max_ttl`(72h) 초과 → **오류 없이 72h 로 발급**(토큰과 달리 경고도 없다. 인증서의 notAfter 를 봐야 안다).
3. CA 만료를 넘는 TTL → 기본(`leaf_not_after_behavior=err`) 400 `cannot satisfy request, as TTL would result in notAfter … beyond the expiration of the CA certificate`. issuer 에 `truncate` 를 주면 CA 만료 시각으로 잘라 발급, `permit` 이면 CA 보다 오래 사는(검증 안 되는) 인증서도 발급.

### revoke / CRL / tidy
- `revoke`(serial) → `revocation_time`. `crl/pem` 에 serial 이 실리고 `cert/<serial>` 에 revocation_time 이 찍힌다. 두 번 revoke 는 멱등.
- CRL 은 `config/crl` 의 `expiry`(기본 72h) 마다 갱신되며 `crl/rotate` 로 즉시 재생성. 클라이언트가 CRL 을 안 보면 revoke 는 의미가 없다 → 짧은 TTL 이 실질적 무효화 수단.
- `tidy`(비동기 202, `tidy-status` 로 `state: Finished`): `tidy_cert_store`/`tidy_revoked_certs` 로 **만료된** 인증서/revoke 항목을 저장소에서 지운다. `safety_buffer` 만큼 지난 것만.

### issuers
한 마운트에 issuer 여러 개(`root/generate` 를 또 하면 추가). `config/issuers` 의 `default` 가 `ca/pem`·`issue/` 의 기본이고 `issuer/<name>/issue/<role>` 로 특정 issuer 로 발급한다. 루트 교체(rotation) 를 같은 마운트에서 단계적으로 할 수 있는 구조.

### 실제 TLS 확인
발급 인증서(리프 + 중간 CA 를 서버 체인으로) 로 HTTPS 서버를 띄우고 `ca_chain`(루트 포함) 을 신뢰 저장소로 주면 requests 가 검증에 성공, 시스템 CA 로는 `SSLError`. `localhost`/`127.0.0.1` 은 `allow_localhost` + `allow_ip_sans` role 로.

## 헷갈렸던 점 / 함정
- "인증서 TTL 은 누가 깎나?" → role `max_ttl` 은 조용히, CA 만료는 시끄럽게(오류). 토큰 TTL 의 "경고" 와 다르다.
- hvac PKI 메서드는 대부분 `extra_params=dict` 로 넘긴다(`ttl`, `alt_names`, `ip_sans`, `issuer_name`, `format`).
- `serial_number` 는 `aa:bb:…` 16진 문자열. cryptography 의 CRL 조회는 정수 → `int(serial.replace(":", ""), 16)`.
- 서버 쪽 체인 파일엔 리프 + 중간 CA 를 넣고 루트는 클라이언트 신뢰 저장소에 두는 게 표준. 둘 다 `ca_chain` 에서 꺼낼 수 있다.

## 오해 → 실제
- 오해: 중간 마운트엔 issuer 가 하나(자기 자신) 다. → 실제: pem_bundle 로 set-signed 하면 루트도 키 없는 issuer 로 들어와 둘이다.
- 오해: `generate-intermediate` 의 `issuer_name` 이 그대로 issuer 이름이 된다. → 실제: 무시된다. set-signed 뒤 `update_issuer` 로 붙인다.
- 오해: 리프 인증서엔 `basicConstraints CA:FALSE` 가 있다. → 실제: 확장 자체가 없다.

(그 외 — 루트 개인키 비노출, 이름 제약 400, max_ttl 조용한 잘림·CA 만료 오류·truncate, CSR sign 은 키 비노출, 체인·HTTPS 검증, revoke → CRL, tidy 비동기, issuer 여러 개/default 교체, 공개 엔드포인트 무인증 — 은 예측대로였다.)

## 참고
- PKI: https://developer.hashicorp.com/vault/docs/secrets/pki , 설정 가이드(root/intermediate): https://developer.hashicorp.com/vault/docs/secrets/pki/setup
- PKI API(role/issue/sign/revoke/crl/tidy/issuers/config): https://developer.hashicorp.com/vault/api-docs/secret/pki
- 고려 사항(TTL, CRL, 저장소 비대화): https://developer.hashicorp.com/vault/docs/secrets/pki/considerations
- issuer 와 rotation: https://developer.hashicorp.com/vault/docs/secrets/pki/rotation-primitives
