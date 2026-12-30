# 09. TLS

**한 줄 요약**: simple bind 는 비밀번호를 평문으로 보내므로 **ldaps(636, 처음부터 TLS)** 또는 **StartTLS(389 에서 확장 연산으로 승격)** 를 쓰고, 서버는 `olcSecurity: ssf=128` 로 평문 연산을 거부해 강제한다. 클라이언트 인증서는 `SASL EXTERNAL` 로 "인증서 subject DN = 엔트리 DN" 인 신원이 된다. 인증서 교체는 cn=config 로 재시작 없이 된다.

## 핵심 개념

- **ldaps vs StartTLS**: ldaps 는 포트 636 에 TLS 소켓으로 붙는다(ldap3 `Server(use_ssl=True, tls=Tls(...))`). StartTLS 는 평문 389 에 붙은 뒤 `conn.start_tls()`(확장 연산 `1.3.6.1.4.1.1466.20037`) 로 같은 연결을 TLS 로 바꾸고 **그 다음** bind 한다. CLI 는 `-ZZ`(실패하면 중단). 둘 다 세션은 TLS 1.3. 이미 TLS 인 연결에 start_tls 를 다시 부르면 ldap3 는 보내지도 않고 False.
- **인증서 검증**: `Tls(validate=ssl.CERT_REQUIRED, ca_certs_file=…)` 로 CA 를 신뢰해야 한다(없으면 `CERTIFICATE_VERIFY_FAILED`). 서버 인증서의 SAN(`DNS:ldap, DNS:localhost, IP:127.0.0.1`) 과 접속 이름이 맞아야 한다. CLI 는 `LDAPTLS_CACERT=…`(ldap.conf `TLS_CACERT`). 컨테이너의 CA 는 `docker cp` 로 `.ldap/ca.crt`(gitignore) 에 받는다.
- **ssf 강제**: `cn=config` 의 `olcSecurity: ssf=128`(security strength factor; TLS AES-256 은 256, ldapi 는 `olcLocalSSF` 기본 71) 을 켜면 평문 389 의 bind/검색이 `confidentialityRequired(13)` "confidentiality required" 로 거부된다 — rootDSE 익명 읽기(healthcheck) 와 **ldapi 도** 막히므로 ldapi 를 계속 쓰려면 `olcLocalSSF: 128`. `olcSecurity` 는 DB 별로도 둘 수 있고 `simple_bind=128`(simple bind 만 TLS 요구) 처럼 세분화한다. 바꾸는 작업 자체를 TLS 연결로 해야 자기 발을 안 찍는다.
- **클라이언트 인증서 → SASL EXTERNAL**: CA 로 subject `/DC=local/DC=learn/OU=people/UID=alice` 인 인증서를 서명하고, ldap3 `Tls(local_certificate_file, local_private_key_file)` + `Connection(authentication=SASL, sasl_mechanism=EXTERNAL, sasl_credentials="")` 로 bind 하면 whoami 가 `dn:uid=alice,ou=people,dc=learn,dc=local`(subject DN 을 LDAP DN 으로 뒤집은 것) 이 되고 그 엔트리의 ACL(self) 로 동작한다. 서버 `olcTLSVerifyClient: allow`(기본 `never` 는 인증서를 요청하지 않음; `try`/`demand` 는 검증 실패/부재를 거부) 면 충분. 인증서 없이 EXTERNAL 은 실패. subject 가 엔트리와 다르면 `olcAuthzRegexp` 로 매핑한다.
- **인증서 교체**: 새 파일을 두고 `olcTLSCertificateFile`/`olcTLSCertificateKeyFile` 을 modify 하면 **새 연결부터** 새 인증서(기존 연결은 유지). 같은 경로에 파일만 덮어쓰면 다시 읽지 않으므로 값을 바꾸거나(경로 교대) 재시작한다. `olcTLSProtocolMin: 3.3`(TLS1.2 이상), `olcTLSCipherSuite` 로 정책을 둔다.

## 헷갈렸던 점 / 함정

- **`olcSecurity` 를 delete 하면 성공해도 요구 사항이 메모리에 남는다**(평문 bind 가 계속 13). `ssf=0` 으로 replace 해 끈 뒤 지운다. 테스트의 finally 가 이걸 몰라 ssf=128 이 남은 채로 다음 테스트가 전부 13 으로 죽은 적이 있다. 한 modify 에 `olcLocalSSF` 삭제를 같이 묶으면 그 속성이 없을 때 전체가 실패해 더 꼬인다.
- ldap3 의 자체 호스트 이름 검사는 **IP SAN 을 못 맞춘다**("doesn't match any name in ['127.0.0.1']"; 파이썬 ssl 은 맞춘다). `localhost` 처럼 DNS SAN 으로 붙거나 `valid_names=[…]`(받아들일 이름 추가) 를 준다.
- ldap3 EXTERNAL 은 `sasl_credentials=""` 를 줘야 한다. None 이면 서버가 `saslBindInProgress(14)` 로 자격 증명을 기다린다.
- 컨테이너 안 ldap-utils 는 CA 를 모르면 `-ZZ` 가 "self-signed certificate in certificate chain" 으로 실패한다.

## 오해 → 실제

- **오해**: ldap3 `valid_names` 는 "이 이름이어야 한다" 는 제한이다.
  **실제**: 호스트 이름 외에 추가로 받아들일 이름 목록이라 없는 이름을 줘도 실패하지 않는다. `test_ldaps_requires_trusting_the_ca_and_matching_name`.
- **오해**: `olcSecurity` 속성을 지우면 요구가 풀린다.
  **실제**: 안 풀린다(ssf=0 필요). `test_security_ssf_blocks_plaintext_and_ldapi`.
- 맞은 예측: CA/이름 검증과 TLS 1.3, StartTLS 뒤 bind, ssf=128 의 13(ldapi 포함, olcLocalSSF 로 해제), 클라이언트 인증서 EXTERNAL = alice, 재시작 없는 인증서 교체.

## 대응 테스트
- [tests/test_09_tls.py](../tests/test_09_tls.py)

## 참고
- Using TLS (Administrator's Guide): https://www.openldap.org/doc/admin26/tls.html
- Security Considerations (ssf, security directive): https://www.openldap.org/doc/admin26/security.html
- slapd-config(5) olcTLS*/olcSecurity/olcLocalSSF/olcAuthzRegexp: https://www.openldap.org/software/man.cgi?query=slapd-config
- RFC 4513 (StartTLS, SASL EXTERNAL): https://www.rfc-editor.org/rfc/rfc4513
- ldap3 SSL/TLS: https://ldap3.readthedocs.io/en/latest/ssltls.html
