# 04. 인증과 비밀번호

**한 줄 요약**: LDAP 인증은 **bind**(anonymous / simple DN+비밀번호 / SASL) 이고, 비밀번호는 `userPassword` 에 **스킴 접두사가 붙은 해시**(`{SSHA}`, `{ARGON2}`…) 로 저장된다. 해시는 **Password Modify 확장 연산**이 할 때만 서버가 만들고(`olcPasswordHash`), 일반 modify 는 값을 그대로 저장한다. 앱은 "서비스 계정으로 검색 → 찾은 DN 으로 bind" 패턴을 쓴다.

## 핵심 개념

- **bind 세 종류**(RFC 4513): anonymous(이름·비밀번호 없음), simple(DN + 비밀번호, 평문 전송 → 09장 TLS), SASL(EXTERNAL/DIGEST-MD5/GSSAPI…; 이 빌드는 Cyrus 플러그인이 `sasldb` 뿐이라 TCP 의 `supportedSASLMechanisms` 는 **비어 있고** ldapi 에서만 `EXTERNAL`). bind 는 연결의 인증 상태를 **바꾸는** 연산이라 같은 연결에서 다시 bind 하면 새 신원이 된다.
- **DN 은 있어도 userPassword 가 없으면 49**: ou/그룹 엔트리로는 bind 할 수 없다. 서비스 계정은 `organizationalRole`+`simpleSecurityObject`(userPassword 를 MUST 로 가진 auxiliary) 로 만든다.
- **userPassword 저장 형식**: `{SCHEME}base64`. 내장 스킴 `{SSHA}`(sha1(pw+salt)||salt 를 base64 — 파이썬으로 재계산 가능), `{SHA}`, `{SMD5}`, `{MD5}`, `{CRYPT}`; 모듈 스킴 `{ARGON2}`(argon2.la), `{SHA256}/{SHA512}/{SSHA512}`(pw-sha2.la). 스킴이 없는 값은 평문으로 비교한다(평문 저장도 bind 는 된다 = 저장소 유출 시 그대로 노출). **모르는 스킴**(`{CLEARTEXT}`, `{PLAIN}`: 이 빌드엔 없음) 은 항상 실패. 옛 스킴 값은 모듈만 있으면 계속 검증되므로 해시 교체는 "다음 비밀번호 변경 때" 일어난다.
- **modify 와 Password Modify 의 차이**: `modify userPassword` 는 **바이트를 그대로** 저장(평문이면 평문, 미리 `slappasswd` 로 해시했으면 그 해시). `conn.extend.standard.modify_password(dn, old, new)`(RFC 3062, `ldappasswd`) 는 서버가 frontend `olcPasswordHash`(기본 `{SSHA}`) 로 해시해 저장하고, `new` 를 생략하면 **서버가 비밀번호를 생성**해 응답(`result["new_password"]`) 에 돌려준다. 앱/스크립트는 passwd exop 을 쓴다.
- **self change**: ACL `to attrs=userPassword by self write` 로 사용자가 자기 비밀번호를 바꾼다. 옛 비밀번호를 같이 보내면 검증하고, 틀리면 `unwillingToPerform(53)` "unwilling to verify old password"(49 가 아니다). 남의 비밀번호는 50.
- **해시 스킴 변경**: `cn=module{0}` 에 `olcModuleLoad: argon2.la` 를 add(재시작 없이 동적 로드) → frontend `olcPasswordHash: {ARGON2}`. 이후 passwd exop 저장값이 `{ARGON2}$argon2id$…`. `slappasswd -h {ARGON2}` 는 `-o module-load=argon2` 를 줘야 한다(CLI 는 slapd 설정을 모른다).
- **compare 는 비밀번호 검증이 아니다**: `compare(dn, userPassword, 평문)` 은 저장된 바이트(octetStringMatch) 와 비교하므로 해시 저장이면 `compareFalse(5)`, 해시 값 그대로면 `compareTrue(6)`. `(userPassword=…)` 필터도 같다. 비밀번호 검증은 **bind 뿐**이다. ACL 의 `auth` 레벨은 bind 에만 쓰이고 compare 엔 모자라 익명/타인은 `insufficientAccessRights(50)`.
- **검색 뒤 bind 패턴**(앱 로그인): ① 서비스 계정(svc-grafana) 으로 bind → ② `(&(objectClass=inetOrgPerson)(uid=<입력>))` 검색(대소문자 무시) → ③ 0건이면 실패, 1건이면 **디렉터리가 돌려준 DN** 으로 사용자 비밀번호 bind → ④ 그룹/속성은 ②의 결과나 서비스 계정 연결로 읽는다. 사용자가 DN 을 직접 조립하지 않게 하고, 서비스 계정엔 읽기만 준다.
- **로그엔 비밀번호가 없다**: stats 로그 `BIND dn="…" method=128`(simple) + `RESULT err=49`. DN 유무로 계정 존재를 알 수 없게 둘 다 49.
- `olcRequires: authc`(frontend) 를 켜면 익명 연산이 `53 authentication required` 로 거부된다(rootDSE 포함 → compose 헬스체크의 `ldapsearch -x` 가 깨진다). 익명을 막으려면 보통 `olcDisallows: bind_anon` 과 ACL 을 쓴다(05장).

## 헷갈렸던 점 / 함정

- `{CLEARTEXT}` 를 접두사로 저장하면 평문도 접두사 포함도 **둘 다 bind 실패**. `slappasswd -h {CLEARTEXT}` 는 접두사 없이 평문을 출력한다.
- 서버 생성 비밀번호는 ldap3 `result["new_password"]` 에 온다(반환값은 bool).
- passwd exop 의 옛 비밀번호 검증 실패 코드는 53 이라 "49 면 로그인 실패" 로 처리하는 앱은 놓친다.

## 오해 → 실제

- **오해**: compare 로 비밀번호를 검증할 수 있다(해시여도 평문 compare 가 True).
  **실제**: 바이트 비교라 해시 저장이면 compareFalse. `test_compare_operation_on_userpassword`.
- **오해**: 틀린 옛 비밀번호로 passwd exop 하면 `invalidCredentials(49)`.
  **실제**: `unwillingToPerform(53)` "unwilling to verify old password". `test_self_password_change_checks_old_password`.
- **오해**: `olcRequires: authc` 거부 코드는 50.
  **실제**: 53. `test_require_authc_blocks_anonymous_operations`.
- 맞은 예측: SSHA 재계산, modify 평문 저장/exop 해시/서버 생성, ARGON2 동적 전환, TCP SASL 없음.

## 대응 테스트
- [tests/test_04_authentication.py](../tests/test_04_authentication.py)

## 참고
- RFC 4513 (인증 방법과 보안 메커니즘): https://www.rfc-editor.org/rfc/rfc4513
- RFC 3062 (Password Modify 확장 연산): https://www.rfc-editor.org/rfc/rfc3062
- 비밀번호 저장 (slapd-config password-hash, slappasswd): https://www.openldap.org/doc/admin26/security.html#Password%20Storage , https://www.openldap.org/software/man.cgi?query=slappasswd
- slapo-pw-argon2(5): https://www.openldap.org/software/man.cgi?query=slappw-argon2
- ldap3 modify_password: https://ldap3.readthedocs.io/en/latest/standard.html#modify-password
