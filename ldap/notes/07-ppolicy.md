# 07. 비밀번호 정책 (ppolicy)

**한 줄 요약**: ppolicy 오버레이는 **`pwdPolicy` 엔트리**(길이/품질, 이력, 만료/유예, 잠금, 강제 변경, 안전 변경) 를 사용자 엔트리의 `pwdPolicySubentry` 나 전역 기본 정책으로 연결해 bind 와 비밀번호 변경 때 적용하고, 결과를 사용자 엔트리의 **운영 속성**(`pwdChangedTime`/`pwdFailureTime`/`pwdAccountLockedTime`/`pwdHistory`/`pwdReset`/`pwdGraceUseTime`) 과 **ppolicy 응답 컨트롤**로 알려 준다. rootdn 은 예외다.

## 핵심 개념

- **설정**: `ppolicy.la` 로드 → `olcOverlay=ppolicy` on mdb (`olcPPolicyDefault: cn=default,ou=policies,dc=learn,dc=local`, `olcPPolicyUseLockout: TRUE`, `olcPPolicyHashCleartext`(평문 userPassword modify 를 해시; 04장 실험 때문에 이 레포는 끔)). 2.5+ 는 ppolicy 스키마가 오버레이에 내장이라 별도 스키마 파일이 없다. 정책 엔트리는 `objectClass: pwdPolicy`(auxiliary) + 구조적 클래스(person 등) + `pwdAttribute: userPassword`. 사용자별 정책은 `pwdPolicySubentry: <정책 DN>` 속성, 없으면 기본 정책(엔트리엔 적히지 않는다).
- **품질/이력**: `pwdMinLength`, `pwdCheckQuality`(0 무시/1 가능하면/2 반드시 검사), `pwdInHistory`(옛 해시를 `pwdHistory` 에 보관) → 위반은 `constraintViolation(19)` "Password fails quality checking policy" / "Password is in history of old passwords". 일반 modify 도 passwd exop 도 정책을 탄다. **rootdn 이 바꾸면 정책을 건너뛴다**(임시 비밀번호 발급용).
- **잠금**: `pwdLockout: TRUE` + `pwdMaxFailure` 실패(`pwdFailureTime` 누적, `pwdFailureCountInterval` 동안) → `pwdAccountLockedTime` 설정 → **맞는 비밀번호도 49**. `pwdLockoutDuration`(초) 뒤 자동 해제(0 이면 영구), 관리자는 `pwdAccountLockedTime` 을 delete 해 푼다. 성공 bind 는 실패 기록을 지운다. `olcPPolicyUseLockout: TRUE` 일 때만 응답 컨트롤에 `accountLocked` 가 실리고, FALSE 면 그냥 49(잠김 여부를 숨긴다). 잠금을 안 쓰면 실패 시각도 기록하지 않는다.
- **강제 변경**: `pwdMustChange: TRUE` 정책에서 **관리자가** 비밀번호를 바꾸면 `pwdReset: TRUE` 가 찍히고, 사용자는 bind 는 되지만 다른 연산이 `insufficientAccessRights(50)` "Operations are restricted to bind/unbind/abandon/StartTLS/modify password" 로 막힌다(응답 컨트롤 `changeAfterReset`). 자기 비밀번호를 바꾸면 풀린다.
- **만료/유예**: `pwdMaxAge`(초, `pwdChangedTime` 기준 — 처음 만든 비밀번호엔 pwdChangedTime 이 없어 만료되지 않는다!), `pwdExpireWarning`(남은 시간이 이보다 **작을 때** 컨트롤 `timeBeforeExpiration`), `pwdGraceAuthNLimit`(만료 뒤 허용 bind 수, `pwdGraceUseTime` 기록, 컨트롤 `graceAuthNsRemaining`) → 다 쓰면 49 + `passwordExpired`. 관리자가 바꾸면 다시 산다.
- **변경 규칙**: `pwdSafeModify: TRUE` 는 옛 비밀번호 동반을 요구(없으면 50 "Must supply old password…"), `pwdAllowUserChange: FALSE` 는 self change 금지(50 "User alteration of password is not allowed"), `pwdMinAge` 는 너무 잦은 변경 금지.
- **ppolicy 컨트롤**(OID `1.3.6.1.4.1.42.2.27.8.5.1`, 요청 값 없음, 비critical): bind/modify 에 붙이면 응답 컨트롤에 `warning`(timeBeforeExpiration | graceAuthNsRemaining) 과 `error`(passwordExpired 0, accountLocked 1, changeAfterReset 2, passwordModNotAllowed 3, mustSupplyOldPassword 4, insufficientPasswordQuality 5, passwordTooShort 6, passwordTooYoung 7, passwordInHistory 8) 가 온다. ldap3 는 이 컨트롤을 모르므로 `build_control(oid, False, None, encode_control_value=False)` 로 보내고 응답은 pyasn1 로 직접 디코딩한다(테스트의 `PPResponse`). 컨트롤 없이는 모두 그냥 49 라 앱이 "왜 실패했는지" 를 사용자에게 알려 주려면 이 컨트롤이 필요하다.

## 헷갈렸던 점 / 함정

- 실패 코드가 섞여 있다: 품질/이력은 19, 안전 변경/사용자 변경 금지/강제 변경 후 제한은 50, 잠금/만료는 49. "49 = 비밀번호 틀림" 으로만 처리하면 잠금·만료를 구분 못 한다.
- 경고는 초 단위 정수로 "남은 시간 < pwdExpireWarning" 일 때만 온다. 변경 직후엔 안 온다. 만료 전 성공 bind 는 grace 를 소비하지 않는다.
- 기본 정책 엔트리는 미리 있어야 한다. 이 레포는 `ou=policies`/`cn=default`(잠금 끔) 를 base.ldif 에 두었고 테스트는 자기 정책을 `pwdPolicySubentry` 로 붙인다.

## 오해 → 실제

- **오해**: 강제 변경 뒤 다른 연산은 53 으로 거부된다.
  **실제**: 50 insufficientAccessRights. `test_must_change_after_admin_reset`.
- **오해**: `pwdSafeModify` 위반은 품질 위반처럼 19 다.
  **실제**: 50. `test_safe_modify_and_user_change_disallowed`.
- 맞은 예측: 품질/이력 19 와 rootdn 예외, 잠금(49 + accountLocked, 자동/수동 해제), 유예 뒤 49 passwordExpired, 응답 컨트롤 원시 바이트.

## 대응 테스트
- [tests/test_07_ppolicy.py](../tests/test_07_ppolicy.py)

## 참고
- slapo-ppolicy(5): https://www.openldap.org/software/man.cgi?query=slapo-ppolicy
- draft-behera-ldap-password-policy (컨트롤/속성 정의): https://datatracker.ietf.org/doc/html/draft-behera-ldap-password-policy
- Password Policy (Administrator's Guide overlays 12.10): https://www.openldap.org/doc/admin26/overlays.html#Password%20Policies
