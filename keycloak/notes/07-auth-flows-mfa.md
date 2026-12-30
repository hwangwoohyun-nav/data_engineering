# 07. 인증 플로우와 MFA

**한 줄 요약**: 로그인은 "플로우"(실행 단계 트리) 가 결정한다. 단계의 requirement 는 REQUIRED(모두 통과)/ALTERNATIVE(**하나만** 통과)/CONDITIONAL(서브플로우: 조건 단계가 참일 때만 실행)/DISABLED 이고, 같은 레벨에 REQUIRED 가 하나라도 있으면 ALTERNATIVE 는 무시된다. 기본 browser 플로우는 "OTP 를 등록한 사용자만 OTP" 이므로, 역할별 강제·step-up 같은 정책은 플로우를 복사해 조건 단계를 바꿔 만든다. TOTP 코드는 같은 30초 창에서 재사용할 수 없고, 영구 lockout 은 사용자를 비활성화하되 메시지는 "Invalid user credentials" 그대로다.

## 핵심 개념

### 내장 플로우와 browser 플로우 모양
- 내장: `browser`, `direct grant`, `registration`, `reset credentials`, `clients`, `first broker login`, `docker auth`. realm 의 `browserFlow` 등 바인딩으로 어떤 플로우를 쓸지 정한다.
- browser(레벨 0): Cookie(ALT) → Kerberos(DISABLED) → Identity Provider Redirector(ALT) → Organization(ALT) → **forms**(ALT) ⊃ [Username Password Form(REQ), **Browser - Conditional 2FA**(CONDITIONAL) ⊃ [Condition - user configured(REQ), Condition - credential(REQ), OTP Form(ALT), WebAuthn Authenticator(DISABLED), Recovery Authentication Code Form(DISABLED)]].
- 즉 2FA 서브플로우는 "사용자가 2FA 를 설정했고(user configured) OTP/WebAuthn 자격 증명이 있을 때(credential)" 만 돈다. 그래서 기본값은 **옵트인 MFA** 다.

### TOTP
- OTP 정책 기본: totp, HmacSHA1, 6자리, 30초, lookAheadWindow 1, `otpPolicyCodeReusable=false`.
- 사용자에게 required action `CONFIGURE_TOTP` → 로그인 뒤 `login-config-totp.ftl`: QR + hidden `totpSecret`(raw 20자) + `totp` + `userLabel`. 수동 입력용 base32(`mode=manual`) 는 `base32(raw)` 와 같다 → `pyotp.TOTP(base32)`. 틀리면 "Invalid authenticator code.".
- 등록 뒤 자격 증명 `otp`(credentialData `{subType: totp, digits, period, algorithm}`), 다음 로그인부터 `login-otp.ftl`(`selectedCredentialId`, `otp`). 틀리면 `LOGIN_ERROR invalid_user_credentials`.
- **같은 30초 창의 코드는 한 번만**(설정에 쓴 코드로 바로 로그인 못 한다). 테스트는 새 창을 기다리는 `fresh()` 헬퍼.
- direct grant: OTP 가 있는 사용자는 `totp` 파라미터 없으면 `Invalid user credentials`(400), 있으면 200.
- 기본 플로우엔 LoA 가 없어 OTP 를 썼어도 ID token `acr` 은 `"1"`, `amr` 없음.

### Recovery codes
- required action `CONFIGURE_RECOVERY_AUTHN_CODES` → 12개 코드 페이지(hidden `generatedRecoveryAuthnCodes`/`generatedAt`, 확인 체크박스). 자격 증명 `recovery-authn-codes`(SHA-512, total/remaining).
- 로그인에 쓰려면 플로우의 **Recovery Authentication Code Form 을 ALTERNATIVE 로** 켜야 OTP 폼의 "Try another way"(`tryAnotherWay=on` → `select-authenticator.ftl`, `authenticationExecution=<id>`) 에 나온다. 코드는 1회용("Invalid recovery authentication code", remaining 11).

### 조건부 2FA(역할별) 와 ALTERNATIVE 의 의미
- 복사한 플로우의 서브플로우 alias 는 `"<flow> Browser - Conditional 2FA"`. 거기에 `conditional-user-role`(config `condUserRole`, `negate`) 을 REQUIRED 로 넣는다. 조건은 **AND** 라서 기본 조건(user configured, credential) 이 남아 있으면 OTP 없는 사용자는 여전히 통과한다.
- 두 조건을 끄고 역할 조건만 남기면: OTP Form 이 ALTERNATIVE 인 동안은 자격 증명 없는 사용자에게 **오류 페이지**("We are sorry… Invalid username or password.") 가 나온다(쓸 수 있는 대안이 없음). **OTP Form 을 REQUIRED 로** 하면 그때 `CONFIGURE_TOTP` 를 즉석에서 요구해 설정 페이지로 간다(사용자 requiredActions 에 저장되진 않음).
- ALTERNATIVE 둘(OTP, Recovery): 하나 통과하면 끝. 둘 다 REQUIRED: 차례로 둘 다. REQUIRED + ALTERNATIVE 혼합: ALTERNATIVE 는 무시되고 "Try another way" 도 안 뜬다.

### Step-up (LoA)
- 새 플로우 `stepup` ⊃ [서브플로우 1(CONDITIONAL): LoA 조건 level 1 + Username Password Form, 서브플로우 2(CONDITIONAL): LoA 조건 level 2(`loa-max-age` 0) + OTP Form]. realm 속성 `acr.loa.map = {"silver":"1","gold":"2"}`.
- 요청 없음 → 레벨 1 만, `acr=silver`. `acr_values=gold`(또는 `claims={"id_token":{"acr":{"essential":true,"values":["gold"]}}}`) → SSO 가 있어도 OTP 폼, `acr=gold`. 다시 `silver` 를 요청하면 재인증 없이 `acr=silver`(요청 레벨로 응답). max-age 0 이면 gold 는 매번 재인증.
- 모르는 acr 은 essential 이면 400 페이지 "Invalid parameter: claims"(이벤트 `invalid_request`), `acr_values` 나 essential=false 면 무시(silver).

### Brute force
- `permanentLockout=true` + `failureFactor` 번 실패 → **user.enabled=false**, 이벤트 `USER_DISABLED_BY_PERMANENT_LOCKOUT`(과 TEMPORARY 도 같이). 이후 맞는 비밀번호도 `Invalid user credentials`/브라우저 "Invalid username or password." 로 **잠금 사실을 숨긴다**(이벤트는 `user_disabled`). 잠긴 뒤의 실패는 `numFailures` 에 안 센다. 사용자를 다시 enable 하면 실패 기록 0.
- 일시 lockout 과 quick-login 은 01장.

### Passkeys / WebAuthn
- required action `webauthn-register`(2단계 인증) / `webauthn-register-passwordless`, 실행기 "WebAuthn Authenticator"(기본 DISABLED), realm 의 `webAuthnPolicy*`. 브라우저 authenticator(FIDO2) 가 필요해 여기선 돌리지 않았다.

## 헷갈렸던 점 / 함정
- 같은 displayName 의 조건("Condition - user configured") 이 Organization 서브플로우와 2FA 서브플로우에 하나씩 있다. `next()` 로 찾으면 엉뚱한 것을 고친다 → 서브플로우 entry 뒤의 깊은 레벨 항목만 고르는 `sub_children()`.
- 실행기 추가 `POST /flows/<alias>/executions/execution` 은 DISABLED 로 들어온다. requirement 변경은 `PUT /flows/<서브플로우 alias>/executions` 에 전체 표현을 보낸다. 서브플로우 생성은 `POST /flows/<alias>/executions/flow {alias, type: basic-flow, provider: registration-page-form}`.
- 조건 없는 CONDITIONAL 서브플로우는 실행되지 않는다(OTP Form 을 REQUIRED 로 해도 그냥 통과).
- 한 모듈의 테스트가 플로우 상태를 공유하므로 각 테스트가 끝에 원래 모양으로 되돌린다.

## 오해 → 실제
- 오해: ALTERNATIVE 단계 둘이면 둘 다 통과해야 한다 → 실제: 하나만. 둘 다 요구하려면 REQUIRED.
- 오해: 조건이 참이면 ALTERNATIVE 인 OTP Form 도 미설정 사용자에게 설정을 유도한다 → 실제: 오류 페이지. REQUIRED 여야 설정 강제.
- 오해: 영구 lockout 뒤 로그인은 "Account disabled" → 실제: "Invalid user credentials"(숨김), 이벤트만 `user_disabled`.
- 오해: `acr_values` 에 모르는 값을 주면 오류 → 실제: 무시(essential claims 만 400).
- 오해: 설정 때 입력한 TOTP 코드로 바로 로그인된다 → 실제: 같은 창 재사용 거부.

## 대응 테스트
- [tests/test_07_auth_flows_mfa.py](../tests/test_07_auth_flows_mfa.py)

## 참고
- https://www.keycloak.org/docs/latest/server_admin/#configuring-authentication_server_administration_guide (플로우, requirement)
- https://www.keycloak.org/docs/latest/server_admin/#_step-up-flow (LoA/step-up)
- https://www.keycloak.org/docs/latest/server_admin/#conditions-in-conditional-flows (조건 단계)
- https://www.keycloak.org/docs/latest/server_admin/#one-time-password-otp-policies , `#_recovery-codes`
- https://www.keycloak.org/docs/latest/server_admin/#password-guess-brute-force-attacks
- https://www.keycloak.org/docs/latest/server_admin/#webauthn_server_administration_guide (WebAuthn/passkeys)
