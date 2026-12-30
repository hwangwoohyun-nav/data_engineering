"""07. 인증 플로우와 MFA.

- 플로우 = 실행 단계 트리. requirement: REQUIRED(모두 통과)/ALTERNATIVE(하나만 통과하면 됨)/CONDITIONAL(서브플로우: 조건이 참일 때만 실행)/DISABLED.
  같은 레벨에 REQUIRED 가 하나라도 있으면 ALTERNATIVE 는 무시된다.
- TOTP: required action CONFIGURE_TOTP → 설정 페이지(hidden totpSecret = raw 20자, base32 로 바꿔 pyotp). 같은 30초 창의 코드 재사용은 거부(otpPolicyCodeReusable=false).
  direct grant 는 `totp` 파라미터로 받는다(없으면 Invalid user credentials).
- recovery codes: CONFIGURE_RECOVERY_AUTHN_CODES → 12개, 브라우저 플로우에서 Recovery Authentication Code Form 을 ALTERNATIVE 로 켜야 "Try another way" 에 나온다. 1회용.
- 조건부 2FA: 기본 "Browser - Conditional 2FA" 는 [user configured, credential, OTP Form(ALT), …]. 역할 조건(conditional-user-role) 을 넣고 credential 조건을 끄면 역할 보유자는 OTP 설정을 강제당한다.
- step-up: LoA 조건(conditional-level-of-authentication) 으로 레벨별 서브플로우, realm `acr.loa.map`, 요청 `acr_values`/`claims`. 토큰 `acr`.
- brute force: permanentLockout → user.enabled=false. 실패 이벤트 LOGIN_ERROR invalid_user_credentials / user_disabled.
- passkeys(WebAuthn): required action webauthn-register / webauthn-register-passwordless, 실행기 "WebAuthn Authenticator"(기본 DISABLED). 브라우저 authenticator 가 필요해 여기선 안 돌린다.
"""
import base64
import json
import re
import time

import jwt
import pyotp
import pytest
import requests

from conftest import LoginError, browser_login, browser_session, create_client, create_user, exchange_code, form_action, hidden_fields, page_error, submit_form, token_url

R = "http://127.0.0.1:9/cb"


def dec(token):
    return jwt.decode(token, options={"verify_signature": False})


def template(page):
    m = re.search(r"<!-- template: ([^ ]*) -->", page)
    return m.group(1) if m else None


_used_windows = []


def fresh(totp):
    """아직 쓰지 않은 30초 창의 코드 (같은 창의 코드 재사용은 거부된다)."""
    while int(time.time()) // 30 in _used_windows:
        time.sleep(0.5)
    _used_windows.append(int(time.time()) // 30)
    return totp.now()


@pytest.fixture(scope="module")
def alice(kc, admin, realm):
    admin.update_realm(realm, {"eventsEnabled": True, "enabledEventTypes": []})
    return create_user(kc, "alice", password="pw")


@pytest.fixture(scope="module")
def spa(kc, alice):
    return create_client(kc, "spa", public=True)[0]


def setup_totp(kc, realm, cid, uid, username):
    """required action CONFIGURE_TOTP 를 걸고 로그인 → 설정 페이지에서 secret 을 읽어 등록. 반환: pyotp.TOTP"""
    kc.update_user(uid, {"requiredActions": ["CONFIGURE_TOTP"]})
    s = browser_session()
    code, page, _ = browser_login(realm, cid, R, username, "pw", session=s)
    assert code is None and template(page) == "login-config-totp.ftl"
    raw = re.search(r'name="totpSecret" value="([^"]+)"', page).group(1)
    totp = pyotp.TOTP(base64.b32encode(raw.encode()).decode())
    code, page2, _ = submit_form(s, page, {"totp": fresh(totp), "userLabel": "phone"}, R)
    assert code, page_error(page2)
    return totp


def set_requirement(kc, realm, flow_alias, execution, requirement):
    assert kc.connection.raw_put(f"admin/realms/{realm}/authentication/flows/{flow_alias}/executions", data=json.dumps(execution | {"requirement": requirement})).status_code == 204


def add_execution(kc, realm, flow_alias, provider, requirement, config=None):
    assert kc.connection.raw_post(f"admin/realms/{realm}/authentication/flows/{flow_alias}/executions/execution", data=json.dumps({"provider": provider})).status_code == 201
    ex = [e for e in kc.get_authentication_flow_executions(flow_alias.split(" ")[0]) if e.get("providerId") == provider][-1]
    set_requirement(kc, realm, flow_alias, ex, requirement)
    if config:
        assert kc.connection.raw_post(f"admin/realms/{realm}/authentication/executions/{ex['id']}/config", data=json.dumps({"alias": f"{provider}-{ex['id'][:8]}", "config": config})).status_code == 201
    return ex


def sub_children(kc, flow_alias, sub_display_name):
    """서브플로우 entry 바로 뒤에 오는 더 깊은 레벨의 실행들 (같은 displayName 의 조건이 다른 서브플로우에도 있다)."""
    execs = kc.get_authentication_flow_executions(flow_alias)
    i = next(i for i, e in enumerate(execs) if e["displayName"] == sub_display_name)
    out = []
    for e in execs[i + 1:]:
        if e["level"] <= execs[i]["level"]:
            break
        out.append(e)
    return out


def test_builtin_flows_and_browser_flow_shape(admin, kc, realm):
    assert {f["alias"] for f in kc.get_authentication_flows() if f["builtIn"]} == {"browser", "direct grant", "registration", "reset credentials", "clients", "first broker login", "docker auth"}
    assert {k: v for k, v in admin.get_realm(realm).items() if k.endswith("Flow") and k != "accessTokenLifespanForImplicitFlow"} == \
        {"browserFlow": "browser", "registrationFlow": "registration", "directGrantFlow": "direct grant", "resetCredentialsFlow": "reset credentials", "clientAuthenticationFlow": "clients", "dockerAuthenticationFlow": "docker auth", "firstBrokerLoginFlow": "first broker login"}
    shape = [(e["displayName"], e["requirement"], e["level"]) for e in kc.get_authentication_flow_executions("browser")]
    assert shape[:4] == [("Cookie", "ALTERNATIVE", 0), ("Kerberos", "DISABLED", 0), ("Identity Provider Redirector", "ALTERNATIVE", 0), ("Organization", "ALTERNATIVE", 0)]
    assert ("forms", "ALTERNATIVE", 0) in shape and ("Username Password Form", "REQUIRED", 1) in shape and ("Browser - Conditional 2FA", "CONDITIONAL", 1) in shape
    assert [x for x in shape if x[2] == 2 and x[0] in ("Condition - credential", "OTP Form", "WebAuthn Authenticator", "Recovery Authentication Code Form")] == \
        [("Condition - credential", "REQUIRED", 2), ("OTP Form", "ALTERNATIVE", 2), ("WebAuthn Authenticator", "DISABLED", 2), ("Recovery Authentication Code Form", "DISABLED", 2)]
    assert {k: v for k, v in admin.get_realm(realm).items() if k.startswith("otpPolicy")} == {"otpPolicyType": "totp", "otpPolicyAlgorithm": "HmacSHA1", "otpPolicyInitialCounter": 0, "otpPolicyDigits": 6, "otpPolicyLookAheadWindow": 1, "otpPolicyPeriod": 30, "otpPolicyCodeReusable": False}
    assert {x["alias"]: x["enabled"] for x in kc.get_required_actions() if x["alias"] in ("CONFIGURE_TOTP", "webauthn-register", "webauthn-register-passwordless", "CONFIGURE_RECOVERY_AUTHN_CODES", "TERMS_AND_CONDITIONS")} == \
        {"CONFIGURE_TOTP": True, "webauthn-register": True, "webauthn-register-passwordless": True, "CONFIGURE_RECOVERY_AUTHN_CODES": True, "TERMS_AND_CONDITIONS": False}


def test_totp_setup_and_login(kc, realm, alice, spa):
    kc.update_user(alice, {"requiredActions": ["CONFIGURE_TOTP"]})
    s = browser_session()
    code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s)
    assert template(page) == "login-config-totp.ftl" and set(re.findall(r'<input[^>]*name="([^"]+)"', page)) == {"totp", "totpSecret", "userLabel", "logout-sessions"}
    raw = re.search(r'name="totpSecret" value="([^"]+)"', page).group(1)
    manual = s.get(re.search(r'href="([^"]*mode=manual[^"]*)"', page).group(1).replace("&amp;", "&"), timeout=10).text
    b32 = re.search(r'id="kc-totp-secret-key"[^>]*>\s*([A-Z2-7 ]+)', manual).group(1).replace(" ", "")
    assert len(raw) == 20 and b32 == base64.b32encode(raw.encode()).decode()  # 수동 입력용 base32 == raw secret 의 base32
    totp = pyotp.TOTP(b32)
    code, page2, _ = submit_form(s, page, {"totp": "123456", "userLabel": "phone"}, R)
    assert code is None and page_error(page2) == "Invalid authenticator code."
    code, _, _ = submit_form(s, page2, {"totp": fresh(totp), "userLabel": "phone"}, R)
    assert code and kc.get_user(alice)["requiredActions"] == []
    assert [(c["type"], c.get("userLabel"), json.loads(c["credentialData"])) for c in kc.get_credentials(alice) if c["type"] == "otp"] == \
        [("otp", "phone", {"subType": "totp", "digits": 6, "counter": 0, "period": 30, "algorithm": "HmacSHA1"})]
    # 다음 로그인부터 OTP 폼
    s = browser_session()
    code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s)
    assert code is None and template(page) == "login-otp.ftl" and re.findall(r'<input[^>]*name="([^"]+)"', page) == ["selectedCredentialId", "otp"]
    code, page2, _ = submit_form(s, page, {"otp": "000000"}, R)
    assert code is None and page_error(page2) == "Invalid authenticator code."
    assert kc.get_events({"max": 1})[0]["error"] == "invalid_user_credentials"
    used = fresh(totp)
    code, page3, _ = submit_form(s, page2, {"otp": used}, R)
    assert code, page_error(page3)
    _, tok = exchange_code(realm, spa, code, R)
    assert dec(tok["id_token"])["acr"] == "1" and "amr" not in dec(tok["id_token"])  # 기본 플로우엔 LoA 가 없어 OTP 를 써도 acr=1
    assert kc.get_events({"type": "LOGIN", "max": 1})[0]["details"]["selected_credential_id"]
    s = browser_session()
    code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s)
    code, page2, _ = submit_form(s, page, {"otp": used}, R)
    assert code is None and page_error(page2) == "Invalid authenticator code."  # 같은 창의 코드 재사용 거부
    # direct grant
    r = requests.post(token_url(realm), data={"grant_type": "password", "client_id": spa, "username": "alice", "password": "pw"}, timeout=10)
    assert (r.status_code, r.json()["error_description"]) == (400, "Invalid user credentials")  # OTP 가 있으면 totp 파라미터 필수
    r = requests.post(token_url(realm), data={"grant_type": "password", "client_id": spa, "username": "alice", "password": "pw", "totp": fresh(totp)}, timeout=10)
    assert r.status_code == 200
    r = requests.post(token_url(realm), data={"grant_type": "password", "client_id": spa, "username": "alice", "password": "pw", "totp": totp.now()}, timeout=10)
    assert r.status_code == 400  # 재사용
    pytest.totp = totp


def test_recovery_codes_need_flow_alternative(kc, realm, admin, alice, spa):
    totp = pytest.totp
    kc.update_user(alice, {"requiredActions": ["CONFIGURE_RECOVERY_AUTHN_CODES"]})
    s = browser_session()
    code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s)
    code, page, _ = submit_form(s, page, {"otp": fresh(totp)}, R)
    assert code is None and template(page) == "login-recovery-authn-code-config.ftl"
    codes = re.search(r'name="generatedRecoveryAuthnCodes" value="([^"]+)"', page).group(1).split(",")
    assert len(codes) == 12 and len(re.findall(r"[A-Z0-9]{4}-[A-Z0-9]{4}-[A-Z0-9]{4}", page)) == 12
    code, page2, _ = submit_form(s, page, {"userLabel": "rc", "generatedRecoveryAuthnCodes": ",".join(codes), "generatedAt": re.search(r'name="generatedAt" value="([^"]+)"', page).group(1), "userCodeConfirmation": "on"}, R)
    assert code, page_error(page2)
    assert [json.loads(c["credentialData"]) for c in kc.get_credentials(alice) if c["type"] == "recovery-authn-codes"] == [{"algorithm": "SHA-512", "totalCodes": 12, "remainingCodes": 12}]
    # 기본 browser 플로우에선 Recovery 폼이 DISABLED → "Try another way" 에 Authenticator Application 뿐
    s = browser_session()
    code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s)
    r = s.post(form_action(page), data=hidden_fields(page) | {"tryAnotherWay": "on"}, allow_redirects=False, timeout=10)
    assert template(r.text) == "select-authenticator.ftl" and [t.strip() for t in re.findall(r"<h2[^>]*>\s*([^<]+?)\s*</h2>", r.text) if t.strip()] == ["Authenticator Application"]
    kc.copy_authentication_flow({"newName": "mfa"}, "browser")
    rec = next(e for e in kc.get_authentication_flow_executions("mfa") if e["displayName"] == "Recovery Authentication Code Form")
    set_requirement(kc, realm, "mfa", rec, "ALTERNATIVE")
    admin.update_realm(realm, {"browserFlow": "mfa"})
    s = browser_session()
    code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s)
    r = s.post(form_action(page), data=hidden_fields(page) | {"tryAnotherWay": "on"}, allow_redirects=False, timeout=10)
    titles = [t.strip() for t in re.findall(r"<h2[^>]*>\s*([^<]+?)\s*</h2>", r.text) if t.strip()]
    options = dict(zip(titles, re.findall(r'name="authenticationExecution" value="([^"]+)"', r.text)))
    assert sorted(options) == ["Authenticator Application", "Recovery Authentication Code"]
    r2 = s.post(form_action(r.text), data=hidden_fields(r.text) | {"authenticationExecution": options["Recovery Authentication Code"]}, allow_redirects=False, timeout=10)
    assert template(r2.text) == "login-recovery-authn-code-input.ftl"
    code, page3, _ = submit_form(s, r2.text, {"recoveryCodeInput": codes[0]}, R)
    assert code, page_error(page3)
    assert [json.loads(c["credentialData"])["remainingCodes"] for c in kc.get_credentials(alice) if c["type"] == "recovery-authn-codes"] == [11]
    s = browser_session()
    code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s)
    r = s.post(form_action(page), data=hidden_fields(page) | {"tryAnotherWay": "on"}, allow_redirects=False, timeout=10)
    r2 = s.post(form_action(r.text), data=hidden_fields(r.text) | {"authenticationExecution": options["Recovery Authentication Code"]}, allow_redirects=False, timeout=10)
    code, page3, _ = submit_form(s, r2.text, {"recoveryCodeInput": codes[0]}, R)
    assert code is None and page_error(page3) == "Invalid recovery authentication code"  # 1회용


def test_conditional_2fa_by_role(kc, realm, admin, spa):
    sub = "mfa Browser - Conditional 2FA"  # 복사된 서브플로우 alias 는 "<flow> <원래 이름>"
    children = lambda: [(e["displayName"], e["requirement"]) for e in kc.get_authentication_flow_executions("mfa") if e["level"] == 2 and e["index"] >= 0 and e["displayName"] != "Organization Identity-First Login"]  # noqa: E731
    bob = create_user(kc, "bob", password="pw")
    kc.create_realm_role({"name": "mfa-required"})
    add_execution(kc, realm, sub, "conditional-user-role", "REQUIRED", {"condUserRole": "mfa-required", "negate": "false"})
    assert ("Condition - user role", "REQUIRED") in children()
    assert browser_login(realm, spa, R, "bob", "pw", session=browser_session())[0]  # 역할 없음 → 조건 거짓 → OTP 없이 로그인
    kc.assign_realm_roles(bob, [kc.get_realm_role("mfa-required")])
    assert browser_login(realm, spa, R, "bob", "pw", session=browser_session())[0]  # 역할 있어도 "Condition - credential"(OTP 자격 증명 보유) 이 거짓이라 통과
    conds = [e for e in sub_children(kc, "mfa", sub) if e["displayName"] in ("Condition - credential", "Condition - user configured")]
    assert len(conds) == 2
    for ex in conds:
        set_requirement(kc, realm, sub, ex, "DISABLED")
    code, page, _ = browser_login(realm, spa, R, "bob", "pw", session=browser_session())
    assert code is None and template(page) is None and "We are sorry" in page and "Invalid username or password." in page  # ALTERNATIVE 둘(OTP, Recovery) 다 자격 증명이 없으면 설정 유도 없이 오류 페이지
    rec_form = next(e for e in sub_children(kc, "mfa", sub) if e["displayName"] == "Recovery Authentication Code Form")
    set_requirement(kc, realm, sub, rec_form, "DISABLED")
    code, page, _ = browser_login(realm, spa, R, "bob", "pw", session=browser_session())
    assert code is None and template(page) is None and "Invalid username or password." in page  # OTP Form 하나뿐이어도 ALTERNATIVE 면 설정을 유도하지 않는다
    otp_form = next(e for e in kc.get_authentication_flow_executions("mfa") if e["displayName"] == "OTP Form")
    set_requirement(kc, realm, sub, otp_form, "REQUIRED")
    code, page, _ = browser_login(realm, spa, R, "bob", "pw", session=browser_session())
    assert code is None and template(page) == "login-config-totp.ftl"  # REQUIRED 여야 OTP Form 이 CONFIGURE_TOTP 를 즉석에서 요구한다
    assert "CONFIGURE_TOTP" not in kc.get_user(bob)["requiredActions"]  # 플로우가 즉석에서 요구할 뿐 사용자에 저장되진 않는다
    kc.delete_realm_roles_of_user(bob, [kc.get_realm_role("mfa-required")])
    assert browser_login(realm, spa, R, "bob", "pw", session=browser_session())[0]
    # 원래 모양으로 되돌린다 (역할 조건 끄고, 조건 둘 다시 켜고, OTP Form ALTERNATIVE)
    set_requirement(kc, realm, sub, next(e for e in kc.get_authentication_flow_executions("mfa") if e.get("providerId") == "conditional-user-role"), "DISABLED")
    for ex in conds:
        set_requirement(kc, realm, sub, ex, "REQUIRED")
    set_requirement(kc, realm, sub, otp_form, "ALTERNATIVE")
    set_requirement(kc, realm, sub, rec_form, "ALTERNATIVE")


def test_alternative_means_any_one(kc, realm, admin, alice, spa):
    """ALTERNATIVE 둘(OTP Form, Recovery Form): 하나만 통과하면 된다. REQUIRED 로 바꾸면 둘 다 요구한다."""
    totp = pytest.totp
    sub = "mfa Browser - Conditional 2FA"
    s = browser_session()
    code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s)
    code, _, _ = submit_form(s, page, {"otp": fresh(totp)}, R)
    assert code  # OTP 하나로 끝 (recovery 는 묻지 않는다)
    otp_form = next(e for e in kc.get_authentication_flow_executions("mfa") if e["displayName"] == "OTP Form")
    rec_form = next(e for e in kc.get_authentication_flow_executions("mfa") if e["displayName"] == "Recovery Authentication Code Form")
    set_requirement(kc, realm, sub, otp_form, "REQUIRED")
    set_requirement(kc, realm, sub, rec_form, "REQUIRED")
    s = browser_session()
    code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s)
    assert template(page) == "login-otp.ftl"
    code, page2, _ = submit_form(s, page, {"otp": fresh(totp)}, R)
    assert code is None and template(page2) == "login-recovery-authn-code-input.ftl"  # 둘 다 REQUIRED → 차례로
    set_requirement(kc, realm, sub, otp_form, "REQUIRED")
    set_requirement(kc, realm, sub, rec_form, "ALTERNATIVE")
    s = browser_session()
    code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s)
    assert "tryAnotherWay" not in page  # REQUIRED 가 있으면 ALTERNATIVE 는 무시된다 → 선택지 없음
    code, _, _ = submit_form(s, page, {"otp": fresh(totp)}, R)
    assert code
    set_requirement(kc, realm, sub, otp_form, "ALTERNATIVE")


def test_step_up_with_loa(kc, realm, admin, alice, spa):
    totp = pytest.totp
    kc.create_authentication_flow({"alias": "stepup", "providerId": "basic-flow", "topLevel": True, "builtIn": False})
    kc.connection.raw_post(f"admin/realms/{realm}/authentication/flows/stepup/executions/flow", data=json.dumps({"alias": "stepup-1", "type": "basic-flow", "provider": "registration-page-form"}))
    kc.connection.raw_post(f"admin/realms/{realm}/authentication/flows/stepup/executions/flow", data=json.dumps({"alias": "stepup-2", "type": "basic-flow", "provider": "registration-page-form"}))
    for e in kc.get_authentication_flow_executions("stepup"):
        set_requirement(kc, realm, "stepup", e, "CONDITIONAL")
    add_execution(kc, realm, "stepup-1", "conditional-level-of-authentication", "REQUIRED", {"loa-condition-level": "1", "loa-max-age": "36000"})
    add_execution(kc, realm, "stepup-1", "auth-username-password-form", "REQUIRED")
    add_execution(kc, realm, "stepup-2", "conditional-level-of-authentication", "REQUIRED", {"loa-condition-level": "2", "loa-max-age": "0"})
    add_execution(kc, realm, "stepup-2", "auth-otp-form", "REQUIRED")
    admin.update_realm(realm, {"browserFlow": "stepup", "attributes": {"acr.loa.map": json.dumps({"silver": "1", "gold": "2"})}})
    try:
        s = browser_session()
        code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s)
        assert code, template(page)  # acr 요청 없음 → 레벨 1(비밀번호) 만
        _, tok = exchange_code(realm, spa, code, R)
        assert dec(tok["id_token"])["acr"] == "silver"
        code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s, acr_values="gold")
        assert code is None and template(page) == "login-otp.ftl"  # SSO 가 있어도 레벨 2 는 OTP 를 다시
        code, page2, _ = submit_form(s, page, {"otp": fresh(totp)}, R)
        _, tok = exchange_code(realm, spa, code, R)
        assert dec(tok["id_token"])["acr"] == "gold"
        code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s, acr_values="silver")
        _, tok = exchange_code(realm, spa, code, R)
        assert dec(tok["id_token"])["acr"] == "silver"  # 세션은 gold 까지 올라갔지만 요청한 레벨로 응답
        code, page, _ = browser_login(realm, spa, R, "alice", "pw", session=s, claims=json.dumps({"id_token": {"acr": {"essential": True, "values": ["gold"]}}}))
        assert code is None and template(page) == "login-otp.ftl"  # max-age 0 → gold 는 매번 재인증
        with pytest.raises(LoginError, match="authorization endpoint 400"):
            browser_login(realm, spa, R, "alice", "pw", session=s, claims=json.dumps({"id_token": {"acr": {"essential": True, "values": ["platinum"]}}}))
        assert kc.get_events({"max": 1})[0]["error"] == "invalid_request"  # 모르는 acr 을 essential 로 요구하면 "Invalid parameter: claims" 400 페이지
        for params in ({"acr_values": "platinum"}, {"claims": json.dumps({"id_token": {"acr": {"essential": False, "values": ["platinum"]}}})}):
            code, _, _ = browser_login(realm, spa, R, "alice", "pw", session=browser_session(), **params)
            _, tok = exchange_code(realm, spa, code, R)
            assert dec(tok["id_token"])["acr"] == "silver"  # 필수가 아닌 모르는 acr 은 무시
    finally:
        admin.update_realm(realm, {"browserFlow": "browser"})


def test_permanent_lockout_and_failure_events(admin, kc, realm, spa):
    carl = create_user(kc, "carl", password="pw")
    admin.update_realm(realm, {"bruteForceProtected": True, "permanentLockout": True, "failureFactor": 2})
    try:
        for _ in range(3):
            r = requests.post(token_url(realm), data={"grant_type": "password", "client_id": spa, "username": "carl", "password": "bad"}, timeout=10)
            assert r.json()["error_description"] == "Invalid user credentials"
        assert kc.get_user(carl)["enabled"] is False  # 영구 lockout = 사용자 비활성화
        status = kc.connection.raw_get(f"admin/realms/{realm}/attack-detection/brute-force/users/{carl}").json()
        assert status["disabled"] is True and status["numFailures"] == 2  # 잠긴 뒤의 실패는 세지 않는다
        r = requests.post(token_url(realm), data={"grant_type": "password", "client_id": spa, "username": "carl", "password": "pw"}, timeout=10)
        assert r.json()["error_description"] == "Invalid user credentials"  # 맞는 비밀번호여도 "Account disabled" 가 아니라 같은 메시지 (잠금 사실을 숨긴다)
        code, page, _ = browser_login(realm, spa, R, "carl", "pw", session=browser_session())
        assert code is None and page_error(page) == "Invalid username or password."
        types = [e["type"] for e in kc.get_events({"max": 8})]
        assert "USER_DISABLED_BY_PERMANENT_LOCKOUT" in types and "USER_DISABLED_BY_TEMPORARY_LOCKOUT" in types  # 둘 다 기록된다
        assert [e["error"] for e in kc.get_events({"type": "LOGIN_ERROR", "max": 3})] == ["user_disabled", "user_disabled", "user_disabled"]
        kc.update_user(carl, {"enabled": True})
        assert kc.connection.raw_get(f"admin/realms/{realm}/attack-detection/brute-force/users/{carl}").json()["numFailures"] == 0  # enable 하면 실패 기록도 초기화
        assert requests.post(token_url(realm), data={"grant_type": "password", "client_id": spa, "username": "carl", "password": "pw"}, timeout=10).status_code == 200
    finally:
        admin.update_realm(realm, {"bruteForceProtected": False, "permanentLockout": False})
