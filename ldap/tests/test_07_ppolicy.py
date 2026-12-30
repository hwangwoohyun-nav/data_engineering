"""notes/07-ppolicy.md 의 증거: ppolicy 오버레이의 품질/이력/잠금/만료/강제 변경과 응답 컨트롤, rootdn 예외."""
import time

import pytest
from ldap3 import BASE as SCOPE_BASE
from ldap3 import MODIFY_DELETE, MODIFY_REPLACE, Connection
from ldap3.protocol.controls import build_control
from pyasn1.codec.ber import decoder
from pyasn1.type import namedtype, namedval, tag, univ

from conftest import ADMIN_DN, ADMIN_PW, BASE, USER_PW, bind, ensure_module, ensure_overlay, search, server, try_bind, wait_for

PPOLICY = "1.3.6.1.4.1.42.2.27.8.5.1"
POLICIES = f"ou=policies,{BASE}"
DEFAULT_POLICY = f"cn=default,{POLICIES}"


class PPWarning(univ.Choice):
    componentType = namedtype.NamedTypes(
        namedtype.NamedType("timeBeforeExpiration", univ.Integer().subtype(implicitTag=tag.Tag(tag.tagClassContext, tag.tagFormatSimple, 0))),
        namedtype.NamedType("graceAuthNsRemaining", univ.Integer().subtype(implicitTag=tag.Tag(tag.tagClassContext, tag.tagFormatSimple, 1))))


class PPError(univ.Enumerated):
    namedValues = namedval.NamedValues(("passwordExpired", 0), ("accountLocked", 1), ("changeAfterReset", 2), ("passwordModNotAllowed", 3),
                                       ("mustSupplyOldPassword", 4), ("insufficientPasswordQuality", 5), ("passwordTooShort", 6),
                                       ("passwordTooYoung", 7), ("passwordInHistory", 8))


class PPResponse(univ.Sequence):
    componentType = namedtype.NamedTypes(
        namedtype.OptionalNamedType("warning", PPWarning().subtype(implicitTag=tag.Tag(tag.tagClassContext, tag.tagFormatConstructed, 0))),
        namedtype.OptionalNamedType("error", PPError().subtype(implicitTag=tag.Tag(tag.tagClassContext, tag.tagFormatSimple, 1))))


def pp_control():
    return build_control(PPOLICY, False, None, encode_control_value=False)


def pp_response(result):
    """응답 컨트롤을 (warning dict|None, error name|None) 으로 디코딩. ldap3 는 모르는 컨트롤 값을 원시 bytes 로 준다."""
    raw = (result.get("controls") or {}).get(PPOLICY, {}).get("value")
    if not raw:
        return None, None
    decoded, _ = decoder.decode(raw, asn1Spec=PPResponse())
    warning = None
    if decoded["warning"].isValue:
        w = decoded["warning"]
        warning = {str(w.getName()): int(w.getComponent())}
    error = str(decoded["error"].prettyPrint()) if decoded["error"].isValue else None
    return warning, error


def bind_pp(dn, pw):
    """ppolicy 컨트롤을 붙인 bind: (성공 여부, result, warning, error)."""
    conn = Connection(server(), dn, pw, auto_bind=False)
    ok = conn.bind(controls=[pp_control()])
    result = dict(conn.result)
    warning, error = pp_response(result)
    return ok, result, warning, error, conn


@pytest.fixture(scope="module")
def ppolicy(config, admin):
    ensure_module(config, "ppolicy.la")
    if not search(admin, BASE, "(ou=policies)", attributes=[]):
        assert admin.add(POLICIES, ["organizationalUnit"]), admin.result
    admin.server.get_info_from_server(admin)
    if not search(admin, POLICIES, "(cn=default)", attributes=[]):
        assert admin.add(DEFAULT_POLICY, ["pwdPolicy", "person"], {"sn": "default", "pwdAttribute": "userPassword", "pwdLockout": "FALSE"}), admin.result
    return ensure_overlay(config, "ppolicy", "olcPPolicyConfig", {"olcPPolicyDefault": DEFAULT_POLICY, "olcPPolicyUseLockout": "TRUE"})


def policy(admin, ou, name, **attrs):
    dn = f"cn={name},{ou}"
    assert admin.add(dn, ["pwdPolicy", "person"], {"sn": name, "pwdAttribute": "userPassword", **{k: str(v) for k, v in attrs.items()}}), admin.result
    return dn


def user(admin, ou, uid, pol):
    dn = f"uid={uid},{ou}"
    assert admin.add(dn, ["inetOrgPerson"], {"sn": uid, "cn": uid, "uid": uid, "userPassword": USER_PW, "pwdPolicySubentry": pol}), admin.result
    return dn


def opattrs(admin, dn):
    return search(admin, dn, scope=SCOPE_BASE, attributes=["+"])[0][1]


def test_quality_and_history_apply_to_users_not_rootdn(ppolicy, admin, ou):
    pol = policy(admin, ou, "quality", pwdMinLength=8, pwdCheckQuality=2, pwdInHistory=2)
    dn = user(admin, ou, "q", pol)
    me = bind(dn, USER_PW)
    assert not me.extend.standard.modify_password(dn, USER_PW, "short")
    assert me.result["result"] == 19 and me.result["message"] == "Password fails quality checking policy"  # 예측 1 맞음
    assert me.extend.standard.modify_password(dn, USER_PW, "long-enough-1"), me.result
    assert not me.extend.standard.modify_password(dn, "long-enough-1", USER_PW)  # 직전 비밀번호 재사용
    assert me.result["result"] == 19 and me.result["message"] == "Password is in history of old passwords"
    assert len(opattrs(admin, dn)["pwdHistory"]) == 1 and opattrs(admin, dn)["pwdChangedTime"]
    me.unbind()
    assert admin.extend.standard.modify_password(dn, None, "x"), admin.result  # rootdn 은 정책을 건너뛴다
    assert try_bind(dn, "x")[0]


def test_lockout_after_failures_and_unlock(ppolicy, admin, ou):
    pol = policy(admin, ou, "lock", pwdLockout="TRUE", pwdMaxFailure=3, pwdLockoutDuration=4, pwdFailureCountInterval=0)
    dn = user(admin, ou, "l", pol)
    for i in range(3):
        ok, r, w, e, c = bind_pp(dn, "wrong")
        assert not ok and r["result"] == 49 and e is None
    ok, r, w, e, c = bind_pp(dn, USER_PW)
    assert not ok and r["result"] == 49 and e == "accountLocked"  # 예측 2 맞음: 맞는 비밀번호도 49 + 컨트롤 accountLocked
    assert ok is False and "pwdAccountLockedTime" in opattrs(admin, dn) and len(opattrs(admin, dn)["pwdFailureTime"]) == 3
    wait_for(lambda: try_bind(dn, USER_PW)[0], timeout=10, what="잠금 해제")  # pwdLockoutDuration 뒤 자동 해제
    assert "pwdAccountLockedTime" not in opattrs(admin, dn) and "pwdFailureTime" not in opattrs(admin, dn)  # 성공 bind 가 실패 기록을 지운다
    for i in range(3):
        try_bind(dn, "wrong")
    assert not try_bind(dn, USER_PW)[0]
    assert admin.modify(dn, {"pwdAccountLockedTime": [(MODIFY_DELETE, [])]}), admin.result  # 관리자 수동 해제
    assert try_bind(dn, USER_PW)[0]


def test_lockout_without_uselockout_is_indistinguishable(ppolicy, admin, ou, config):
    # olcPPolicyUseLockout FALSE 면 잠긴 계정도 그냥 49 (공격자에게 잠금 여부를 숨긴다)
    assert config.modify(ppolicy, {"olcPPolicyUseLockout": [(MODIFY_REPLACE, ["FALSE"])]}), config.result
    try:
        pol = policy(admin, ou, "lock2", pwdLockout="TRUE", pwdMaxFailure=2, pwdLockoutDuration=60)
        dn = user(admin, ou, "l2", pol)
        for i in range(2):
            try_bind(dn, "wrong")
        ok, r, w, e, c = bind_pp(dn, USER_PW)
        assert not ok and r["result"] == 49 and e is None
    finally:
        assert config.modify(ppolicy, {"olcPPolicyUseLockout": [(MODIFY_REPLACE, ["TRUE"])]}), config.result


def test_must_change_after_admin_reset(ppolicy, admin, ou):
    pol = policy(admin, ou, "reset", pwdMustChange="TRUE")
    dn = user(admin, ou, "r", pol)
    assert admin.extend.standard.modify_password(dn, None, "temp-pw"), admin.result
    assert opattrs(admin, dn)["pwdReset"] == [True]
    ok, r, w, e, conn = bind_pp(dn, "temp-pw")
    assert ok and e == "changeAfterReset"  # bind 는 성공하되 바꾸라는 신호
    conn.search(dn, "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["sn"])
    assert conn.result["result"] == 50 and conn.result["message"] == "Operations are restricted to bind/unbind/abandon/StartTLS/modify password"  # 예측 3 맞음 (코드는 53 이 아니라 50)
    assert conn.extend.standard.modify_password(dn, "temp-pw", "my-new-pw"), conn.result  # 허용되는 유일한 쓰기
    assert search(conn, dn, scope=SCOPE_BASE, attributes=["sn"])[0][1]["sn"] == ["r"]
    assert "pwdReset" not in opattrs(admin, dn)
    conn.unbind()


def test_expiry_warning_and_grace_logins(ppolicy, admin, ou):
    pol = policy(admin, ou, "expire", pwdMaxAge=4, pwdExpireWarning=4, pwdGraceAuthNLimit=1)
    dn = user(admin, ou, "e", pol)
    me = bind(dn, USER_PW)
    assert me.extend.standard.modify_password(dn, USER_PW, "fresh-pw"), me.result  # pwdChangedTime 이 찍혀야 만료가 계산된다
    me.unbind()
    ok, r, w, e, c = bind_pp(dn, "fresh-pw")
    assert ok and w is None  # 변경 직후: 남은 시간(4) 이 경고 구간(4) 보다 작지 않아 경고 없음 (초 단위 정수)
    w = wait_for(lambda: bind_pp(dn, "fresh-pw")[2], timeout=4, interval=0.5, what="만료 경고")
    assert "timeBeforeExpiration" in w and 0 < w["timeBeforeExpiration"] < 4  # 예측 5 맞음
    # 만료 전까지의 성공 bind 는 grace 를 소비하지 않는다. 만료 뒤 첫 bind 가 grace 1 을 소진한다 (경고 graceAuthNsRemaining 0)
    w = wait_for(lambda: (lambda r: r[2] if r[0] and r[2] and "graceAuthNsRemaining" in r[2] else None)(bind_pp(dn, "fresh-pw")),
                 timeout=8, interval=0.5, what="grace bind")
    assert w == {"graceAuthNsRemaining": 0}
    ok, r, w, e, c = bind_pp(dn, "fresh-pw")
    assert not ok and r["result"] == 49 and e == "passwordExpired"  # 예측 4 맞음
    assert opattrs(admin, dn)["pwdGraceUseTime"]
    assert admin.extend.standard.modify_password(dn, None, "reset-pw") and try_bind(dn, "reset-pw")[0]  # 관리자가 바꾸면 다시 산다


def test_safe_modify_and_user_change_disallowed(ppolicy, admin, ou):
    pol = policy(admin, ou, "safe", pwdSafeModify="TRUE")
    dn = user(admin, ou, "s", pol)
    me = bind(dn, USER_PW)
    assert not me.extend.standard.modify_password(dn, None, "new-pw") and me.result["result"] == 50  # 19 가 아니라 50
    assert me.result["message"] == "Must supply old password to be changed as well as new one"
    assert not me.modify(dn, {"userPassword": [(MODIFY_REPLACE, ["new-pw"])]}) and me.result["result"] == 50  # 일반 modify 도 정책을 탄다
    assert me.extend.standard.modify_password(dn, USER_PW, "new-pw"), me.result
    me.unbind()
    pol2 = policy(admin, ou, "noself", pwdAllowUserChange="FALSE")
    dn2 = user(admin, ou, "n", pol2)
    me = bind(dn2, USER_PW)
    assert not me.extend.standard.modify_password(dn2, USER_PW, "new-pw") and me.result["result"] == 50
    assert me.result["message"] == "User alteration of password is not allowed"
    me.unbind()


def test_default_policy_applies_when_no_subentry(ppolicy, admin, ou):
    dn = f"uid=nopol,{ou}"
    assert admin.add(dn, ["inetOrgPerson"], {"sn": "n", "cn": "n", "uid": "nopol", "userPassword": USER_PW})
    try_bind(dn, "wrong"); try_bind(dn, "wrong"); try_bind(dn, "wrong")
    assert try_bind(dn, USER_PW)[0]  # 기본 정책은 pwdLockout FALSE
    assert "pwdFailureTime" not in opattrs(admin, dn)  # 잠금을 안 쓰면 실패 시각도 기록하지 않는다
    assert opattrs(admin, dn).get("pwdPolicySubentry", []) == []  # 기본 정책은 엔트리에 적히지 않는다
