"""01. 프린시펄과 kadmin: 이름 구조, 네트워크 kadmin 과 kadm5.acl 권한, 속성/만료, 비밀번호 정책(길이·클래스·history·lockout), kpasswd."""
import re
import time

import krb5
import pytest

from conftest import (ADMIN, ADMIN_PASSWORD, REALM, USER_PASSWORD, cli, getprinc, kadmin, kadmin_local, kinit, unique)


def test_principal_name_structure(kdc):
    ctx = krb5.init_context()
    p = krb5.parse_name_flags(ctx, b"HTTP/web.learn.local@LEARN.LOCAL")
    assert p.name == b"HTTP/web.learn.local@LEARN.LOCAL"
    # realm 을 생략하면 default_realm 이 붙는다. 사용자는 인스턴스 없이, 서비스는 서비스명/호스트, 관리자는 이름/admin 이 관례
    assert krb5.parse_name_flags(ctx, b"alice").name == b"alice@LEARN.LOCAL"
    assert krb5.parse_name_flags(ctx, b"admin/admin").name == b"admin/admin@LEARN.LOCAL"
    # 인스턴스가 여럿일 수도 있다 (구분자 /). realm 은 대소문자를 구분한다
    assert krb5.parse_name_flags(ctx, b"a/b/c@LEARN.LOCAL").name == b"a/b/c@LEARN.LOCAL"
    with pytest.raises(krb5.Krb5Error):
        kinit("alice@learn.local", USER_PASSWORD, "MEMORY:x")  # realm 소문자 = 다른 realm → Cannot find KDC


def test_remote_kadmin_authenticates_with_kadmin_admin_service_ticket(kdc, tmp_path):
    trace = tmp_path / "trace"
    p = cli("kadmin", "-p", ADMIN, "-w", ADMIN_PASSWORD, "-q", "listprincs", env={"KRB5_TRACE": str(trace)})
    assert "Authenticating as principal admin/admin@LEARN.LOCAL with password." in p.stdout
    assert "krbtgt/LEARN.LOCAL@LEARN.LOCAL" in p.stdout
    t = trace.read_text()
    # kadmin 은 TGT 를 거치지 않고 AS 교환으로 kadmin/admin 서비스 티켓을 바로 받아 MEMORY 캐시에 둔다 (kadmind 의 749 포트로 GSS-API 통신)
    assert "Getting initial credentials for admin/admin@LEARN.LOCAL" in t
    assert "Storing admin/admin@LEARN.LOCAL -> kadmin/admin@LEARN.LOCAL in MEMORY:kadm5_" in t
    assert "krbtgt" not in t
    # 비밀번호가 틀리면
    p = cli("kadmin", "-p", ADMIN, "-w", "nope", "-q", "listprincs", check=False)
    assert p.returncode != 0 and "Preauthentication failed while initializing kadmin interface" in p.stderr


def test_kadm5_acl_restricts_operations(kdc, principal):
    ro = principal("ro/readonly")          # */readonly@LEARN.LOCAL il
    pw = principal("pw/pwadmin")           # */pwadmin@LEARN.LOCAL ci *@LEARN.LOCAL (인스턴스 없는 사용자만)
    user = principal("u")
    # readonly: 조회/목록은 되고 추가/수정/비밀번호 변경은 거부된다
    as_ro = dict(principal=ro, password=USER_PASSWORD)
    as_pw = dict(principal=pw, password=USER_PASSWORD)
    assert "Policy: [none]" in kadmin(f"getprinc {user}", **as_ro)
    assert user in kadmin("listprincs learn-*", **as_ro)
    out = kadmin(f"addprinc -pw x {unique('nope')}", check=False, **as_ro)
    assert 'Operation requires ``add\'\' privilege' in out
    out = kadmin(f"modprinc -maxlife 1h {user}", check=False, **as_ro)
    assert 'Operation requires ``modify\'\' privilege' in out
    out = kadmin(f"cpw -pw Changed-pw1 {user}", check=False, **as_ro)
    assert 'Operation requires ``change-password\'\' privilege' in out
    # pwadmin: 인스턴스 없는 사용자의 비밀번호만 바꿀 수 있고 admin/admin(패턴 밖) 이나 삭제/목록은 거부
    assert f'Password for "{user}" changed.' in kadmin(f"cpw -pw Changed-pw1 {user}", **as_pw)
    assert 'Operation requires ``change-password\'\' privilege' in kadmin("cpw -pw Changed-pw1 admin/admin", check=False, **as_pw)
    assert 'Operation requires ``delete\'\' privilege' in kadmin(f"delprinc -force {user}", check=False, **as_pw)
    assert 'Operation requires ``list\'\' privilege' in kadmin("listprincs", check=False, **as_pw)
    kinit(user, "Changed-pw1", "MEMORY:acl")


def test_getprinc_fields_and_kvno_after_password_change(kdc, principal):
    user = principal("u")
    info = getprinc(user)
    assert info["Attributes"] == "REQUIRES_PRE_AUTH"  # kdc.conf default_principal_flags = +preauth
    assert info["Policy"] == "[none]"
    assert info["Number of keys"] == "2"
    assert info["Maximum ticket life"] == "0 days 10:00:00" and info["Maximum renewable life"] == "7 days 00:00:00"
    assert info["Password expiration date"] == "[never]" and info["Expiration date"] == "[never]"
    assert info["Last modified"].endswith("(root/admin@LEARN.LOCAL)")  # kadmin.local 은 root/admin 으로 기록
    out = kadmin_local(f"getprinc {user}")
    assert re.findall(r"^Key: vno (\d+)", out, re.M) == ["1", "1"]
    # 비밀번호를 바꾸면 모든 키의 kvno 가 1 오른다. 수정자는 원격 kadmin 의 admin/admin
    kadmin(f"cpw -pw Changed-pw1 {user}")
    out = kadmin_local(f"getprinc {user}")
    assert re.findall(r"^Key: vno (\d+)", out, re.M) == ["2", "2"]
    assert "(admin/admin@LEARN.LOCAL)" in getprinc(user)["Last modified"]
    kadmin(f"cpw -randkey {user}")  # 서비스 계정처럼 임의 키 → 비밀번호로는 못 들어간다
    assert re.findall(r"^Key: vno (\d+)", kadmin_local(f"getprinc {user}"), re.M) == ["3", "3"]
    with pytest.raises(krb5.Krb5Error) as e:
        kinit(user, "Changed-pw1", "MEMORY:kv")
    assert e.value.err_code == -1765328360  # PREAUTH_FAILED
    # 키 하나만 두기 (-e), 이름 바꾸기
    kadmin(f"cpw -pw Changed-pw2 -e aes128-cts-hmac-sha1-96:normal {user}")
    assert re.findall(r"^Key: vno (\d+), (\S+)", kadmin_local(f"getprinc {user}"), re.M) == [("4", "aes128-cts-hmac-sha1-96")]
    new = user.replace("learn-u-", "learn-renamed-")
    assert f'Principal "{user}" renamed to "{new}".' in kadmin(f"renprinc -force {user} {new}")
    assert getprinc(user) is None and getprinc(new)["Number of keys"] == "1"
    kadmin(f"renprinc -force {new} {user}")  # 픽스처가 지울 수 있게 되돌린다


def test_attributes_and_expiry_block_kinit(kdc, principal):
    user = principal("u")
    kinit(user, USER_PASSWORD, "MEMORY:attr")
    # -allow_tix: 티켓 발급 금지 (계정 비활성화). KDC 는 "credentials have been revoked"
    kadmin(f"modprinc -allow_tix {user}")
    assert "DISALLOW_ALL_TIX" in getprinc(user)["Attributes"]
    with pytest.raises(krb5.Krb5Error) as e:
        kinit(user, USER_PASSWORD, "MEMORY:attr")
    assert e.value.err_code == -1765328366 and "revoked" in str(e.value)  # KRB5KDC_ERR_CLIENT_REVOKED
    kadmin(f"modprinc +allow_tix {user}")
    # expire: 계정 만료
    kadmin(f"modprinc -expire 2020-01-01 {user}")  # 따옴표를 붙이면 kadmin 의 파서가 그대로 날짜로 봐서 "Invalid date specification"
    with pytest.raises(krb5.Krb5Error) as e:
        kinit(user, USER_PASSWORD, "MEMORY:attr")
    assert e.value.err_code == -1765328383 and "entry in database has expired" in str(e.value)  # KRB5KDC_ERR_NAME_EXP
    kadmin(f"modprinc -expire never {user}")
    # pwexpire / +needchange: 비밀번호 만료. kinit 은 바로 새 비밀번호를 받아 바꾼 뒤 로그인한다
    kadmin(f"modprinc +needchange {user}")
    assert "REQUIRES_PWCHANGE" in getprinc(user)["Attributes"]
    with pytest.raises(krb5.Krb5Error) as e:
        kinit(user, USER_PASSWORD, "MEMORY:attr")
    assert e.value.err_code == -1765328361 and "Password has expired" in str(e.value)  # KRB5KDC_ERR_KEY_EXP
    p = cli("kinit", user, env={"KRB5CCNAME": "MEMORY:attr2"}, input=f"{USER_PASSWORD}\nChanged-pw1\nChanged-pw1\n")
    assert "Password expired.  You must change it now." in p.stdout and "Enter it again:" in p.stdout  # "Password changed." 는 찍지 않는다
    assert "REQUIRES_PWCHANGE" not in getprinc(user)["Attributes"]
    kinit(user, "Changed-pw1", "MEMORY:attr")
    # 프린시펄별 최대 티켓 수명은 KDC max_life 보다 작게 더 줄일 수 있다
    kadmin(f"modprinc -maxlife 1h {user}")
    creds = kinit(user, "Changed-pw1", "MEMORY:attr")
    assert creds.times.endtime - creds.times.starttime == 3600


def test_password_policy_length_classes_history(kdc, principal, policy):
    pol = policy("-minlength 8 -minclasses 2 -history 3 -maxlife 30d")
    out = kadmin(f"getpol {pol}")
    assert "Minimum password length: 8" in out and "Minimum number of password character classes: 2" in out
    assert "Number of old keys kept: 3" in out and "Maximum password life: 30 days 00:00:00" in out
    # 정책은 addprinc 때부터 적용된다
    out = kadmin(f"addprinc -policy {pol} -pw short {unique('p')}", check=False)
    assert "Password is too short while creating" in out
    out = kadmin(f"addprinc -policy {pol} -pw longlonglong {unique('p')}", check=False)
    assert "Password does not contain enough character classes" in out
    user = principal("p", password="Longer-pw1", opts=f"-policy {pol}")
    info = getprinc(user)
    assert info["Policy"] == pol
    assert info["Password expiration date"] != "[never]"  # maxlife 30d 가 pwexpire 를 채운다
    # kpasswd(464 포트, 본인 비밀번호 변경): 옛 비밀번호 → 새 비밀번호 2번. history 3 이라 직전 비밀번호 재사용은 거부
    p = cli("kpasswd", user, input="Longer-pw1\nAnother-pw2\nAnother-pw2\n")
    assert "Password changed." in p.stdout
    p = cli("kpasswd", user, input="Another-pw2\nLonger-pw1\nLonger-pw1\n", check=False)
    assert p.returncode != 0 and "New password was used previously" in p.stdout + p.stderr
    p = cli("kpasswd", user, input="Another-pw2\nshort\nshort\n", check=False)
    assert "New password is too short" in p.stdout + p.stderr
    # 관리자의 cpw 도 같은 정책을 받는다 (history 포함)
    out = kadmin(f"cpw -pw Longer-pw1 {user}", check=False)
    assert "Cannot reuse password" in out
    kadmin(f"cpw -pw Third-pw3 {user}")
    kinit(user, "Third-pw3", "MEMORY:pol")


def test_lockout_after_failed_attempts_and_unlock(kdc, principal, policy):
    pol = policy("-maxfailure 3 -failurecountinterval 5m -lockoutduration 10m")
    user = principal("lock", opts=f"-policy {pol}")
    for _ in range(3):
        with pytest.raises(krb5.Krb5Error) as e:
            kinit(user, "bad", "MEMORY:lock")
        assert e.value.err_code == -1765328360  # PREAUTH_FAILED
    info = getprinc(user)
    assert info["Failed password attempts"] == "3" and info["Last failed authentication"] != "[never]"
    # 4번째부터는 비밀번호가 맞아도 잠김 (lockoutduration 동안)
    with pytest.raises(krb5.Krb5Error) as e:
        kinit(user, USER_PASSWORD, "MEMORY:lock")
    assert e.value.err_code == -1765328366 and "revoked" in str(e.value)  # CLIENT_REVOKED
    kadmin(f"modprinc -unlock {user}")
    assert getprinc(user)["Failed password attempts"] == "0"
    kinit(user, USER_PASSWORD, "MEMORY:lock")
    # 성공하면 실패 카운트가 0 으로 돌아간다
    with pytest.raises(krb5.Krb5Error):
        kinit(user, "bad", "MEMORY:lock")
    assert getprinc(user)["Failed password attempts"] == "1"
    kinit(user, USER_PASSWORD, "MEMORY:lock")
    assert getprinc(user)["Failed password attempts"] == "0"
    # 정책 없는 프린시펄은 아무리 틀려도 잠기지 않는다
    free = principal("free")
    for _ in range(5):
        with pytest.raises(krb5.Krb5Error):
            kinit(free, "bad", "MEMORY:lock")
    assert getprinc(free)["Failed password attempts"] == "5"
    kinit(free, USER_PASSWORD, "MEMORY:lock")


def test_pykrb5_set_password_and_delete(kdc, principal):
    user = principal("sp")
    ctx = krb5.init_context()
    opt = krb5.get_init_creds_opt_alloc(ctx)
    # 비밀번호 변경은 TGT 가 아니라 kadmin/changepw 서비스 티켓(AS 교환으로 직접, 수명 5분) 으로 한다. TGT 를 주면 "Failed reading application request"
    tgt = kinit(user, USER_PASSWORD, "MEMORY:sp")
    r = krb5.set_password(ctx, tgt, b"Changed-pw9")
    assert r.result_code == 3 and r.result_code_string == b"Authentication error"
    creds = krb5.get_init_creds_password(ctx, krb5.parse_name_flags(ctx, user.encode()), opt, USER_PASSWORD.encode(), in_tkt_service=b"kadmin/changepw")
    assert creds.server.name == b"kadmin/changepw@LEARN.LOCAL" and creds.times.endtime - creds.times.starttime == 300
    r = krb5.set_password(ctx, creds, b"Changed-pw9")  # kpasswd 프로토콜(RFC 3244) 로 464 포트에
    assert r.result_code == 0 and r.result_code_string == b"Success"
    kinit(user, "Changed-pw9", "MEMORY:sp")
    # 삭제 뒤엔 캐시의 TGT 는 남지만(만료까지) 새 로그인은 안 된다
    kadmin(f"delprinc -force {user}")
    assert getprinc(user) is None
    with pytest.raises(krb5.Krb5Error) as e:
        kinit(user, "Changed-pw9", "MEMORY:sp")
    assert e.value.err_code == -1765328378  # C_PRINCIPAL_UNKNOWN
