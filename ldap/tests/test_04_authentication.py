"""notes/04-authentication.md 의 증거: bind 종류, userPassword 해시, Password Modify 확장 연산, compare, 검색 뒤 bind 패턴, 설정 스위치."""
import base64
import hashlib

import pytest
from ldap3 import BASE as SCOPE_BASE
from ldap3 import MODIFY_ADD, MODIFY_DELETE, MODIFY_REPLACE
from ldap3.core.exceptions import LDAPInsufficientAccessRightsResult

from conftest import ADMIN_DN, ADMIN_PW, BASE, GROUPS, PEOPLE, SERVICES, USER_PW, bind, docker_exec, docker_logs, search, try_bind, unique, user_dn, wait_for

FRONTEND = "olcDatabase={-1}frontend,cn=config"


def pw_of(admin, dn):
    return search(admin, dn, scope=SCOPE_BASE, attributes=["userPassword"])[0][1]["userPassword"]


@pytest.fixture(scope="module")
def person(admin, ou):
    """비밀번호 실험용 엔트리 (시드 사용자는 건드리지 않는다)."""
    dn = f"uid=pwtest,{ou}"
    assert admin.add(dn, ["inetOrgPerson"], {"sn": "pw", "cn": "pwtest", "uid": "pwtest"}), admin.result
    return dn


def test_seed_password_is_ssha_and_verifiable(admin):
    stored = pw_of(admin, user_dn("alice"))[0]
    assert stored.startswith(b"{SSHA}")
    raw = base64.b64decode(stored[6:])
    digest, salt = raw[:20], raw[20:]
    assert hashlib.sha1(USER_PW.encode() + salt).digest() == digest  # 예측 1 맞음: SSHA = sha1(pw + salt) || salt
    assert hashlib.sha1(b"wrong" + salt).digest() != digest


def test_bind_requires_userpassword_on_the_entry(admin, ou):
    ok, r = try_bind(PEOPLE, USER_PW)  # ou 엔트리엔 userPassword 가 없다
    assert not ok and r["result"] == 49
    ok, r = try_bind(f"cn=data-eng,{GROUPS}", USER_PW)
    assert not ok and r["result"] == 49
    ok, r = try_bind(f"cn=svc-etl,{SERVICES}", USER_PW)  # simpleSecurityObject 서비스 계정
    assert ok and r["whoami"] == f"dn:cn=svc-etl,{SERVICES}"


def test_modify_stores_plaintext_but_passwd_exop_hashes(admin, person):
    assert admin.modify(person, {"userPassword": [(MODIFY_REPLACE, ["plain-pw"])]}), admin.result
    assert pw_of(admin, person) == [b"plain-pw"]  # 예측 2 맞음: modify 는 값을 그대로 저장한다
    assert try_bind(person, "plain-pw")[0]  # 평문 저장도 bind 는 된다 (서버가 scheme 없는 값은 평문 비교)
    assert admin.modify(person, {"userPassword": [(MODIFY_REPLACE, ["{CLEARTEXT}clear-pw"])]})
    assert not try_bind(person, "clear-pw")[0] and not try_bind(person, "{CLEARTEXT}clear-pw")[0]  # 이 빌드는 {CLEARTEXT} 스킴을 모른다 → 모르는 스킴은 항상 실패
    assert docker_exec("slappasswd", "-s", "x", "-h", "{CLEARTEXT}").strip() == "x"  # slappasswd 도 접두사 없이 평문을 낸다
    md5 = "{MD5}" + base64.b64encode(hashlib.md5(b"md5-pw").digest()).decode()
    assert admin.modify(person, {"userPassword": [(MODIFY_REPLACE, [md5])]}) and try_bind(person, "md5-pw")[0]  # 내장 스킴 {MD5}/{SMD5}/{SHA}/{SSHA}/{CRYPT}
    pre = docker_exec("slappasswd", "-s", "pre-hashed", "-h", "{SSHA}").strip()
    assert admin.modify(person, {"userPassword": [(MODIFY_REPLACE, [pre])]})
    assert try_bind(person, "pre-hashed")[0]  # 미리 해시한 값을 넣는 것은 괜찮다
    # Password Modify 확장 연산 (RFC 3062) 은 서버가 olcPasswordHash(기본 {SSHA}) 로 해시한다
    assert admin.extend.standard.modify_password(person, None, "exop-pw"), admin.result
    assert pw_of(admin, person)[0].startswith(b"{SSHA}") and try_bind(person, "exop-pw")[0]


def test_self_password_change_checks_old_password(person):
    me = bind(person, "exop-pw")
    assert not me.extend.standard.modify_password(person, "wrong-old", "self-pw")
    assert me.result["result"] == 53 and me.result["description"] == "unwillingToPerform"  # 예측 3 일부 틀림: 49 가 아니라 53
    assert me.result["message"] == "unwilling to verify old password"
    assert me.extend.standard.modify_password(person, "exop-pw", "self-pw"), me.result  # ACL: userPassword by self write
    me.unbind()
    assert try_bind(person, "self-pw")[0] and not try_bind(person, "exop-pw")[0]
    me = bind(person, "self-pw")
    assert not me.extend.standard.modify_password(user_dn("alice"), None, "hijack")  # 남의 비밀번호는 안 된다
    assert me.result["result"] == 50 and me.result["description"] == "insufficientAccessRights"
    me.unbind()


def test_server_generates_password_when_new_is_omitted(admin, person):
    assert admin.extend.standard.modify_password(person, None, None), admin.result
    generated = admin.result["new_password"]
    assert isinstance(generated, str) and len(generated) >= 8  # 예측 3 맞음
    assert try_bind(person, generated)[0]


def test_password_hash_scheme_argon2(config, admin, person):
    mods = search(config, "cn=config", "(objectClass=olcModuleList)", attributes=["olcModuleLoad"])[0]
    loaded = [m.split("}")[-1] for m in mods[1]["olcModuleLoad"]]
    if "argon2.la" not in loaded:
        assert config.modify(mods[0], {"olcModuleLoad": [(MODIFY_ADD, ["argon2.la"])]}), config.result  # 동적 모듈 로드 (재시작 없음)
    assert config.modify(FRONTEND, {"olcPasswordHash": [(MODIFY_REPLACE, ["{ARGON2}"])]}), config.result
    try:
        assert admin.extend.standard.modify_password(person, None, "argon-pw"), admin.result
        stored = pw_of(admin, person)[0]
        assert stored.startswith(b"{ARGON2}$argon2id$")  # 예측 4 맞음
        assert try_bind(person, "argon-pw")[0] and not try_bind(person, "exop-pw")[0]
        out = docker_exec("slappasswd", "-s", "x", "-h", "{ARGON2}", "-o", "module-load=argon2")
        assert out.startswith("{ARGON2}$argon2id$")  # CLI 는 모듈을 따로 지정해야 한다
    finally:
        assert config.modify(FRONTEND, {"olcPasswordHash": [(MODIFY_REPLACE, ["{SSHA}"])]}), config.result
    assert admin.extend.standard.modify_password(person, None, "back-pw") and pw_of(admin, person)[0].startswith(b"{SSHA}")
    # 옛 해시 scheme 의 값도 모듈만 있으면 계속 검증된다 (해시 교체는 다음 비밀번호 변경 때 일어난다)


def test_compare_operation_on_userpassword(admin):
    # 예측 5 틀림: compare 는 비밀번호 검증이 아니라 저장된 바이트(octetStringMatch) 비교다. 해시 저장이면 평문은 compareFalse
    assert admin.compare(user_dn("alice"), "userPassword", USER_PW) is False
    assert admin.result["description"] == "compareFalse" and admin.result["result"] == 5
    stored = pw_of(admin, user_dn("alice"))[0]
    assert admin.compare(user_dn("alice"), "userPassword", stored) is True and admin.result["result"] == 6  # 해시 값 그대로면 True
    assert admin.search(PEOPLE, f"(userPassword={USER_PW})", attributes=[]) is False  # 필터도 마찬가지
    assert admin.compare(user_dn("alice"), "mail", "ALICE@learn.local") is True  # 일반 속성은 매칭 규칙으로
    anon = bind()
    assert anon.compare(user_dn("alice"), "userPassword", USER_PW) is False
    assert anon.result["description"] == "insufficientAccessRights"  # auth 권한은 bind 에만 쓰이고 compare 엔 모자란다
    assert anon.compare(user_dn("alice"), "mail", "alice@learn.local") is True  # by * read 라 가능
    anon.unbind()
    alice = bind(user_dn("alice"), USER_PW)
    assert alice.compare(user_dn("bob"), "userPassword", USER_PW) is False and alice.result["description"] == "insufficientAccessRights"
    alice.unbind()


def test_search_then_bind_pattern_with_service_account(ldap_server):
    svc = bind(f"cn=svc-grafana,{SERVICES}", USER_PW, srv=ldap_server)
    login, password = "ALICE", USER_PW  # 사용자가 입력한 로그인 이름 (대소문자 다름)
    rows = search(svc, PEOPLE, f"(&(objectClass=inetOrgPerson)(uid={login}))", attributes=["cn"])
    assert len(rows) == 1
    dn = rows[0][0]
    assert dn == user_dn("alice")  # 디렉터리가 돌려준 정확한 DN 으로 bind 한다
    ok, r = try_bind(dn, password)
    assert ok and r["whoami"] == f"dn:{dn}"
    assert search(svc, PEOPLE, "(uid=nobody)", attributes=[]) == []  # 사용자 없음 → 로그인 실패 (bind 를 시도조차 안 한다)
    svc.unbind()


def test_bind_is_logged_without_password(admin):
    marker = unique("bindlog")
    try_bind(f"uid={marker},{PEOPLE}", "secret-value-123")
    logs = wait_for(lambda: docker_logs("20s") if marker in docker_logs("20s") else None, what="bind 로그")
    line = next(l for l in logs.splitlines() if marker in l and "BIND" in l)
    assert "method=128" in line and "secret-value-123" not in logs  # method=128 = simple
    assert "err=49" in logs


def test_sasl_mechanisms_over_tcp_and_ldapi(ldap_server):
    anon = bind(srv=ldap_server)
    anon.search("", "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["supportedSASLMechanisms"])
    assert anon.response[0]["attributes"]["supportedSASLMechanisms"] == []  # 예측 6 맞음: TCP 에선 아무 SASL 도 없다
    anon.unbind()
    out = docker_exec("ldapsearch", "-Y", "EXTERNAL", "-Q", "-LLL", "-H", "ldapi:///", "-b", "", "-s", "base", "supportedSASLMechanisms")
    assert "supportedSASLMechanisms: EXTERNAL" in out  # ldapi 에서만 EXTERNAL (peercred)


def test_require_authc_blocks_anonymous_operations(config):
    assert config.modify(FRONTEND, {"olcRequires": [(MODIFY_REPLACE, ["authc"])]}), config.result
    try:
        anon = bind()
        anon.search(BASE, "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["dc"])
        assert anon.result["result"] == 53 and anon.result["message"] == "authentication required"  # 예측 7 맞음 (코드는 50 이 아니라 53)
        anon.search("", "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["namingContexts"])
        assert anon.result["result"] == 53  # rootDSE 도 막힌다 (compose 헬스체크 ldapsearch -x 가 깨진다)
        anon.unbind()
        alice = bind(user_dn("alice"), USER_PW)  # bind 자체는 허용
        assert search(alice, BASE, scope=SCOPE_BASE, attributes=["dc"])[0][1]["dc"] == ["learn"]
        alice.unbind()
    finally:
        assert config.modify(FRONTEND, {"olcRequires": [(MODIFY_DELETE, [])]}), config.result
    anon = bind(); anon.search(BASE, "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["dc"]); assert anon.result["result"] == 0; anon.unbind()
