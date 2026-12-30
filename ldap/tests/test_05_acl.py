"""notes/05-acl.md 의 증거: olcAccess 문법, 첫 매치/순서, 접근 레벨, 그룹 위임, add/delete 레벨, break, slapacl."""
import pytest
from ldap3 import BASE as SCOPE_BASE
from ldap3 import LEVEL, MODIFY_REPLACE, SUBTREE

from conftest import ADMIN_DN, BASE, GROUPS, PEOPLE, USER_PW, bind, docker_exec, search, user_dn

DB = "olcDatabase={1}mdb,cn=config"
BASE_RULES = ["to attrs=userPassword by self write by anonymous auth by * none", "to * by self write by * read"]


def set_acl(config, rules):
    assert config.modify(DB, {"olcAccess": [(MODIFY_REPLACE, rules)]}), config.result


@pytest.fixture(scope="module", autouse=True)
def restore_acl(config):
    original = search(config, DB, scope=SCOPE_BASE, attributes=["olcAccess"])[0][1]["olcAccess"]
    assert [r.split("}", 1)[1] for r in original] == BASE_RULES, original
    yield
    set_acl(config, original)


@pytest.fixture(scope="module")
def entries(admin, ou):
    for uid in ("u1", "u2"):
        assert admin.add(f"uid={uid},{ou}", ["inetOrgPerson", "posixAccount"],
                         {"sn": uid, "cn": uid, "uid": uid, "mail": f"{uid}@x", "description": "d", "userPassword": USER_PW,
                          "uidNumber": 5001 if uid == "u1" else 5002, "gidNumber": 5000, "homeDirectory": f"/home/{uid}"}), admin.result
    return [f"uid=u1,{ou}", f"uid=u2,{ou}"]


def test_default_acl_self_write_everyone_read(admin, entries, config):
    set_acl(config, BASE_RULES)
    u1, u2 = entries
    me = bind(u1, USER_PW)
    assert search(me, u2, scope=SCOPE_BASE, attributes=["mail", "userPassword"])[0][1] == {"mail": ["u2@x"], "userPassword": []}  # 남의 비밀번호는 안 보인다
    assert search(me, u1, scope=SCOPE_BASE, attributes=["userPassword"])[0][1]["userPassword"][0] == USER_PW.encode()  # 자기 것은 보인다 (self write ⊇ read)
    assert not me.modify(u2, {"description": [(MODIFY_REPLACE, ["x"])]}) and me.result["result"] == 50
    assert me.modify(u1, {"description": [(MODIFY_REPLACE, ["mine"])]}), me.result
    assert me.modify(u1, {"uidNumber": [(MODIFY_REPLACE, [0])]}), me.result  # 예측 1 맞음: self write 는 민감 속성도 허용한다 (함정)
    assert search(admin, u1, scope=SCOPE_BASE, attributes=["uidNumber"])[0][1]["uidNumber"] == [0]
    assert admin.modify(u1, {"uidNumber": [(MODIFY_REPLACE, [5001])]})
    anon = bind()
    assert search(anon, u2, scope=SCOPE_BASE, attributes=["mail"])[0][1]["mail"] == ["u2@x"]  # 익명도 읽는다
    me.unbind(); anon.unbind()
    assert search(admin, u2, scope=SCOPE_BASE, attributes=["userPassword"])[0][1]["userPassword"] == [USER_PW.encode()]  # rootdn 은 ACL 밖


def test_first_match_wins_so_order_matters(config, entries, ou):
    u1, u2 = entries
    hide_mail = f'to dn.subtree="{ou}" attrs=mail by * none'
    set_acl(config, BASE_RULES + [hide_mail])  # to * 뒤에 두면
    anon = bind()
    assert search(anon, u2, scope=SCOPE_BASE, attributes=["mail"])[0][1]["mail"] == ["u2@x"]  # 예측 2 맞음: 효과 없음
    set_acl(config, [hide_mail] + BASE_RULES)  # 앞에 두면
    assert search(anon, u2, scope=SCOPE_BASE, attributes=["mail", "sn"])[0][1] == {"mail": [], "sn": ["u2"]}
    assert search(anon, ou, "(mail=u2@x)", attributes=[]) == []  # 필터에도 search 권한이 필요하다 (none 이면 매치 자체가 안 됨)
    assert search(anon, PEOPLE, "(mail=alice@learn.local)", attributes=[]) != []  # ou 밖은 그대로
    anon.unbind()


def test_group_based_delegation_and_users_vs_anonymous(config, entries, ou):
    u1, u2 = entries
    set_acl(config, [f'to dn.subtree="{ou}" attrs=description by group.exact="cn=data-eng,{GROUPS}" write by users read by * none'] + BASE_RULES)
    alice, carol, anon = bind(user_dn("alice"), USER_PW), bind(user_dn("carol"), USER_PW), bind()
    assert alice.modify(u2, {"description": [(MODIFY_REPLACE, ["by alice"])]}), alice.result  # data-eng 멤버
    assert not carol.modify(u2, {"description": [(MODIFY_REPLACE, ["by carol"])]}) and carol.result["result"] == 50
    assert search(carol, u2, scope=SCOPE_BASE, attributes=["description"])[0][1]["description"] == ["by alice"]  # users read
    assert search(anon, u2, scope=SCOPE_BASE, attributes=["description", "sn"])[0][1] == {"description": [], "sn": ["u2"]}
    for c in (alice, carol, anon):
        c.unbind()


def test_none_hides_existence_disclose_reveals_it(config, entries, ou):
    u1, u2 = entries
    set_acl(config, [f'to dn.subtree="{ou}" by users read by * none'] + BASE_RULES)
    anon = bind()
    anon.search(u2, "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["sn"])
    assert anon.result["result"] == 32  # 예측 3 맞음: 존재조차 숨긴다
    anon.search(ou, "(objectClass=*)", search_scope=SUBTREE, attributes=[])
    assert anon.result["result"] == 32  # base 가 숨겨진 서브트리 안이면 32
    assert search(anon, BASE, "(uid=u2)", scope=SUBTREE, attributes=[]) == []  # 바깥에서 서브트리 검색하면 그냥 빈 결과 (오류 아님)
    set_acl(config, [f'to dn.subtree="{ou}" by users read by * disclose'] + BASE_RULES)
    anon.search(u2, "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["sn"])
    assert anon.result["result"] == 50 and anon.result["description"] == "insufficientAccessRights"  # disclose: 있다는 건 알려 준다
    anon.unbind()


def test_write_on_children_and_entry_for_add_delete(config, entries, ou):
    set_acl(config, [f'to dn.subtree="{ou}" by dn.exact="{user_dn("alice")}" write by dn.exact="{user_dn("carol")}" add by users read'] + BASE_RULES)
    alice, carol, dave = bind(user_dn("alice"), USER_PW), bind(user_dn("carol"), USER_PW), bind(user_dn("dave"), USER_PW)
    assert alice.add(f"cn=by-alice,{ou}", ["person"], {"sn": "a"}), alice.result
    assert carol.add(f"cn=by-carol,{ou}", ["person"], {"sn": "c"}), carol.result  # add 레벨 (2.5+)
    assert not carol.delete(f"cn=by-carol,{ou}") and carol.result["result"] == 50  # 예측 4 맞음: 추가만 되고 삭제는 안 된다
    assert not carol.modify(f"cn=by-carol,{ou}", {"sn": [(MODIFY_REPLACE, ["x"])]}) and carol.result["result"] == 50
    assert not dave.add(f"cn=by-dave,{ou}", ["person"], {"sn": "d"}) and dave.result["result"] == 50
    assert alice.delete(f"cn=by-carol,{ou}") and alice.delete(f"cn=by-alice,{ou}")
    for c in (alice, carol, dave):
        c.unbind()


def test_break_continues_to_next_clause(config, entries, ou):
    u1, u2 = entries
    deny_dave = f'to dn.subtree="{ou}" by dn.exact="{user_dn("dave")}" none'
    allow_users = f'to dn.subtree="{ou}" by users read'
    set_acl(config, [deny_dave, allow_users] + BASE_RULES)
    dave = bind(user_dn("dave"), USER_PW)
    dave.search(u2, "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["sn"])
    assert dave.result["result"] == 32  # 첫 절에 매치 → none 으로 끝 (기본 stop)
    set_acl(config, [deny_dave + " break", allow_users] + BASE_RULES)
    assert search(dave, u2, scope=SCOPE_BASE, attributes=["sn"])[0][1]["sn"] == ["u2"]  # 예측 5 맞음: break 면 다음 절이 read 를 준다
    dave.unbind()


def test_slapacl_simulates_evaluation(config, entries, ou):
    u1, u2 = entries
    set_acl(config, BASE_RULES)
    slapacl = lambda *a: docker_exec("sh", "-c", "slapacl -F /etc/ldap/slapd.d " + " ".join(f"'{x}'" for x in a) + " 2>&1")  # 결과는 stderr 로 나온다
    out = slapacl("-b", u2, "-D", u1, "mail/read", "userPassword/read", "description/write")
    assert "read access to mail: ALLOWED" in out
    assert "read access to userPassword: DENIED" in out
    assert "write access to description: DENIED" in out
    out = slapacl("-b", u1, "-D", u1, "description/write")
    assert "write access to description: ALLOWED" in out
    out = slapacl("-b", u1, "-D", ADMIN_DN, "userPassword/manage")
    assert "manage access to userPassword: ALLOWED" in out  # rootdn


def test_safer_default_acl_protects_posix_attributes(config, entries, admin):
    u1, u2 = entries
    set_acl(config, [
        "to attrs=userPassword by self write by anonymous auth by * none",
        "to attrs=uid,uidNumber,gidNumber,homeDirectory,loginShell,objectClass by * read",  # self write 에서 뺀다
        "to * by self write by users read",  # 익명 read 제거
    ])
    me = bind(u1, USER_PW)
    assert not me.modify(u1, {"uidNumber": [(MODIFY_REPLACE, [0])]}) and me.result["result"] == 50
    assert me.modify(u1, {"description": [(MODIFY_REPLACE, ["still mine"])]}), me.result
    me.unbind()
    anon = bind()
    anon.search(u1, "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["uid"])
    assert anon.result["result"] == 32  # 속성 read 가 있어도 entry 의사 속성 read 가 없으면 엔트리 자체를 못 본다
    set_acl(config, [
        "to attrs=userPassword by self write by anonymous auth by * none",
        "to attrs=entry,uid,uidNumber,gidNumber,homeDirectory,loginShell,objectClass by * read",
        "to * by self write by users read",
    ])
    assert search(anon, u1, scope=SCOPE_BASE, attributes=["uid", "mail"])[0][1] == {"uid": ["u1"], "mail": []}
    anon.unbind()
