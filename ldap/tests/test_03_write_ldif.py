"""notes/03-write-ldif.md 의 증거: add/modify/delete/modrdn 의미론과 오류 코드, 원자성, 컨트롤/트랜잭션, LDIF 와 ldapmodify."""
import base64
import subprocess

import pytest
from ldap3 import BASE as SCOPE_BASE
from ldap3 import LEVEL, MODIFY_ADD, MODIFY_DELETE, MODIFY_INCREMENT, MODIFY_REPLACE, SUBTREE
from ldap3.core.exceptions import LDAPEntryAlreadyExistsResult, LDAPNoSuchObjectResult, LDAPObjectClassError
from ldap3.operation.search import compile_filter, parse_filter
from ldap3.protocol.controls import build_control
from pyasn1.type import namedtype, univ

from conftest import ADMIN_DN, ADMIN_PW, CONTAINER, bind, search

ASSERTION = "1.3.6.1.1.12"
TXN_START, TXN_SPEC, TXN_END = "1.3.6.1.1.21.1", "1.3.6.1.1.21.2", "1.3.6.1.1.21.3"


def one(admin, dn, *attrs):
    return search(admin, dn, scope=SCOPE_BASE, attributes=list(attrs))[0][1]


def test_add_and_delete_errors(admin, ou):
    dn = f"cn=a,{ou}"
    assert admin.add(dn, ["person"], {"sn": "a"}), admin.result
    assert not admin.add(dn, ["person"], {"sn": "a"})
    assert admin.result["result"] == 68 and admin.result["description"] == "entryAlreadyExists"
    assert not admin.add(f"cn=x,ou=missing,{ou}", ["person"], {"sn": "x"})
    assert admin.result["result"] == 32 and admin.result["dn"] == ou  # matchedDN: 존재하는 가장 가까운 조상
    assert not admin.delete(f"cn=nothing,{ou}") and admin.result["result"] == 32
    assert not admin.modify(f"cn=nothing,{ou}", {"sn": [(MODIFY_REPLACE, ["x"])]}) and admin.result["result"] == 32
    with pytest.raises(LDAPObjectClassError):  # ldap3 가 먼저 막는다
        admin.add(f"cn=noclass,{ou}", None, {"sn": "x", "cn": "noclass"})
    rc, out = ldapmodify(f"dn: cn=noclass,{ou}\nsn: x\n", "-a")
    assert rc == 65 and "no objectClass attribute" in out


def test_delete_requires_leaf(admin, ou):
    parent = f"ou=branch,{ou}"
    assert admin.add(parent, ["organizationalUnit"]) and admin.add(f"cn=leaf,{parent}", ["person"], {"sn": "l"})
    assert not admin.delete(parent)
    assert admin.result["result"] == 66 and admin.result["description"] == "notAllowedOnNonLeaf"  # 예측 2 맞음: 서브트리 삭제는 없다
    assert admin.delete(f"cn=leaf,{parent}") and admin.delete(parent)


def test_modify_value_level_semantics(admin, ou):
    dn = f"cn=m,{ou}"
    assert admin.add(dn, ["inetOrgPerson"], {"sn": "m", "mail": ["a@x", "b@x"], "description": "d"}), admin.result
    assert admin.modify(dn, {"mail": [(MODIFY_DELETE, ["a@x"])]}) and one(admin, dn, "mail")["mail"] == ["b@x"]
    assert not admin.modify(dn, {"mail": [(MODIFY_DELETE, ["zzz@x"])]})
    assert admin.result["result"] == 16 and admin.result["description"] == "noSuchAttribute"  # 없는 값 삭제
    assert not admin.modify(dn, {"telephoneNumber": [(MODIFY_DELETE, [])]}) and admin.result["result"] == 16  # 없는 속성 통째 삭제
    assert admin.modify(dn, {"telephoneNumber": [(MODIFY_REPLACE, [])]})  # replace 빈 목록 = 삭제, 없어도 성공
    assert admin.modify(dn, {"mail": [(MODIFY_REPLACE, [])]}) and one(admin, dn, "mail")["mail"] == []
    assert admin.modify(dn, {"mail": [(MODIFY_ADD, ["c@x"]), (MODIFY_ADD, ["d@x"]), (MODIFY_DELETE, ["c@x"])]})  # 같은 속성에 여러 변경, 순서대로
    assert one(admin, dn, "mail")["mail"] == ["d@x"]


def test_modify_is_atomic(admin, ou):
    dn = f"cn=atomic,{ou}"
    assert admin.add(dn, ["person"], {"sn": "a", "description": "before"}), admin.result
    # description 교체(정상) + mail 추가(person 의 MAY 가 아님 → 65) 를 한 modify 에
    assert not admin.modify(dn, {"description": [(MODIFY_REPLACE, ["after"])], "mail": [(MODIFY_ADD, ["a@x"])]})
    assert admin.result["result"] == 65
    assert one(admin, dn, "description")["description"] == ["before"]  # 예측 1 맞음: 아무것도 적용되지 않았다
    # 값 단위 오류(16) 도 마찬가지
    assert not admin.modify(dn, {"description": [(MODIFY_REPLACE, ["after"])], "sn": [(MODIFY_DELETE, ["nope"])]})
    assert admin.result["result"] == 16 and one(admin, dn, "description")["description"] == ["before"]


def test_modify_increment(admin, ou):
    dn = f"cn=inc,{ou}"
    assert admin.add(dn, ["inetOrgPerson", "posixAccount"], {"sn": "i", "uid": "inc", "uidNumber": 100, "gidNumber": 1, "homeDirectory": "/"})
    assert admin.modify(dn, {"uidNumber": [(MODIFY_INCREMENT, [5])]}), admin.result
    assert one(admin, dn, "uidNumber")["uidNumber"] == [105]  # 예측 5 맞음 (supportedFeatures 1.3.6.1.1.14)
    assert not admin.modify(dn, {"sn": [(MODIFY_INCREMENT, [1])]})  # 정수 문법이 아니면
    assert admin.result["result"] == 19 and "increment" in admin.result["message"].lower()


def test_modify_dn_rename_move_and_subtree(admin, ou):
    dn = f"cn=old,{ou}"
    assert admin.add(dn, ["person"], {"sn": "r"}), admin.result
    assert admin.modify_dn(dn, "cn=new", delete_old_dn=False), admin.result
    assert sorted(one(admin, f"cn=new,{ou}", "cn")["cn"]) == ["new", "old"]  # deleteoldrdn=0: 옛 RDN 값이 속성에 남는다
    assert admin.modify_dn(f"cn=new,{ou}", "cn=newer", delete_old_dn=True)
    assert sorted(one(admin, f"cn=newer,{ou}", "cn")["cn"]) == ["new", "old", "newer"] or one(admin, f"cn=newer,{ou}", "cn")["cn"] == ["old", "newer"]
    sub = f"ou=sub,{ou}"
    assert admin.add(sub, ["organizationalUnit"])
    assert admin.modify_dn(f"cn=newer,{ou}", "cn=newer", new_superior=sub), admin.result  # 이동
    assert one(admin, f"cn=newer,{sub}", "sn")["sn"] == ["r"]
    assert not admin.modify_dn(f"cn=newer,{sub}", "cn=newer", new_superior=f"ou=none,{ou}")
    assert admin.result["result"] == 32


def test_subtree_rename_is_supported_by_mdb(admin, ou):
    # 예측 2 틀림: 자식이 있는 엔트리의 modrdn(서브트리 rename) 을 mdb 가 지원한다. entryUUID 는 그대로
    sub = f"ou=tree,{ou}"
    assert admin.add(sub, ["organizationalUnit"]) and admin.add(f"cn=c,{sub}", ["person"], {"sn": "c"})
    uuid_before = one(admin, f"cn=c,{sub}", "entryUUID")["entryUUID"]
    assert admin.modify_dn(sub, "ou=tree2"), admin.result
    assert one(admin, f"cn=c,ou=tree2,{ou}", "entryUUID")["entryUUID"] == uuid_before


def test_quirk_rename_parent_after_moving_in_an_older_child(admin, ou):
    # 2.6.10 에서 관찰: 새 부모 ou 보다 먼저 만들어진(entry id 가 작은) 엔트리를 new_superior 로 그 ou 에 옮긴 뒤
    # 부모 ou 를 rename 하면 80 "DN index add failed". 부모가 먼저 만들어졌으면 성공한다. 바뀌면 이 테스트가 알려 준다
    assert admin.add(f"cn=older,{ou}", ["person"], {"sn": "o"})
    sub = f"ou=in,{ou}"
    assert admin.add(sub, ["organizationalUnit"])
    assert admin.modify_dn(f"cn=older,{ou}", "cn=older", new_superior=sub), admin.result
    assert not admin.modify_dn(sub, "ou=in2")
    assert admin.result["result"] == 80 and admin.result["message"] == "DN index add failed"
    assert one(admin, f"cn=older,{sub}", "sn")["sn"] == ["o"]  # 실패해도 데이터는 그대로
    sub2 = f"ou=in2,{ou}"
    assert admin.add(sub2, ["organizationalUnit"]) and admin.add(f"cn=younger,{ou}", ["person"], {"sn": "y"})
    assert admin.modify_dn(f"cn=younger,{ou}", "cn=younger", new_superior=sub2), admin.result
    assert admin.modify_dn(sub2, "ou=in3"), admin.result


def test_assertion_control_for_optimistic_concurrency(admin, ou):
    dn = f"cn=assert,{ou}"
    assert admin.add(dn, ["person"], {"sn": "a", "description": "v1"}), admin.result
    schema = admin.server.schema
    ctl = lambda flt: build_control(ASSERTION, True, compile_filter(parse_filter(flt, schema, True, True, None, True).elements[0]))
    assert admin.modify(dn, {"description": [(MODIFY_REPLACE, ["v2"])]}, controls=[ctl("(description=v1)")]), admin.result
    assert not admin.modify(dn, {"description": [(MODIFY_REPLACE, ["v3"])]}, controls=[ctl("(description=v1)")])
    assert admin.result["result"] == 122 and admin.result["description"] == "assertionFailed"  # 예측 6 맞음
    assert one(admin, dn, "description")["description"] == ["v2"]
    assert not admin.delete(dn, controls=[ctl("(description=v1)")]) and admin.result["result"] == 122


class TxnEnd(univ.Sequence):
    componentType = namedtype.NamedTypes(
        namedtype.DefaultedNamedType("commit", univ.Boolean(True)),
        namedtype.NamedType("identifier", univ.OctetString()))


def test_ldap_transaction_abort_discards_all(admin, ou):
    dn1, dn2 = f"cn=t1,{ou}", f"cn=t2,{ou}"
    for dn in (dn1, dn2):
        assert admin.add(dn, ["person"], {"sn": "t", "description": "old"}), admin.result
    assert admin.extended(TXN_START), admin.result
    txn_id = admin.result["responseValue"]
    assert txn_id == b""  # OpenLDAP 은 연결당 트랜잭션 하나라 식별자가 빈 문자열이다
    spec = build_control(TXN_SPEC, True, txn_id, encode_control_value=False)
    assert admin.modify(dn1, {"description": [(MODIFY_REPLACE, ["new"])]}, controls=[spec]), admin.result
    assert admin.modify(dn2, {"description": [(MODIFY_REPLACE, ["new"])]}, controls=[spec]), admin.result
    assert one(admin, dn1, "description")["description"] == ["old"]  # 트랜잭션 안의 변경은 끝나기 전엔 보이지 않는다
    end = TxnEnd(); end["commit"] = False; end["identifier"] = txn_id
    assert admin.extended(TXN_END, end), admin.result
    assert one(admin, dn1, "description")["description"] == ["old"] and one(admin, dn2, "description")["description"] == ["old"]  # 예측 7 맞음
    # commit
    assert admin.extended(TXN_START); txn_id = admin.result["responseValue"]
    spec = build_control(TXN_SPEC, True, txn_id, encode_control_value=False)
    assert admin.modify(dn1, {"description": [(MODIFY_REPLACE, ["new"])]}, controls=[spec])
    assert admin.modify(dn2, {"description": [(MODIFY_REPLACE, ["new"])]}, controls=[spec])
    end = TxnEnd(); end["commit"] = True; end["identifier"] = txn_id
    assert admin.extended(TXN_END, end), admin.result
    assert one(admin, dn1, "description")["description"] == ["new"] and one(admin, dn2, "description")["description"] == ["new"]


def test_raise_exceptions_mode(ou):
    conn = bind(ADMIN_DN, ADMIN_PW, raise_exceptions=True)
    dn = f"cn=exc,{ou}"
    assert conn.add(dn, ["person"], {"sn": "e"})
    with pytest.raises(LDAPEntryAlreadyExistsResult):
        conn.add(dn, ["person"], {"sn": "e"})
    with pytest.raises(LDAPNoSuchObjectResult):
        conn.delete(f"cn=none,{ou}")
    assert conn.search(ou, "(cn=zzz)", attributes=[]) is False  # 0 건은 예외가 아니다
    conn.unbind()


def ldapmodify(ldif, *flags):
    r = subprocess.run(["docker", "exec", "-i", CONTAINER, "ldapmodify", "-x", "-H", "ldap://localhost", "-D", ADMIN_DN, "-w", ADMIN_PW, *flags],
                       input=ldif, capture_output=True, text=True)
    return r.returncode, r.stdout + r.stderr


def test_ldif_changetypes_with_ldapmodify(admin, ou):
    korean = base64.b64encode("김민수".encode()).decode()
    ldif = f"""dn: cn=ldif1,{ou}
changetype: add
objectClass: inetOrgPerson
cn: ldif1
sn:: {korean}
description: a long value that is folded onto
  the next line with a leading space
mail: ldif1@learn.local

dn: cn=ldif1,{ou}
changetype: modify
replace: mail
mail: new@learn.local
-
add: telephoneNumber
telephoneNumber: 010
-
delete: description
-

dn: ou=moved,{ou}
changetype: add
objectClass: organizationalUnit

dn: cn=ldif1,{ou}
changetype: modrdn
newrdn: cn=ldif2
deleteoldrdn: 1
newsuperior: ou=moved,{ou}

dn: cn=gone,{ou}
changetype: delete
"""
    rc, out = ldapmodify(ldif)
    assert rc == 32 and 'ldap_delete: No such object (32)' in out  # 예측 8: 마지막 delete 에서 멈춘다 (앞의 것은 이미 적용됨)
    e = one(admin, f"cn=ldif2,ou=moved,{ou}", "sn", "mail", "telephoneNumber", "description", "cn")
    assert e["sn"] == ["김민수"] and e["mail"] == ["new@learn.local"] and e["telephoneNumber"] == ["010"]
    assert e["description"] == [] and e["cn"] == ["ldif2"]
    # -c: 오류를 건너뛰고 계속
    ldif = f"""dn: cn=gone,{ou}
changetype: delete

dn: cn=after,{ou}
changetype: add
objectClass: person
sn: after
"""
    rc, out = ldapmodify(ldif, "-c")
    assert rc == 32 and one(admin, f"cn=after,{ou}", "sn")["sn"] == ["after"]
    # ldapadd 형식(changetype 없음) 은 ldapmodify -a
    rc, out = ldapmodify(f"dn: cn=plain,{ou}\nobjectClass: person\nsn: p\n", "-a")
    assert rc == 0 and one(admin, f"cn=plain,{ou}", "sn")["sn"] == ["p"]


def test_ldif_export_with_ldap3(admin, ou):
    assert admin.add(f"cn=exp,{ou}", ["person"], {"sn": "김", "description": "x"}), admin.result
    admin.search(f"cn=exp,{ou}", "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["*"])
    ldif = admin.response_to_ldif()
    assert f"dn: cn=exp,{ou}" in ldif and "sn:: 6rmA" in ldif  # 비ASCII 는 base64 (::)
    assert "version: 1" in ldif
