"""notes/01-data-model.md 의 증거: DN/RDN 정규화, 속성 문법과 매칭 규칙, objectClass 종류와 제약, 운영 속성."""
import datetime as dt

import pytest
from ldap3 import BASE as SCOPE_BASE
from ldap3 import LEVEL, MODIFY_ADD, MODIFY_DELETE, MODIFY_REPLACE
from ldap3.core.exceptions import LDAPInvalidDnError, LDAPInvalidValueError
from ldap3.utils.conv import escape_filter_chars
from ldap3.utils.dn import escape_rdn, parse_dn, safe_dn

from conftest import PEOPLE, docker_exec, search, user_dn


def test_dn_matching_ignores_case_and_spaces_but_returns_stored_form(admin):
    for form in ["UID=ALICE,OU=PEOPLE,DC=LEARN,DC=LOCAL", "uid=Alice,ou=People,dc=learn,dc=local"]:
        rows = search(admin, form, scope=SCOPE_BASE, attributes=["uid"])
        assert rows[0][0] == user_dn("alice"), form  # 서버가 돌려주는 DN 은 저장된 원형
    # 쉼표 뒤 공백은 ldap3 가 클라이언트에서 거부한다 (RFC 4514 는 허용). 서버는 받아 준다 → CLI 로 확인
    with pytest.raises(LDAPInvalidDnError):
        admin.search("uid=alice, ou=people, dc=learn, dc=local", "(objectClass=*)", search_scope=SCOPE_BASE)
    out = docker_exec("ldapsearch", "-x", "-LLL", "-H", "ldap://localhost", "-b", "uid=alice, ou=people, dc=learn, dc=local", "-s", "base", "uid")
    assert "dn: uid=alice,ou=people,dc=learn,dc=local" in out
    assert parse_dn("uid=alice,ou=people,dc=learn,dc=local") == [("uid", "alice", ","), ("ou", "people", ","), ("dc", "learn", ","), ("dc", "local", "")]


def test_equality_matching_rules_per_attribute(admin):
    # cn: caseIgnoreMatch, mail: caseIgnoreIA5Match, uidNumber: integerMatch, uid: caseIgnoreMatch
    assert [dn for dn, _ in search(admin, PEOPLE, "(cn=ALICE   KIM)", attributes=[])] == [user_dn("alice")]  # 연속 공백도 하나로
    assert [dn for dn, _ in search(admin, PEOPLE, "(mail=Alice@LEARN.local)", attributes=[])] == [user_dn("alice")]
    assert [dn for dn, _ in search(admin, PEOPLE, "(uidNumber=010001)", attributes=[])] == [user_dn("alice")]  # 예측 4 맞음
    with pytest.raises(LDAPInvalidValueError):  # ldap3 가 스키마 문법(INTEGER) 으로 필터 값을 먼저 검사한다
        admin.search(PEOPLE, "(uidNumber=10001.0)", attributes=[])
    # 저장 값은 입력한 대소문자 그대로
    rows = search(admin, user_dn("alice"), scope=SCOPE_BASE, attributes=["cn", "mail"])
    assert rows[0][1] == {"cn": ["Alice Kim"], "mail": ["alice@learn.local"]}


def test_schema_describes_object_classes_and_attribute_types(ldap_server):
    schema = ldap_server.schema
    ioc = schema.object_classes["inetOrgPerson"]
    assert ioc.kind == "STRUCTURAL" and ioc.superior == ["organizationalPerson"]
    person = schema.object_classes["person"]
    assert set(person.must_contain) == {"sn", "cn"} and person.superior == ["top"]
    assert schema.object_classes["posixAccount"].kind == "AUXILIARY"
    assert schema.object_classes["top"].kind == "ABSTRACT"
    cn = schema.attribute_types["cn"]
    assert cn.superior == ["name"] and schema.attribute_types["name"].equality == ["caseIgnoreMatch"]
    assert schema.attribute_types["name"].syntax == "1.3.6.1.4.1.1466.115.121.1.15"  # DirectoryString
    assert schema.attribute_types["uidNumber"].single_value is True
    assert schema.attribute_types["mail"].equality == ["caseIgnoreIA5Match"]
    assert schema.attribute_types["userPassword"].syntax == "1.3.6.1.4.1.1466.115.121.1.40"  # Octet String: 비교 규칙 octetStringMatch
    assert schema.attribute_types["createTimestamp"].no_user_modification is True
    assert schema.attribute_types["createTimestamp"].usage == "DIRECTORY_OPERATION"


def test_rdn_value_must_be_present_in_entry(admin, ou):
    dn = f"cn=ghost,{ou}"
    # 예측 2 틀림: cn 을 안 줘도 64 가 아니라 성공. slapd 가 RDN 의 속성 값을 엔트리에 채워 넣는다
    assert admin.add(dn, ["person"], {"sn": "Ghost"}), admin.result
    assert search(admin, dn, scope=SCOPE_BASE, attributes=["cn"])[0][1]["cn"] == ["ghost"]
    # cn 에 다른 값만 있어도(cn=other) 성공하고 RDN 값이 다중값으로 덧붙는다
    assert admin.add(f"cn=ghost2,{ou}", ["person"], {"sn": "G", "cn": "other"}), admin.result
    assert search(admin, f"cn=ghost2,{ou}", scope=SCOPE_BASE, attributes=["cn"])[0][1]["cn"] == ["other", "ghost2"]
    # 엔트리의 RDN 값과 DN 의 RDN 이 "일치" 하면 되므로 대소문자는 달라도 된다
    assert admin.add(f"cn=Ghost Two,{ou}", ["person"], {"sn": "G", "cn": "GHOST TWO"}), admin.result


def test_structural_object_class_rules(admin, ou):
    assert not admin.add(f"cn=two,{ou}", ["inetOrgPerson", "organizationalUnit"], {"sn": "x", "ou": "x"})
    assert admin.result["result"] == 65 and "invalid structural object class chain" in admin.result["message"]
    assert not admin.add(f"cn=aux,{ou}", ["posixAccount"], {"uid": "aux", "uidNumber": 1, "gidNumber": 1, "homeDirectory": "/"})
    assert admin.result["result"] == 65 and "no structural object class provided" in admin.result["message"]
    # 같은 체인(person ⊂ organizationalPerson ⊂ inetOrgPerson) 은 함께 적어도 되고, structuralObjectClass 는 가장 아래 것
    dn = f"cn=chain,{ou}"
    assert admin.add(dn, ["person", "inetOrgPerson"], {"sn": "C"}), admin.result
    rows = search(admin, dn, scope=SCOPE_BASE, attributes=["objectClass", "structuralObjectClass"])
    assert rows[0][1]["structuralObjectClass"] == ["inetOrgPerson"]
    assert set(rows[0][1]["objectClass"]) == {"person", "inetOrgPerson"}  # top/organizationalPerson 은 자동으로 추가되지 않는다
    # 구조적 objectClass 는 바꿀 수 없다 (inetOrgPerson → organizationalRole)
    assert not admin.modify(dn, {"objectClass": [(MODIFY_REPLACE, ["organizationalRole"])]})
    assert admin.result["result"] == 69 and admin.result["description"] == "objectClassModsProhibited"
    # auxiliary 는 나중에 붙일 수 있다 (MUST 를 같이 채워야 한다)
    assert not admin.modify(dn, {"objectClass": [(MODIFY_ADD, ["posixAccount"])]})
    assert admin.result["result"] == 65 and "object class 'posixAccount' requires attribute 'uid'" in admin.result["message"]
    assert admin.modify(dn, {"objectClass": [(MODIFY_ADD, ["posixAccount"])], "uid": [(MODIFY_ADD, ["chain"])],
                             "uidNumber": [(MODIFY_ADD, [20001])], "gidNumber": [(MODIFY_ADD, [20001])],
                             "homeDirectory": [(MODIFY_ADD, ["/home/chain"])]}), admin.result


def test_filter_on_superclass_matches_subclass_entries(admin, ou):
    assert admin.add(f"cn=p1,{ou}", ["inetOrgPerson"], {"sn": "p"}), admin.result
    assert admin.add(f"cn=p2,{ou}", ["organizationalRole"], {}), admin.result
    assert [dn for dn, _ in search(admin, ou, "(&(objectClass=person)(cn=p*))", scope=LEVEL, attributes=[])] == [f"cn=p1,{ou}"]
    assert len(search(admin, ou, "(objectClass=top)", scope=LEVEL, attributes=[])) >= 2  # abstract top 도 모두 매치
    rows = search(admin, f"cn=p1,{ou}", scope=SCOPE_BASE, attributes=["objectClass"])
    assert rows[0][1]["objectClass"] == ["inetOrgPerson"]  # 예측 7 맞음


def test_may_must_and_undefined_attributes(admin, ou):
    assert not admin.add(f"cn=nosn,{ou}", ["person"], {"cn": "nosn"})
    assert admin.result["result"] == 65 and "object class 'person' requires attribute 'sn'" in admin.result["message"]
    assert not admin.add(f"cn=extra,{ou}", ["person"], {"sn": "e", "mail": "e@x"})  # mail 은 person 의 MAY 가 아니다
    assert admin.result["result"] == 65 and "attribute 'mail' not allowed" in admin.result["message"]
    with pytest.raises(Exception, match="invalid attribute type"):  # ldap3 check_names 가 스키마에 없는 이름을 먼저 막는다
        admin.add(f"cn=undef,{ou}", ["person"], {"sn": "u", "favoriteColor": "blue"})


def test_single_value_and_duplicate_values(admin, ou):
    dn = f"cn=sv,{ou}"
    assert admin.add(dn, ["inetOrgPerson", "posixAccount"],
                     {"sn": "s", "uid": "sv", "uidNumber": 1, "gidNumber": 1, "homeDirectory": "/"}), admin.result
    assert not admin.modify(dn, {"uidNumber": [(MODIFY_ADD, [2])]})
    assert admin.result["result"] == 19 and admin.result["description"] == "constraintViolation"
    assert "multiple values" in admin.result["message"]
    assert not admin.modify(dn, {"mail": [(MODIFY_ADD, ["a@x", "A@X"])]})  # 매칭 규칙상 같은 값 둘
    assert admin.result["result"] == 20 and admin.result["description"] == "attributeOrValueExists"
    assert admin.modify(dn, {"mail": [(MODIFY_ADD, ["a@x"])]}) and not admin.modify(dn, {"mail": [(MODIFY_ADD, ["A@X"])]})
    assert admin.result["result"] == 20


def test_operational_attributes(admin, ou):
    dn = f"cn=op,{ou}"
    assert admin.add(dn, ["person"], {"sn": "o"}), admin.result
    rows = search(admin, dn, scope=SCOPE_BASE, attributes=["*"])
    assert set(rows[0][1]) == {"objectClass", "cn", "sn"}  # "*" 는 사용자 속성만
    rows = search(admin, dn, scope=SCOPE_BASE, attributes=["+"])
    op = rows[0][1]
    assert {"entryUUID", "entryCSN", "createTimestamp", "creatorsName", "modifyTimestamp", "modifiersName",
            "structuralObjectClass", "hasSubordinates", "subschemaSubentry"} <= set(op)
    assert "entryDN" not in op  # entryDN 은 "+" 에도 안 오고 이름을 지정해야 온다
    assert admin.search(dn, "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["entryDN"])
    op["entryDN"] = [admin.response[0]["attributes"]["entryDN"]]
    assert op["creatorsName"] == ["cn=admin,dc=learn,dc=local"] and op["hasSubordinates"] == [False]
    assert op["entryDN"] == [dn] and isinstance(op["createTimestamp"][0], dt.datetime)
    assert search(admin, ou, scope=SCOPE_BASE, attributes=["hasSubordinates"])[0][1]["hasSubordinates"] == [True]
    created, csn = op["createTimestamp"][0], op["entryCSN"][0]
    import time; time.sleep(1.1)
    assert admin.modify(dn, {"description": [(MODIFY_REPLACE, ["changed"])]}), admin.result
    op2 = search(admin, dn, scope=SCOPE_BASE, attributes=["+"])[0][1]
    assert op2["createTimestamp"][0] == created and op2["modifyTimestamp"][0] > created
    assert op2["entryCSN"][0] > csn and op2["entryUUID"] == op["entryUUID"]
    assert not admin.modify(dn, {"createTimestamp": [(MODIFY_REPLACE, ["20000101000000Z"])]})
    assert admin.result["result"] == 19 and "no user modification allowed" in admin.result["message"]
    # entryCSN 형식: <UTC 시각>.<마이크로초>Z#<카운트>#<serverID>#<수정 카운트>
    assert csn.endswith("#000001#000000") or csn.split("#")[2] == "001"


def test_attribute_options_language_tags(admin, ou):
    dn = f"cn=tag,{ou}"
    assert admin.add(dn, ["person"], {"sn": "t", "description": "english", "description;lang-ko": "한국어"}), admin.result
    rows = search(admin, dn, scope=SCOPE_BASE, attributes=["description"])
    assert rows[0][1] == {"description": ["english"], "description;lang-ko": ["한국어"]}  # 예측 8: 하위 타입이 함께 온다
    assert search(admin, dn, scope=SCOPE_BASE, attributes=["description;lang-ko"])[0][1] == {"description;lang-ko": ["한국어"]}
    assert [dn_ for dn_, _ in search(admin, ou, "(description=한국어)", attributes=[])] == [dn]  # 필터는 태그를 무시


def test_special_characters_in_dn_and_filter(admin, ou):
    name = "Lee, Minsoo+Kim (이민수)"
    rdn = escape_rdn(name)
    assert rdn == "Lee\\, Minsoo\\+Kim (이민수)"  # RFC 4514 특수 문자(, + " \\ < > ;) 는 백슬래시로
    dn = f"cn={rdn},{ou}"
    assert admin.add(dn, ["person"], {"sn": "Lee", "cn": name}), admin.result
    rows = search(admin, ou, f"(cn={escape_filter_chars(name)})", attributes=["cn"])
    assert rows[0][1]["cn"] == [name]
    assert rows[0][0] == f"cn=Lee\\2C Minsoo\\2BKim (이민수),{ou}"  # 서버는 DN 을 \\XX 16진수 형태로 돌려준다
    for form in (dn, rows[0][0]):  # 두 표기는 서버에서 같은 DN (ldap3 parse_dn 은 \\XX 를 풀어 주지 않는다)
        assert search(admin, form, scope=SCOPE_BASE, attributes=["cn"])[0][1]["cn"] == [name]
    assert search(admin, ou, "(cn=Lee\\2c Minsoo*)", attributes=[])  # 필터 안 이스케이프는 \\XX 16진수
    # ldap3 는 가운데 '#' 도 이스케이프를 요구한다 (RFC 4514 는 맨 앞 '#' 만). 서버가 돌려준 DN 을 parse_dn 하다 깨질 수 있다
    with pytest.raises(LDAPInvalidDnError, match="# must be escaped"):
        parse_dn(f"cn=a #1,{ou}")


def test_rdn_attribute_value_cannot_be_removed_by_modify(admin, ou):
    dn = f"cn=stay,{ou}"
    assert admin.add(dn, ["person"], {"sn": "s", "cn": ["stay", "alias name"]}), admin.result
    assert admin.modify(dn, {"cn": [(MODIFY_REPLACE, ["stay", "other"])]}), admin.result  # RDN 값이 남아 있으면 OK
    assert not admin.modify(dn, {"cn": [(MODIFY_REPLACE, ["renamed"])]})
    assert admin.result["result"] == 64 and admin.result["description"] == "namingViolation"  # 예측 9 맞음
    assert "value of naming attribute 'cn' is not present in entry" in admin.result["message"]
    assert not admin.modify(dn, {"cn": [(MODIFY_DELETE, [])]})  # 속성 통째 삭제도 67 notAllowedOnRDN 이 아니라 64
    assert admin.result["result"] == 64 and "naming attribute 'cn' is not present" in admin.result["message"]
