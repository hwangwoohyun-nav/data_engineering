"""notes/02-search.md 의 증거: scope, 필터, 속성 선택, 크기 제한과 paged results, 정렬 컨트롤, 인덱스, 별칭."""
import pytest
from ldap3 import BASE as SCOPE_BASE
from ldap3 import DEREF_ALWAYS, DEREF_NEVER, LEVEL, MODIFY_ADD, MODIFY_DELETE, SUBTREE
from ldap3.protocol.controls import build_control
from pyasn1.type import namedtype, tag, univ

from conftest import ADMIN_DN, BASE, GROUPS, PEOPLE, USER_PW, bind, docker_exec, docker_logs, search, unique, user_dn, wait_for

N = 600
SORT_OID = "1.2.840.113556.1.4.473"
PAGED_OID = "1.2.840.113556.1.4.319"


@pytest.fixture(scope="module")
def many(admin, ou):
    """ou 아래 cn=u0000..u0599 (inetOrgPerson, employeeNumber=i, departmentNumber=d<i%3>)."""
    for i in range(N):
        assert admin.add(f"cn=u{i:04d},{ou}", ["inetOrgPerson"],
                         {"sn": f"S{i:04d}", "employeeNumber": str(i), "departmentNumber": f"d{i % 3}",
                          "mail": f"u{i:04d}@learn.local"}), admin.result
    return ou


class SortKey(univ.Sequence):
    componentType = namedtype.NamedTypes(
        namedtype.NamedType("attributeType", univ.OctetString()),
        namedtype.OptionalNamedType("orderingRule", univ.OctetString().subtype(
            implicitTag=tag.Tag(tag.tagClassContext, tag.tagFormatSimple, 0))),
        namedtype.DefaultedNamedType("reverseOrder", univ.Boolean(False).subtype(
            implicitTag=tag.Tag(tag.tagClassContext, tag.tagFormatSimple, 1))))


class SortKeyList(univ.SequenceOf):
    componentType = SortKey()


def sort_control(attr, critical):
    key = SortKey(); key["attributeType"] = attr
    keys = SortKeyList(); keys.setComponentByPosition(0, key)
    return build_control(SORT_OID, critical, keys)


def test_scopes(admin):
    assert [dn for dn, _ in search(admin, PEOPLE, scope=SCOPE_BASE, attributes=[])] == [PEOPLE]
    assert len(search(admin, PEOPLE, scope=LEVEL, attributes=[])) == 4  # 자식만
    assert len(search(admin, PEOPLE, scope=SUBTREE, attributes=[])) == 5  # base 포함
    # children(subordinateSubtree, RFC 추가 scope) 은 base 를 뺀 서브트리. ldap3 에는 상수가 없어 CLI 로
    out = docker_exec("ldapsearch", "-x", "-LLL", "-H", "ldap://localhost", "-b", PEOPLE, "-s", "children", "1.1")
    assert out.count("dn: ") == 4 and f"dn: {PEOPLE}" not in out


def test_filter_syntax(admin):
    dns = lambda flt, base=PEOPLE: sorted(dn.split(",")[0] for dn, _ in search(admin, base, flt, attributes=[]))
    assert dns("(uid=alice)") == ["uid=alice"]
    assert dns("(cn=*li*)") == ["uid=alice"]  # substring (initial*any*final)
    assert dns("(mail=*)") == ["uid=alice", "uid=bob", "uid=carol", "uid=dave"]  # presence
    assert dns("(uidNumber>=10003)") == ["uid=carol", "uid=dave"]  # integerOrderingMatch
    assert dns("(&(departmentNumber=data)(!(uid=alice)))") == ["uid=bob"]
    assert dns("(|(uid=alice)(uid=dave))") == ["uid=alice", "uid=dave"]
    assert dns("(uid:caseExactMatch:=Alice)") == []  # extensible: 매칭 규칙 지정 (uid 기본은 caseIgnore)
    assert dns("(uid:caseExactMatch:=alice)") == ["uid=alice"]
    assert dns("(ou:dn:=people)", BASE) == ["ou=people", "uid=alice", "uid=bob", "uid=carol", "uid=dave"]  # DN 구성 요소 매치
    assert dns("(sn~=Kym)") == ["uid=alice"]  # approx (OpenLDAP 기본 metaphone)
    assert dns("(mail>=a)") == []  # 예측 4: ORDERING 규칙이 없는 속성의 >= 는 Undefined → 오류 없이 0건
    assert admin.result["description"] == "success"


def test_attribute_selection_and_types_only(admin):
    assert search(admin, user_dn("alice"), scope=SCOPE_BASE, attributes=["1.1"])[0][1] == {}  # 속성 없이 DN 만
    assert search(admin, user_dn("alice"), scope=SCOPE_BASE, attributes=["uid", "mail"])[0][1] == {"uid": ["alice"], "mail": ["alice@learn.local"]}
    rows = search(admin, user_dn("alice"), scope=SCOPE_BASE, attributes=["*", "entryUUID"])
    assert "entryUUID" in rows[0][1] and "cn" in rows[0][1]
    assert admin.search(user_dn("alice"), "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["uid", "mail"], types_only=True)
    assert admin.response[0]["attributes"] == {"uid": [], "mail": []}  # typesOnly: 값 없이 이름만


def test_size_limit_for_users_but_not_rootdn(admin, many):
    alice = bind(user_dn("alice"), USER_PW)
    assert alice.search(many, "(objectClass=inetOrgPerson)", attributes=[]) is True  # ldap3 반환값은 "엔트리를 받았다" 일 뿐
    assert alice.result["description"] == "sizeLimitExceeded" and alice.result["result"] == 4
    assert len(alice.entries) == 500  # 잘린 결과는 그대로 전달된다 (frontend olcSizeLimit 500)
    assert alice.search(many, "(cn=nobody)", attributes=[]) is False and alice.result["description"] == "success"  # 0건은 False
    assert len(search(admin, many, "(objectClass=inetOrgPerson)", attributes=[])) == N  # rootdn 은 제한을 받지 않는다
    alice.search(many, "(objectClass=inetOrgPerson)", attributes=[], size_limit=10)
    assert alice.result["result"] == 4 and len(alice.entries) == 10  # 클라이언트 요청 한도는 서버 한도보다 작을 때만 의미
    alice.search(many, "(objectClass=inetOrgPerson)", attributes=[], size_limit=5000)
    assert alice.result["result"] == 4 and len(alice.entries) == 500  # 서버 한도를 넘겨 달라고 해도 500
    alice.unbind()


def test_paged_results_still_capped_by_prtotal(admin, many):
    alice = bind(user_dn("alice"), USER_PW)
    got = 0
    cookie = True
    pages = 0
    while cookie:
        alice.search(many, "(objectClass=inetOrgPerson)", attributes=[], paged_size=100,
                     paged_cookie=None if cookie is True else cookie)
        got += len(alice.entries); pages += 1
        if alice.result["result"] != 0:
            break
        cookie = alice.result["controls"][PAGED_OID]["value"]["cookie"]
    assert alice.result["description"] == "sizeLimitExceeded" and got == 500 and pages == 6  # 예측 2 맞음: 페이지로 나눠도 총 500
    alice.unbind()
    # rootdn 은 paged_search 제너레이터로 전부 (ldap3 가 cookie 를 돌린다)
    gen = admin.extend.standard.paged_search(many, "(objectClass=inetOrgPerson)", attributes=["employeeNumber"], paged_size=200, generator=True)
    rows = [r for r in gen if r["type"] == "searchResEntry"]
    assert len(rows) == N
    assert sorted(int(r["attributes"]["employeeNumber"]) for r in rows) == list(range(N))


def test_per_user_limits_via_olclimits(config, admin, many):
    db = "olcDatabase={1}mdb,cn=config"
    rule = f'dn.exact="{user_dn("bob")}" size=10'
    assert config.modify(db, {"olcLimits": [(MODIFY_ADD, [rule])]}), config.result
    try:
        bob = bind(user_dn("bob"), USER_PW)
        bob.search(many, "(objectClass=inetOrgPerson)", attributes=[])
        assert bob.result["result"] == 4 and len(bob.entries) == 10  # bob 만 10
        bob.unbind()
        alice = bind(user_dn("alice"), USER_PW)
        alice.search(many, "(objectClass=inetOrgPerson)", attributes=[])
        assert len(alice.entries) == 500
        alice.unbind()
    finally:
        stored = search(config, db, scope=SCOPE_BASE, attributes=["olcLimits"])[0][1]["olcLimits"]
        assert config.modify(db, {"olcLimits": [(MODIFY_DELETE, stored)]}), config.result  # {0} 접두사가 붙은 값으로 지운다


def test_results_have_no_order_and_sort_control_needs_sssvlv(admin, many):
    assert admin.search(many, "(objectClass=inetOrgPerson)", attributes=["employeeNumber"], controls=[sort_control("employeeNumber", True)]) is False
    assert admin.result["description"] == "unavailableCriticalExtension" and admin.result["result"] == 12  # 예측 3 맞음
    assert admin.search(many, "(objectClass=inetOrgPerson)", attributes=["employeeNumber"], controls=[sort_control("employeeNumber", False)])
    order = [int(e.employeeNumber.value) for e in admin.entries]
    assert order == list(range(N))  # 비critical 은 무시되고 DB(entry id = 추가) 순서 — 정렬이 아니라 우연
    assert SORT_OID not in (admin.result.get("controls") or {})  # 응답 컨트롤도 없다 (정렬을 안 했다는 뜻)
    assert sorted(order, key=str) != order  # 문자열 정렬을 요구했다면 u0010 이 u0002 앞에 와야 했다


def test_unindexed_search_is_logged(admin, many):
    marker = unique("mail")
    admin.search(many, f"(mail={marker}@learn.local)", attributes=[])
    logs = wait_for(lambda: docker_logs("20s") if marker in docker_logs("20s") else None, what="검색 로그")
    assert "(mail) not indexed" in logs  # 예측 5 틀림: 2.6 은 filter 디버그 레벨에서만 찍힌다 (compose 가 -d stats,filter)
    admin.search(many, f"(uid={marker})", attributes=[])  # uid 는 olcDbIndex eq
    logs = wait_for(lambda: docker_logs("20s") if f"uid={marker}" in docker_logs("20s") else None, what="검색 로그")
    assert "(uid) not indexed" not in logs


def test_alias_dereferencing(admin, ou):
    target = user_dn("alice")
    alias = f"cn=alice-alias,{ou}"
    assert admin.add(alias, ["alias", "extensibleObject"], {"aliasedObjectName": target}), admin.result
    rows = search(admin, alias, scope=SCOPE_BASE, attributes=["aliasedObjectName"], dereference_aliases=DEREF_NEVER)
    assert rows[0][0] == alias and rows[0][1]["aliasedObjectName"] == [target]
    rows = search(admin, alias, scope=SCOPE_BASE, attributes=["uid"], dereference_aliases=DEREF_ALWAYS)
    assert rows[0][0] == target and rows[0][1]["uid"] == ["alice"]  # 예측 7 맞음: 실제 엔트리로 풀린다
    rows = search(admin, ou, "(uid=alice)", scope=LEVEL, attributes=["uid"], dereference_aliases=DEREF_ALWAYS)
    assert [dn for dn, _ in rows] == [target]  # 검색 중 별칭을 따라가 ou 밖의 엔트리가 나온다
    assert admin.delete(alias)
