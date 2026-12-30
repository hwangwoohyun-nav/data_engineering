"""notes/06-groups-overlays.md 의 증거: 그룹 objectClass 들, 멤버십 검색, memberof/refint/dynlist/unique 오버레이."""
import pytest
from ldap3 import BASE as SCOPE_BASE
from ldap3 import LEVEL, MODIFY_ADD, MODIFY_DELETE, MODIFY_REPLACE, SUBTREE

from conftest import ADMIN_DN, ADMIN_PW, BASE, GROUPS, MDB, PEOPLE, USER_PW, bind, ensure_module, ensure_overlay, ensure_schema, search, user_dn, wait_for

NOTHING = f"cn=refint-nothing,{BASE}"


@pytest.fixture(scope="module")
def overlays(config):
    """memberof + refint + dynlist + unique 오버레이 (한 번 켜면 환경에 남는다)."""
    for m in ("memberof.la", "refint.la", "dynlist.la", "unique.la"):
        ensure_module(config, m)
    ensure_schema(config, "dyngroup")  # groupOfURLs / memberURL
    memberof = ensure_overlay(config, "memberof", "olcMemberOf", {
        "olcMemberOfGroupOC": "groupOfNames", "olcMemberOfMemberAD": "member", "olcMemberOfMemberOfAD": "memberOf",
        "olcMemberOfRefInt": "TRUE"})
    refint = ensure_overlay(config, "refint", "olcRefintConfig", {
        "olcRefintAttribute": ["member", "uniqueMember", "manager"], "olcRefintNothing": NOTHING})  # 값 하나에 이름 하나 (복수 이름은 2.6 에서 경고·곧 금지)
    dynlist = ensure_overlay(config, "dynlist", "olcDynListConfig", {"olcDynListAttrSet": "groupOfURLs memberURL member"})
    unique = ensure_overlay(config, "unique", "olcUniqueConfig", {"olcUniqueURI": f"ldap:///{PEOPLE}?mail,uidNumber?sub"})
    return {"memberof": memberof, "refint": refint, "dynlist": dynlist, "unique": unique}


@pytest.fixture(scope="module")
def fresh(overlays):
    """오버레이가 추가한 memberOf 같은 속성을 ldap3 가 알도록 스키마를 새로 읽은 연결."""
    conn = bind(ADMIN_DN, ADMIN_PW)
    yield conn
    conn.unbind()


@pytest.fixture(scope="module")
def users(fresh, ou):
    dns = []
    for i, uid in enumerate(("g1", "g2", "g3")):
        dn = f"uid={uid},{ou}"
        assert fresh.add(dn, ["inetOrgPerson"], {"sn": uid, "cn": uid, "uid": uid, "mail": f"{uid}@x"}), fresh.result
        dns.append(dn)
    return dns


def one(conn, dn, *attrs):
    return search(conn, dn, scope=SCOPE_BASE, attributes=list(attrs))[0][1]


def test_group_object_classes(admin, ou):
    assert not admin.add(f"cn=empty,{ou}", ["groupOfNames"], {})
    assert admin.result["result"] == 65 and "requires attribute 'member'" in admin.result["message"]  # 예측 1 맞음
    assert admin.add(f"cn=gon,{ou}", ["groupOfNames"], {"member": [user_dn("alice")]}), admin.result
    assert admin.add(f"cn=goun,{ou}", ["groupOfUniqueNames"], {"uniqueMember": [user_dn("alice")]}), admin.result
    assert admin.add(f"cn=posix,{ou}", ["posixGroup"], {"gidNumber": 7000, "memberUid": ["alice", "nobody"]}), admin.result  # 문자열: 존재 검사 없음
    assert admin.add(f"cn=dangling,{ou}", ["groupOfNames"], {"member": [f"uid=ghost,{PEOPLE}"]}), admin.result  # DN 도 존재 검사 없음
    # 멤버십 조회는 그룹 쪽에서 member 필터로 (역방향 조회가 없어서 memberOf 가 필요해진다)
    assert sorted(dn.split(",")[0] for dn, _ in search(admin, ou, f"(member={user_dn('alice')})", attributes=[])) == ["cn=gon"]
    assert [dn.split(",")[0] for dn, _ in search(admin, GROUPS, "(memberUid=alice)", attributes=[])] == ["cn=engineers"]
    assert sorted(dn.split(",")[0] for dn, _ in search(admin, GROUPS, f"(|(member={user_dn('alice')})(uniqueMember={user_dn('alice')}))", attributes=[])) == ["cn=admins", "cn=data-eng"]


def test_memberof_overlay_only_covers_changes_after_enabling(fresh, users, ou):
    g1, g2, g3 = users
    assert "memberOf" in fresh.server.schema.attribute_types  # 오버레이가 스키마에 memberOf 를 등록한다
    # slapadd 로 넣은 시드 그룹(cn=data-eng/admins) 의 멤버에게는 memberOf 가 없다 (오버레이는 이후 변경분만 본다)
    seed_groups = {f"cn=data-eng,{GROUPS}", f"cn=admins,{GROUPS}"}
    assert not seed_groups & set(one(fresh, user_dn("alice"), "memberOf")["memberOf"])  # 예측 2 맞음
    assert f"cn=gon,{ou}" in one(fresh, user_dn("alice"), "memberOf")["memberOf"]  # 앞 테스트가 만든 그룹은 반영됨
    grp = f"cn=team,{ou}"
    assert fresh.add(grp, ["groupOfNames"], {"member": [g1, g2]}), fresh.result
    assert one(fresh, g1, "memberOf")["memberOf"] == [grp] and one(fresh, g3, "memberOf")["memberOf"] == []
    assert fresh.modify(grp, {"member": [(MODIFY_ADD, [g3])]}) and one(fresh, g3, "memberOf")["memberOf"] == [grp]
    assert fresh.modify(grp, {"member": [(MODIFY_DELETE, [g3])]}) and one(fresh, g3, "memberOf")["memberOf"] == []
    assert [dn for dn, _ in search(fresh, ou, f"(memberOf={grp})", attributes=[])] == [g1, g2]  # 저장된 속성이라 필터도 된다
    assert one(fresh, g1, "*")  # memberOf 는 운영 속성: "*" 에 안 온다
    assert "memberOf" not in one(fresh, g1, "*") and "memberOf" in one(fresh, g1, "+")
    assert not fresh.modify(g1, {"memberOf": [(MODIFY_ADD, [f"cn=fake,{ou}"])]})  # 클라이언트가 직접 못 쓴다
    assert fresh.result["result"] == 19 or fresh.result["result"] == 50


def test_memberof_is_not_nested(fresh, users, ou):
    g1, g2, g3 = users
    inner, outer = f"cn=inner,{ou}", f"cn=outer,{ou}"
    assert fresh.add(inner, ["groupOfNames"], {"member": [g3]}) and fresh.add(outer, ["groupOfNames"], {"member": [inner]})
    assert one(fresh, g3, "memberOf")["memberOf"] == [inner]  # 예측 5 맞음: outer 는 안 보인다
    assert one(fresh, inner, "memberOf")["memberOf"] == [outer]  # 그룹 엔트리 자체는 outer 의 멤버


def test_refint_cleans_member_on_delete_and_rename(fresh, users, ou):
    g1, g2, g3 = users
    grp, solo = f"cn=team,{ou}", f"cn=solo,{ou}"
    assert fresh.add(solo, ["groupOfNames"], {"member": [g2]}), fresh.result
    assert fresh.modify_dn(g2, "uid=g2r"), fresh.result
    g2r = f"uid=g2r,{ou}"
    assert sorted(one(fresh, grp, "member")["member"]) == sorted([g1, g2r])  # 예측 3 맞음: rename 반영
    assert one(fresh, g2r, "memberOf")["memberOf"] == sorted([grp, solo]) or set(one(fresh, g2r, "memberOf")["memberOf"]) == {grp, solo}
    assert fresh.delete(g2r), fresh.result
    assert one(fresh, grp, "member")["member"] == [g1]
    # 마지막 멤버: memberof 의 동기 refint 는 스키마(MUST member) 때문에 못 지우고, refint 오버레이가 비동기(별도 스레드) 로 placeholder 로 바꾼다
    wait_for(lambda: one(fresh, solo, "member")["member"] == [NOTHING], timeout=10, what="refint placeholder")
    assert fresh.add(f"uid=g2,{ou}", ["inetOrgPerson"], {"sn": "g2", "cn": "g2", "uid": "g2", "mail": "g2@x"})
    users[1] = f"uid=g2,{ou}"


def test_dynlist_dynamic_group_from_memberurl(fresh, ou):
    grp = f"cn=all-data,{ou}"
    assert fresh.add(grp, ["groupOfURLs"], {"memberURL": [f"ldap:///{PEOPLE}??one?(departmentNumber=data)"]}), fresh.result
    members = one(fresh, grp, "member")["member"]
    assert sorted(members) == sorted([user_dn("alice"), user_dn("bob")])  # 예측 4 맞음: 읽을 때 계산
    assert fresh.compare(grp, "member", user_dn("alice")) is True and fresh.compare(grp, "member", user_dn("carol")) is False
    assert search(fresh, ou, f"(member={user_dn('alice')})", attributes=[])  # 2.5+ 는 동적 멤버에 대한 필터도 평가한다
    assert grp in [dn for dn, _ in search(fresh, ou, f"(member={user_dn('alice')})", attributes=[])]
    assert fresh.modify(grp, {"memberURL": [(MODIFY_REPLACE, [f"ldap:///{PEOPLE}??one?(title=Analyst)"])]})
    assert sorted(one(fresh, grp, "member")["member"]) == sorted([user_dn("carol"), user_dn("dave")])
    assert one(fresh, user_dn("carol"), "memberOf")["memberOf"] == []  # 동적 그룹은 memberOf 를 만들지 않는다 (이 설정에선)


def test_unique_overlay_rejects_duplicate_values(fresh, users, ou, overlays, config):
    g1, g2, g3 = users
    assert config.modify(overlays["unique"], {"olcUniqueURI": [(MODIFY_REPLACE, [f"ldap:///{ou}?mail,uid?sub"])]}), config.result
    try:
        assert not fresh.add(f"uid=dup,{ou}", ["inetOrgPerson"], {"sn": "d", "cn": "d", "uid": "dup", "mail": "g1@x"})
        assert fresh.result["result"] == 19 and "non-unique attributes found" in fresh.result["message"]  # 예측 6 맞음
        assert not fresh.modify(g3, {"mail": [(MODIFY_REPLACE, ["g1@x"])]}) and fresh.result["result"] == 19
        assert fresh.modify(g3, {"mail": [(MODIFY_REPLACE, ["G1@X"])]}) is False  # 매칭 규칙(caseIgnoreIA5) 으로 비교
        assert fresh.add(f"uid=dup,{ou}", ["inetOrgPerson"], {"sn": "d", "cn": "d", "uid": "dup", "mail": "dup@x"}), fresh.result
    finally:
        assert config.modify(overlays["unique"], {"olcUniqueURI": [(MODIFY_REPLACE, [f"ldap:///{PEOPLE}?mail,uidNumber?sub"])]}), config.result
