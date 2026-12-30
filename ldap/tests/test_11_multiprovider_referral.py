"""notes/11-multiprovider-referral.md 의 증거: 멀티 프로바이더(olcMultiProvider) 양방향 복제, 충돌 수렴(entryCSN), referral 엔트리와 olcReferral."""
import time

import pytest
from ldap3 import BASE as SCOPE_BASE
from ldap3 import LEVEL, MODIFY_ADD, MODIFY_DELETE, MODIFY_REPLACE

from conftest import ADMIN_DN, ADMIN_PW, BASE, CONFIG_DN, MDB, PEOPLE, REPLICATOR_DN, USER_PW, bind, repl_bind, search, unique, user_dn, wait_for

MANAGE_DSA_IT = ("2.16.840.1.113730.3.4.2", True, None)


def syncrepl_value(rid, provider):
    return (f'rid={rid:03d} provider={provider} bindmethod=simple binddn="{REPLICATOR_DN}" credentials={USER_PW} '
            f'searchbase="{BASE}" type=refreshAndPersist retry="3 +" timeout=5')


def replication(cfg, on, value=None):
    if on:
        assert cfg.modify(MDB, {"olcSyncrepl": [(MODIFY_REPLACE, [value])], "olcMultiProvider": [(MODIFY_REPLACE, ["TRUE"])]}), cfg.result
    else:
        assert cfg.modify(MDB, {"olcMultiProvider": [(MODIFY_REPLACE, [])], "olcSyncrepl": [(MODIFY_REPLACE, [])]}) or cfg.result["result"] == 16, cfg.result


def entry(conn, dn, attrs=("*",)):
    try:
        r = search(conn, dn, scope=SCOPE_BASE, attributes=list(attrs) + ["entryUUID", "entryCSN"])
    except AssertionError:
        return None
    return r[0][1] if r else None


def context_csn(conn):
    return set(search(conn, BASE, scope=SCOPE_BASE, attributes=["contextCSN"])[0][1].get("contextCSN", []))


@pytest.fixture(scope="module")
def mmr(repl, admin, config):
    cfg2 = repl_bind(2, CONFIG_DN, ADMIN_PW)
    c2 = repl_bind(2)
    c2.modify(user_dn("carol"), {"description": [(MODIFY_REPLACE, [])]})  # 10장 실험이 남긴 로컬 변경 제거
    replication(cfg2, True, syncrepl_value(1, "ldap://ldap:389"))
    replication(config, True, syncrepl_value(2, "ldap://ldap2:389"))
    wait_for(lambda: context_csn(c2) == context_csn(admin) and len(context_csn(admin)) >= 1, timeout=30, what="초기 동기화")
    yield cfg2, c2
    replication(config, False)
    replication(cfg2, False)
    c2.unbind()
    cfg2.unbind()


def test_writes_on_either_side_replicate_both_ways(admin, mmr, ou):
    cfg2, c2 = mmr
    a = f"cn={unique('from-1')},{ou}"
    assert admin.add(a, ["organizationalRole"]) and wait_for(lambda: entry(c2, a) is not None, timeout=5, interval=0.05, what="1→2")
    b = f"cn={unique('from-2')},{ou}"
    assert c2.add(b, ["organizationalRole"]), c2.result  # 예측 1 맞음: 두 쪽 다 쓸 수 있다
    assert wait_for(lambda: entry(admin, b) is not None, timeout=5, interval=0.05, what="2→1")
    assert entry(admin, b)["entryCSN"][0].split("#")[2] == "002" and entry(admin, a)["entryCSN"][0].split("#")[2] == "001"  # CSN 의 serverID 로 출처가 보인다
    assert c2.modify(a, {"description": [(MODIFY_REPLACE, ["edited on 2"])]}) and wait_for(lambda: entry(admin, a)["description"] == ["edited on 2"], timeout=5, interval=0.05, what="modify 2→1")
    assert admin.delete(b) and wait_for(lambda: entry(c2, b) is None, timeout=5, interval=0.05, what="delete 1→2")
    wait_for(lambda: context_csn(c2) == context_csn(admin) and len(context_csn(admin)) == 2, timeout=10, what="contextCSN 두 값(#001,#002) 일치")


def test_conflicting_modifies_converge_to_latest_csn(admin, config, mmr, ou):
    cfg2, c2 = mmr
    dn = f"cn={unique('conflict')},{ou}"
    assert admin.add(dn, ["organizationalRole"], {"description": "v0"}) and wait_for(lambda: entry(c2, dn) is not None, timeout=5, interval=0.05, what="전파")
    replication(config, False)
    replication(cfg2, False)  # 분단(partition) 흉내: 둘 다 독립 DB
    assert admin.modify(dn, {"description": [(MODIFY_REPLACE, ["from-1"])]}), admin.result
    time.sleep(0.2)
    assert c2.modify(dn, {"description": [(MODIFY_REPLACE, ["from-2 (later)"])]}), c2.result
    assert entry(admin, dn)["description"] == ["from-1"] and entry(c2, dn)["description"] == ["from-2 (later)"]
    replication(cfg2, True, syncrepl_value(1, "ldap://ldap:389"))
    replication(config, True, syncrepl_value(2, "ldap://ldap2:389"))
    wait_for(lambda: entry(admin, dn)["description"] == ["from-2 (later)"] == entry(c2, dn)["description"], timeout=30, what="최신 entryCSN 이 양쪽에서 이김")  # 예측 2 맞음
    assert entry(admin, dn)["entryCSN"] == entry(c2, dn)["entryCSN"]


def test_same_dn_added_on_both_sides_converges(admin, config, mmr, ou):
    cfg2, c2 = mmr
    dn = f"cn={unique('dup')},{ou}"
    replication(config, False)
    replication(cfg2, False)
    assert admin.add(dn, ["organizationalRole"], {"description": "added on 1"}), admin.result
    time.sleep(0.2)
    assert c2.add(dn, ["organizationalRole"], {"description": "added on 2"}), c2.result
    u1, u2 = entry(admin, dn)["entryUUID"], entry(c2, dn)["entryUUID"]
    assert u1 != u2  # 같은 DN, 다른 엔트리
    replication(cfg2, True, syncrepl_value(1, "ldap://ldap:389"))
    replication(config, True, syncrepl_value(2, "ldap://ldap2:389"))
    wait_for(lambda: entry(admin, dn)["entryUUID"] == entry(c2, dn)["entryUUID"], timeout=30, what="UUID 수렴")
    winner = entry(admin, dn)
    assert winner["entryUUID"] == u2 and winner["description"] == ["added on 2"]  # 예측 3 맞음: 나중 CSN 쪽 엔트리가 남고 다른 UUID 는 지워진다
    assert len(search(admin, ou, f"(cn={dn.split(',')[0][3:]})", scope=LEVEL, attributes=[])) == 1


def test_referral_entries_and_default_referral(ou, repl):
    admin = bind(ADMIN_DN, ADMIN_PW, auto_referrals=False)  # 세션 admin 은 referral 을 따라가려다(compose 호스트명) 죽는다
    ref_dn = f"ou=remote,{ou}"
    url = f"ldap://ldap2:389/{PEOPLE}"
    assert admin.add(ref_dn, ["referral", "extensibleObject"], {"ou": "remote", "ref": url}), admin.result
    # 일반 검색: 하위 검색은 searchResultReference 로, 그 엔트리 자체(base) 는 10 referral
    admin.search(ou, "(objectClass=*)", attributes=["ou"])
    refs = [r for r in admin.response if r["type"] == "searchResRef"]
    assert refs and refs[0]["uri"] == [f"{url}??sub"]  # 예측 4 맞음: 검색 범위가 URL 에 덧붙는다
    assert ref_dn not in [r.get("dn") for r in admin.response if r["type"] == "searchResEntry"]
    admin.search(ref_dn, "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["ou"])
    assert admin.result["result"] == 10 and admin.result["referrals"] == [f"{url}??base"]
    assert not admin.modify(ref_dn, {"description": [(MODIFY_ADD, ["x"])]}) and admin.result["result"] == 10  # 쓰기도 referral
    # manageDSAit: referral 엔트리를 그냥 엔트리로 다룬다
    admin.search(ref_dn, "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["ref"], controls=[MANAGE_DSA_IT])
    assert admin.result["result"] == 0 and admin.entries[0].ref.values == [url]
    assert admin.modify(ref_dn, {"description": [(MODIFY_ADD, ["x"])]}, controls=[MANAGE_DSA_IT]), admin.result
    assert admin.delete(ref_dn, controls=[MANAGE_DSA_IT]), admin.result  # manageDSAit 없이는 ou 픽스처 정리도 referral 엔트리를 못 지워 고아가 남는다
    # 기본 referral: 내가 모르는 suffix 는 olcReferral 로 보낸다 (없으면 32)
    cfg3 = repl_bind(3, CONFIG_DN, ADMIN_PW)
    c3 = repl_bind(3)
    c3.search("dc=example,dc=com", "(objectClass=*)", attributes=[])
    assert c3.result["result"] == 32
    assert cfg3.modify("cn=config", {"olcReferral": [(MODIFY_REPLACE, ["ldap://ldap:389"])]}), cfg3.result
    try:
        c3.search("dc=example,dc=com", "(objectClass=*)", attributes=[])
        assert c3.result["result"] == 10 and c3.result["referrals"] == ["ldap://ldap:389/dc=example,dc=com??sub"]  # 예측 5 맞음
    finally:
        assert cfg3.modify("cn=config", {"olcReferral": [(MODIFY_DELETE, [])]}), cfg3.result
    c3.unbind()
    cfg3.unbind()
    admin.unbind()
