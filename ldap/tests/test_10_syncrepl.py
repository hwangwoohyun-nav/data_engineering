"""notes/10-syncrepl.md 의 증거: provider(syncprov) → consumer(olcSyncrepl) 복제. refreshOnly/refreshAndPersist, 그림자 DB 쓰기 거부, 따라잡기, 부분 복제."""
import subprocess

import pytest
from ldap3 import BASE as SCOPE_BASE
from ldap3 import LEVEL, MODIFY_ADD, MODIFY_DELETE, MODIFY_REPLACE

from conftest import (ADMIN_DN, ADMIN_PW, BASE, CONFIG_DN, MDB, PEOPLE, REPLICATOR_DN, USER_PW, docker_exec, repl_bind, repl_container,
                      search, unique, user_dn, wait_for)

PROVIDER_URL = "ldap://ldap:389"  # compose 네트워크 안 provider 주소


def syncrepl_value(rid, **kw):
    base = {"provider": PROVIDER_URL, "bindmethod": "simple", "binddn": f'"{REPLICATOR_DN}"', "credentials": USER_PW,
            "searchbase": f'"{BASE}"', "type": "refreshOnly", "interval": "00:00:00:03", "retry": '"3 +"', "timeout": "5"}
    base.update(kw)
    return f"rid={rid:03d} " + " ".join(f"{k}={v}" for k, v in base.items())


def set_syncrepl(cfg, value, *, updateref=None):
    """consumer 의 mdb DB 에 olcSyncrepl(와 olcUpdateRef) 을 통째로 바꾼다."""
    for attr, v in (("olcSyncrepl", value), ("olcUpdateRef", updateref)):
        # cn=config 는 없는 속성의 빈 REPLACE 를 noSuchAttribute(16) 로 거부한다 (일반 DB 는 no-op)
        ok = cfg.modify(MDB, {attr: [(MODIFY_REPLACE, [v] if v else [])]})
        assert ok or (v is None and cfg.result["result"] == 16), cfg.result


def context_csn(conn, base=BASE, sid="001"):
    """provider(serverID 1) 몫의 contextCSN 값. 11장(멀티 프로바이더) 뒤엔 양쪽에 #002 값도 남는데 consumer 가 로컬 쓰기를 하면 그 값이 더 새로워 전체 집합은 안 맞는다."""
    r = search(conn, base, scope=SCOPE_BASE, attributes=["contextCSN"])
    return [c for c in (r[0][1].get("contextCSN", []) if r else []) if c.split("#")[2] == sid]


def entry(conn, dn, attrs=("*",)):
    try:
        r = search(conn, dn, scope=SCOPE_BASE, attributes=list(attrs) + ["entryUUID", "entryCSN"])
    except AssertionError:  # noSuchObject(32)
        return None
    return r[0][1] if r else None


@pytest.fixture(scope="module")
def consumers(repl, admin):
    cfg2, cfg3 = repl_bind(2, CONFIG_DN, ADMIN_PW), repl_bind(3, CONFIG_DN, ADMIN_PW)
    yield cfg2, cfg3
    for cfg in (cfg2, cfg3):
        set_syncrepl(cfg, None)  # 모듈 끝: 복제 설정 제거 (데이터는 남는다. 11장이 다시 설정한다)


@pytest.fixture(scope="module")
def c2(consumers):
    conn = repl_bind(2)
    yield conn
    conn.unbind()


def test_consumer_refreshonly_copies_the_whole_tree(admin, consumers, c2):
    cfg2, _ = consumers
    set_syncrepl(cfg2, syncrepl_value(1))
    wait_for(lambda: entry(c2, user_dn("alice")) is not None, timeout=30, what="alice 복제")
    src, dst = entry(admin, user_dn("alice")), entry(c2, user_dn("alice"))
    assert src["entryUUID"] == dst["entryUUID"] and src["entryCSN"] == dst["entryCSN"]  # 예측 1 맞음: UUID/CSN 그대로
    assert src["userPassword"] == dst["userPassword"]  # replicator 가 userPassword 를 읽을 수 있어야 비밀번호도 온다
    wait_for(lambda: context_csn(admin) == context_csn(c2) != [], timeout=15, what="contextCSN 일치")
    assert len(search(c2, BASE, "(objectClass=*)", attributes=[])) == len(search(admin, BASE, "(objectClass=*)", attributes=[]))


def test_refreshonly_polls_on_interval_and_shadow_rejects_writes(admin, consumers, c2, ou):
    dn = f"cn={unique('ro')},{ou}"
    assert admin.add(dn, ["organizationalRole"], {"description": "v1"}), admin.result
    assert wait_for(lambda: entry(c2, dn) is not None, timeout=15, what="refreshOnly 폴링")  # interval 3초 안에
    # consumer 는 그림자(shadow) DB: rootdn 이 아닌 쓰기는 거부
    alice2 = repl_bind(2, user_dn("alice"), USER_PW, auto_referrals=False)  # ldap3 는 referral 을 따라가려 한다 (compose 호스트명이라 호스트에선 실패)
    assert not alice2.modify(user_dn("alice"), {"description": [(MODIFY_REPLACE, ["local"])]})
    assert alice2.result["result"] == 53 and "shadow context; no update referral" in alice2.result["message"]  # 예측 2a 맞음
    set_syncrepl(consumers[0], syncrepl_value(1), updateref=PROVIDER_URL)
    assert not alice2.modify(user_dn("alice"), {"description": [(MODIFY_REPLACE, ["local"])]})
    assert alice2.result["result"] == 10 and alice2.result["referrals"] == [f"{PROVIDER_URL}/{user_dn('alice')}"]  # updateref → referral
    alice2.unbind()
    # 예측 2b 틀림: consumer 의 rootdn 도 못 쓴다 (syncrepl 자체가 rootdn 신원으로 쓰고, 나머지는 전부 그림자 규칙)
    assert not c2.modify(dn, {"description": [(MODIFY_REPLACE, ["consumer-only"])]})
    assert c2.result["result"] == 10 and c2.result["referrals"] == [f"{PROVIDER_URL}/{dn}"]
    assert admin.modify(dn, {"description": [(MODIFY_REPLACE, ["v2"])]}), admin.result
    wait_for(lambda: entry(c2, dn)["description"] == ["v2"], timeout=15, what="provider 변경 전파")
    # 복제를 끄면 보통 DB 로 돌아가 쓸 수 있다 (분기의 시작)
    set_syncrepl(consumers[0], None)
    assert c2.modify(dn, {"description": [(MODIFY_REPLACE, ["consumer-only"])]}), c2.result
    set_syncrepl(consumers[0], syncrepl_value(1), updateref=PROVIDER_URL)
    assert entry(c2, dn)["description"] == ["consumer-only"] and entry(admin, dn)["description"] == ["v2"]  # 다시 켜도 provider 가 바뀌기 전엔 그대로 (분기)
    assert admin.modify(dn, {"description": [(MODIFY_REPLACE, ["v3"])]}), admin.result
    wait_for(lambda: entry(c2, dn)["description"] == ["v3"], timeout=15, what="provider 변경이 덮어씀")  # 엔트리 단위로 provider 가 이긴다


def test_refreshandpersist_pushes_changes_immediately(admin, consumers, c2, ou):
    set_syncrepl(consumers[0], syncrepl_value(1, type="refreshAndPersist"), updateref=PROVIDER_URL)
    wait_for(lambda: "refreshAndPersist" in search(consumers[0], MDB, scope=SCOPE_BASE, attributes=["olcSyncrepl"])[0][1]["olcSyncrepl"][0], what="설정")
    dn = f"cn={unique('rp')},{ou}"
    assert admin.add(dn, ["organizationalRole"], {"description": "x"}), admin.result
    assert wait_for(lambda: entry(c2, dn) is not None, timeout=3, interval=0.05, what="persist 전파")  # 예측 3 맞음: 폴링 없이 바로
    assert admin.modify(dn, {"description": [(MODIFY_REPLACE, ["y"])]}) and wait_for(lambda: entry(c2, dn)["description"] == ["y"], timeout=3, interval=0.05, what="modify 전파")
    new_rdn = f"cn={unique('rp-renamed')}"
    assert admin.modify_dn(dn, new_rdn), admin.result
    wait_for(lambda: entry(c2, dn) is None and entry(c2, f"{new_rdn},{ou}") is not None, timeout=3, interval=0.05, what="rename 전파")
    assert admin.delete(f"{new_rdn},{ou}"), admin.result
    wait_for(lambda: entry(c2, f"{new_rdn},{ou}") is None, timeout=3, interval=0.05, what="delete 전파")


def test_consumer_catches_up_after_downtime(admin, consumers, c2, ou):
    subprocess.run(["docker", "stop", repl_container(2)], check=True, capture_output=True)
    dns = [f"cn={unique('down')},{ou}" for _ in range(5)]
    for dn in dns:
        assert admin.add(dn, ["organizationalRole"]), admin.result
    assert admin.delete(dns[0])  # 죽어 있는 동안 생겼다 사라진 것
    assert admin.modify(user_dn("bob"), {"description": [(MODIFY_REPLACE, [unique("while-down")])]})
    subprocess.run(["docker", "start", repl_container(2)], check=True, capture_output=True)
    wait_for(lambda: context_csn(admin) == context_csn(c2), timeout=60, what="따라잡기")  # 예측 4 맞음
    assert [entry(c2, dn) is not None for dn in dns] == [False, True, True, True, True]
    assert entry(c2, user_dn("bob"))["description"] == entry(admin, user_dn("bob"))["description"]


def test_fractional_replica_with_filter_and_attrs(admin, consumers, ou):
    _, cfg3 = consumers
    c3 = repl_bind(3)
    set_syncrepl(cfg3, syncrepl_value(2, type="refreshAndPersist", searchbase=f'"{PEOPLE}"', filter='"(objectClass=inetOrgPerson)"',
                                      attrs='"uid,cn,sn,mail,objectClass"'))
    wait_for(lambda: entry(c3, user_dn("alice")) is not None, timeout=30, what="부분 복제")
    a = entry(c3, user_dn("alice"), attrs=("*", "+"))
    assert "userPassword" not in a and "uidNumber" not in a and a["mail"]  # 예측 5a 맞음: attrs 밖의 속성은 안 온다
    assert a["objectClass"] == entry(admin, user_dn("alice"))["objectClass"]  # posixAccount MUST(uidNumber) 가 없는데도 들어간다 (schema check 생략)
    assert search(c3, BASE, "(objectClass=groupOfNames)", attributes=[]) == []  # 필터 밖
    # 예측 5b 절반: 상위(dc=learn / ou=people) 는 objectClass glue 로 만들어지지만 일반 검색엔 "없는 것처럼"(32 가 아니라 빈 결과) 숨고 manageDSAit 로만 보인다
    assert search(c3, BASE, scope=SCOPE_BASE, attributes=["objectClass"]) == []
    assert search(c3, PEOPLE, scope=SCOPE_BASE, attributes=["objectClass"]) == []
    c3.search(BASE, "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["objectClass"], controls=[("2.16.840.1.113730.3.4.2", True, None)])  # manageDSAit
    assert c3.entries[0].objectClass.values == ["top", "glue"]
    assert "objectClass: glue" in docker_exec("slapcat", "-n1", container=repl_container(3))
    dn = f"cn={unique('svc')},{ou}"
    assert admin.add(dn, ["organizationalRole"]) and admin.add(f"uid={unique('p')},{PEOPLE}", ["inetOrgPerson"], {"sn": "p", "cn": "p"}), admin.result
    wait_for(lambda: len(search(c3, PEOPLE, "(uid=learn-p-*)", attributes=[])) >= 1, timeout=5, what="people 전파")
    assert entry(c3, dn) is None
    for e, _ in search(admin, PEOPLE, "(uid=learn-p-*)", attributes=[]):
        admin.delete(e)
    c3.unbind()
