"""notes/12-ldap3-advanced.md 의 증거: ldap3 전략, ServerPool, 타임아웃, 추상화 계층, 컨트롤/확장 연산 직접 구성, 내보내기, MOCK, 예외 모드."""
import json
import socket
import threading
import time

import pytest
from ldap3 import (ALL, ASYNC, BASE, FIRST, LEVEL, MOCK_SYNC, MODIFY_REPLACE, NONE, OFFLINE_SLAPD_2_4, RESTARTABLE, REUSABLE, ROUND_ROBIN,
                   SAFE_SYNC, SUBTREE, SYNC, AttrDef, Connection, ObjectDef, Reader, Server, ServerPool, Writer)
from ldap3.core.exceptions import (LDAPAttributeOrValueExistsResult, LDAPBindError, LDAPException, LDAPInvalidCredentialsResult, LDAPNoSuchObjectResult, LDAPServerPoolExhaustedError,
                                   LDAPSocketReceiveError)
from ldap3.protocol.rfc4511 import Controls
from ldap3.utils.conv import escape_filter_chars
from pyasn1.codec.ber import encoder
from pyasn1.type import namedtype, univ

from conftest import ADMIN_DN, ADMIN_PW, BASE as SUFFIX
from conftest import HOST, PEOPLE, PORT, USER_PW, restart_server, search, server, unique, user_dn, wait_for


def test_sync_connection_dies_on_restart_but_restartable_reconnects():
    plain = Connection(server(), ADMIN_DN, ADMIN_PW, auto_bind=True)
    auto = Connection(server(), ADMIN_DN, ADMIN_PW, auto_bind=True, client_strategy=RESTARTABLE)
    assert plain.search(user_dn("alice"), "(objectClass=*)", BASE) and auto.search(user_dn("alice"), "(objectClass=*)", BASE)
    restart_server()
    with pytest.raises(LDAPException):  # 예측 1 맞음: SYNC 는 끊긴 소켓에서 예외
        plain.search(user_dn("alice"), "(objectClass=*)", BASE)
    assert auto.search(user_dn("alice"), "(objectClass=*)", BASE) and auto.entries  # RESTARTABLE 은 다시 열고 bind 까지 되풀이
    assert auto.extend.standard.who_am_i() == f"dn:{ADMIN_DN}"
    plain.unbind()
    auto.unbind()


def test_async_strategy_returns_message_ids():
    conn = Connection(server(), ADMIN_DN, ADMIN_PW, auto_bind=True, client_strategy=ASYNC)
    ids = [conn.search(PEOPLE, f"(uid={u})", attributes=["cn"]) for u in ("alice", "bob", "carol")]
    assert all(isinstance(i, int) for i in ids)  # 예측 2 맞음: 결과 대신 msgid
    results = [conn.get_response(i) for i in ids]
    assert [r[0][0]["attributes"]["cn"][0] for r in results] == ["Alice Kim", "Bob Lee", "Carol Park"]
    conn.unbind()


def test_safe_sync_returns_tuple_and_reusable_pool_is_thread_safe():
    safe = Connection(server(), ADMIN_DN, ADMIN_PW, auto_bind=True, client_strategy=SAFE_SYNC)
    status, result, response, request = safe.search(PEOPLE, "(uid=alice)", attributes=["cn"])
    assert status is True and result["result"] == 0 and response[0]["dn"] == user_dn("alice")  # 예측 3 맞음: 4-튜플, conn.result 를 안 쓴다
    safe.unbind()
    pool = Connection(server(), ADMIN_DN, ADMIN_PW, auto_bind=True, client_strategy=REUSABLE, pool_size=4, pool_lifetime=60)
    seen = []

    def worker(u):
        mid = pool.search(PEOPLE, f"(uid={u})", attributes=["cn"])
        resp, _ = pool.get_response(mid)
        seen.append((u, resp[0]["attributes"]["cn"][0]))
    threads = [threading.Thread(target=worker, args=(u,)) for u in ("alice", "bob", "carol", "dave") * 3]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert len(seen) == 12 and {u for u, _ in seen} == {"alice", "bob", "carol", "dave"}
    pool.unbind()


def test_server_pool_fails_over_and_round_robins():
    dead = Server(HOST, port=1, connect_timeout=1)
    alive = server()
    pool = ServerPool([dead, alive], FIRST, active=2, exhaust=False)
    conn = Connection(pool, ADMIN_DN, ADMIN_PW, auto_bind=True)
    assert conn.server.port == PORT  # 예측 4 맞음: 죽은 서버를 건너뛴다
    conn.unbind()
    with pytest.raises(LDAPServerPoolExhaustedError):  # 전부 죽어 있으면 풀 전용 예외
        Connection(ServerPool([dead], FIRST, active=1, exhaust=True), ADMIN_DN, ADMIN_PW, auto_bind=True)
    rr = ServerPool([server(), Server("localhost", port=PORT, connect_timeout=2)], ROUND_ROBIN, active=True, exhaust=False)
    hosts = []
    for _ in range(4):
        c = Connection(rr, ADMIN_DN, ADMIN_PW, auto_bind=True)
        hosts.append(c.server.host)
        c.unbind()
    assert hosts in (["127.0.0.1", "localhost"] * 2, ["localhost", "127.0.0.1"] * 2)


def test_receive_timeout_raises_on_slow_search():
    srv = Server(HOST, port=PORT, connect_timeout=2)
    conn = Connection(srv, ADMIN_DN, ADMIN_PW, auto_bind=True, receive_timeout=1)
    conn.search(PEOPLE, "(uid=alice)", attributes=["cn"])
    assert conn.entries
    # 응답이 안 오는 소켓: 아무 것도 보내지 않는 서버에 붙여 receive_timeout 을 본다
    sink = socket.socket()
    sink.bind(("127.0.0.1", 0))
    sink.listen(1)
    # get_info 기본값(SCHEMA) 이면 open() 이 스키마를 읽으려다 먼저 걸린다 → NONE
    slow = Connection(Server("127.0.0.1", port=sink.getsockname()[1], connect_timeout=2, get_info=NONE), ADMIN_DN, ADMIN_PW, auto_bind=False, receive_timeout=1)
    slow.open()
    t = time.monotonic()
    with pytest.raises(LDAPSocketReceiveError):  # 예측 5 맞음: receive_timeout 은 응답 대기 상한
        slow.bind()
    assert 0.8 < time.monotonic() - t < 5
    sink.close()
    conn.unbind()


def test_abstraction_layer_reader_writer(admin, ou):
    person = ObjectDef(["inetOrgPerson", "posixAccount"], admin)
    person -= "description"
    person += AttrDef("description", key="memo")  # 별칭 (스키마에서 이미 들어온 이름은 먼저 뺀다)
    reader = Reader(admin, person, PEOPLE, "(uid=alice)")
    entries = reader.search()
    assert len(entries) == 1 and entries[0].uid.value == "alice" and entries[0].entry_dn == user_dn("alice")
    assert entries[0].uidNumber.value == 10001 and isinstance(entries[0].uidNumber.value, int)  # 예측 6 맞음: 스키마대로 형 변환
    writer = Writer.from_cursor(reader)
    e = writer[0]
    e.memo = unique("memo")
    assert e.entry_commit_changes(), e.entry_status
    assert search(admin, user_dn("alice"), scope=BASE, attributes=["description"])[0][1]["description"] == [e.memo.value]
    e.memo.remove()
    assert e.entry_commit_changes()
    # Writer 로 새 엔트리
    w = Writer(admin, person)
    uid = unique("w")
    new = w.new(f"uid={uid},{ou}")
    new.cn, new.sn, new.uidNumber, new.gidNumber, new.homeDirectory = "W", "W", 42000, 42000, f"/home/{uid}"
    assert new.entry_commit_changes(), new.entry_status
    assert search(admin, f"uid={uid},{ou}", scope=BASE, attributes=["uidNumber"])[0][1]["uidNumber"] == [42000]  # 스키마를 아는 연결은 INTEGER 를 int 로
    assert escape_filter_chars("a*b(c)") == "a\\2ab\\28c\\29"


def test_build_control_and_extended_operation_by_hand(admin):
    # whoami 확장 연산을 extend.standard 없이 직접 보낸다
    assert admin.extended("1.3.6.1.4.1.4203.1.11.3") and admin.result["responseValue"] == f"dn:{ADMIN_DN}".encode()
    # 페이지 컨트롤(RFC 2696) 을 pyasn1 으로 직접 만든다
    class RealSearchControlValue(univ.Sequence):
        componentType = namedtype.NamedTypes(namedtype.NamedType("size", univ.Integer()), namedtype.NamedType("cookie", univ.OctetString()))
    v = RealSearchControlValue()
    v["size"], v["cookie"] = 2, b""
    admin.search(PEOPLE, "(objectClass=inetOrgPerson)", attributes=["uid"], controls=[("1.2.840.113556.1.4.319", True, encoder.encode(v))])
    assert len(admin.entries) == 2  # 예측 7 맞음
    ctrl = admin.result["controls"]["1.2.840.113556.1.4.319"]["value"]
    assert ctrl["size"] == 0 and ctrl["cookie"]  # 다음 페이지 쿠키
    # 서버가 모르는 critical 컨트롤 → 12 unavailableCriticalExtension
    admin.search(PEOPLE, "(uid=alice)", attributes=["uid"], controls=[("1.2.3.4.5.6.7.8.9", True, None)])
    assert admin.result["result"] == 12
    admin.search(PEOPLE, "(uid=alice)", attributes=["uid"], controls=[("1.2.3.4.5.6.7.8.9", False, None)])
    assert admin.result["result"] == 0  # non-critical 은 무시


def test_export_ldif_and_json(admin):
    admin.search(PEOPLE, "(uid=alice)", attributes=["uid", "cn", "jpegPhoto"])
    ldif = admin.response_to_ldif()
    assert "version: 1" in ldif and f"dn: {user_dn('alice')}" in ldif and "uid: alice" in ldif
    j = json.loads(admin.response_to_json())
    assert j["entries"][0]["dn"] == user_dn("alice") and j["entries"][0]["attributes"]["cn"] == ["Alice Kim"]
    assert admin.entries[0].entry_to_json() and admin.entries[0].entry_to_ldif().startswith("version: 1")


def test_mock_server_offline():
    srv = Server("mock", get_info=OFFLINE_SLAPD_2_4)
    conn = Connection(srv, "cn=admin,dc=mock", "pw", client_strategy=MOCK_SYNC)
    conn.strategy.add_entry("cn=admin,dc=mock", {"userPassword": "pw", "sn": "admin", "objectClass": ["person"]})
    conn.strategy.add_entry("uid=x,dc=mock", {"uid": "x", "sn": "X", "objectClass": ["inetOrgPerson"]})
    assert conn.bind()
    assert conn.search("dc=mock", "(uid=x)", attributes=["sn"]) and conn.entries[0].sn.value == "X"  # 예측 8 맞음
    other = Connection(srv, "cn=admin,dc=mock", "wrong", client_strategy=MOCK_SYNC)  # 엔트리는 Connection(전략) 마다 따로
    other.strategy.add_entry("cn=admin,dc=mock", {"userPassword": "pw", "sn": "admin", "objectClass": ["person"]})
    assert not other.bind() and other.result["result"] == 49
    conn.unbind()


def test_raise_exceptions_mode_maps_result_codes():
    conn = Connection(server(), ADMIN_DN, ADMIN_PW, auto_bind=True, raise_exceptions=True)
    with pytest.raises(LDAPNoSuchObjectResult):
        conn.search("ou=nope,dc=learn,dc=local", "(objectClass=*)", attributes=[])
    with pytest.raises(LDAPAttributeOrValueExistsResult):
        conn.modify(user_dn("alice"), {"objectClass": [("MODIFY_ADD", ["inetOrgPerson"])]})
    assert conn.search(PEOPLE, "(uid=nobody)", attributes=[]) is False  # 0건은 예외가 아니다
    with pytest.raises(LDAPInvalidCredentialsResult):  # auto_bind 실패는 LDAPBindError 가 아니라 결과 코드 예외 (raise_exceptions 가 먼저)
        Connection(server(), user_dn("alice"), "wrong", auto_bind=True, raise_exceptions=True)
    with pytest.raises(LDAPBindError):  # raise_exceptions 없이 auto_bind 만 실패하면 LDAPBindError
        Connection(server(), user_dn("alice"), "wrong", auto_bind=True)
    conn.unbind()
