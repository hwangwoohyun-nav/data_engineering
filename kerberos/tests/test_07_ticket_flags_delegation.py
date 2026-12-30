"""07. 티켓 플래그와 위임: kinit -f/-p/-F/-P/-R 와 klist -f 플래그, KDC 쪽 allow_forwardable/requires_preauth/ok_as_delegate, GSSAPI 위임(delegate_to_peer, ok_as_delegate 정책) 과 위임받은 자격 증명 사용, S4U2Self(acquire_cred_impersonate_name) 와 S4U2Proxy 한계."""
import re

import gssapi.raw as raw
import pytest
from gssapi import Credentials, MechType, Name, NameType, SecurityContext
from gssapi import RequirementFlag as RF
from gssapi.exceptions import GSSError

from conftest import REALM, USER_PASSWORD, cli, getprinc, kadmin, kinit, klist

# RFC 4120 TicketFlags 비트 (krb5_get_tkt_flags 가 돌려주는 32비트 값)
FORWARDABLE, FORWARDED, PROXIABLE, RENEWABLE, INITIAL, PRE_AUTHENT = 0x40000000, 0x20000000, 0x10000000, 0x00800000, 0x00400000, 0x00200000
TRANSITED_CHECKED, OK_AS_DELEGATE = 0x00080000, 0x00040000


def flags_of(ccache, service):
    out = klist(ccache, "-f").splitlines()
    for i, line in enumerate(out):
        if service in line:
            return re.search(r"Flags: (\w+)", out[i + 1]).group(1)
    raise AssertionError(f"{service} not in {out}")


def handshake(ccache, target, screds, flags=RF.mutual_authentication):
    c = SecurityContext(name=target, creds=Credentials(usage="initiate", store={"ccache": ccache}), usage="initiate", flags=flags)
    s = SecurityContext(creds=screds, usage="accept")
    tok = c.step()
    while tok:
        tok = s.step(tok)
        if tok:
            tok = c.step(tok)
    assert c.complete and s.complete
    return c, s


@pytest.fixture(scope="module")
def services(principal, tmp_path_factory):
    """plain 서비스와 +ok_as_delegate 서비스, 각각의 keytab/acceptor 자격 증명."""
    d = tmp_path_factory.mktemp("svc")
    out = {}
    for key, opts in (("plain", ""), ("deleg", "+ok_as_delegate")):
        name = principal(f"{key}/localhost", randkey=True, opts=opts)
        kt = d / f"{key}.keytab"
        kadmin(f"ktadd -k {kt} {name}")
        out[key] = (name, str(kt), Name(name, NameType.kerberos_principal))
    return out


def test_ticket_flags(kdc, principal, services, tmp_path):
    cc = f"FILE:{tmp_path / 'cc'}"
    # F forwardable, P proxiable, R renewable, I initial(AS 로 직접 받음), A pre-authenticated
    cli("kinit", "-f", "-p", "-r", "1d", "alice", env={"KRB5CCNAME": cc}, input=USER_PASSWORD + "\n")
    assert flags_of(cc, "krbtgt/") == "FPRIA"
    plain, deleg = services["plain"][0], services["deleg"][0]
    cli("kvno", plain, deleg, env={"KRB5CCNAME": cc})
    # 서비스 티켓은 TGT 의 F/P/R/A 를 물려받고 I 가 빠지며 T(transited-policy-checked) 가 붙는다. +ok_as_delegate 서비스면 O
    assert flags_of(cc, plain) == "FPRAT" and flags_of(cc, deleg) == "FPRATO"
    # 갱신한 TGT (kinit -R): TGS 로 받았지만 I 는 유지된다 (MIT 는 갱신 시 원래 플래그를 복사)
    cli("kinit", "-R", env={"KRB5CCNAME": cc})
    assert flags_of(cc, "krbtgt/") == "FPRIAT"
    # -F -P 로 끄기 (krb5.conf 의 forwardable = true 를 무시)
    cli("kinit", "-F", "-P", "alice", env={"KRB5CCNAME": cc}, input=USER_PASSWORD + "\n")
    assert flags_of(cc, "krbtgt/") == "RIA"
    # KDC 쪽 정책: -allow_forwardable 사용자는 -f 를 요청해도 조용히 F 없는 TGT 를 받는다 (오류 아님)
    nofwd = principal("nofwd", password=USER_PASSWORD, opts="-allow_forwardable")
    cli("kinit", "-f", nofwd, env={"KRB5CCNAME": cc}, input=USER_PASSWORD + "\n")
    assert flags_of(cc, "krbtgt/") == "RI"
    # -requires_preauth 면 A 가 빠진다 (02장의 preauth 없는 AS)
    nopre = principal("nopre", password=USER_PASSWORD, opts="-requires_preauth")
    cli("kinit", nopre, env={"KRB5CCNAME": cc}, input=USER_PASSWORD + "\n")
    assert flags_of(cc, "krbtgt/") == "FRI"
    # pykrb5 로도 같은 옵션. GSSAPI 쪽에서 본 비트와 klist 글자가 대응한다
    kinit(f"alice@{REALM}", USER_PASSWORD, cc, forwardable=True, proxiable=True)
    c, s = handshake(cc, services["deleg"][2], Credentials(usage="accept", name=services["deleg"][2], store={"keytab": services["deleg"][1]}))
    bits = raw.krb5_get_tkt_flags(s)
    assert bits & FORWARDABLE and bits & PROXIABLE and bits & RENEWABLE and bits & PRE_AUTHENT and bits & TRANSITED_CHECKED and bits & OK_AS_DELEGATE
    assert not bits & INITIAL and not bits & FORWARDED


def test_gssapi_delegation(kdc, principal, services, tgt, tmp_path):
    plain_name, plain_kt, plain = services["plain"]
    deleg_name, deleg_kt, deleg = services["deleg"]
    plain_creds = Credentials(usage="accept", name=plain, store={"keytab": plain_kt})
    deleg_creds = Credentials(usage="accept", name=deleg, store={"keytab": deleg_kt})
    # 위임 = initiator 가 KDC 에서 "forwarded TGT" 를 받아 AP-REQ 안에 실어 보내는 것. forwardable TGT + delegate_to_peer 플래그가 필요하다
    c, s = handshake(tgt, plain, plain_creds, RF.mutual_authentication | RF.delegate_to_peer)
    assert RF.delegate_to_peer in c.actual_flags
    d = s.delegated_creds
    assert str(d.name) == f"alice@{REALM}" and 3500 < d.lifetime <= 3600  # 원래 TGT 의 남은 수명
    # 위임받은 자격 증명을 캐시에 저장하면 'f'(forwarded) 플래그가 붙은 alice 의 TGT 다
    fwd = f"FILE:{tmp_path / 'fwd'}"
    raw.store_cred_into({"ccache": fwd}, d, mech=MechType.kerberos, overwrite=True)
    assert f"Default principal: alice@{REALM}" in klist(fwd) and "f" in flags_of(fwd, "krbtgt/") and "F" in flags_of(fwd, "krbtgt/")
    # 서비스(plain) 가 alice 로서 다른 서비스(deleg) 에 붙는다 = 위임의 목적
    c2, s2 = handshake(fwd, deleg, deleg_creds)
    assert str(s2.initiator_name) == f"alice@{REALM}" and raw.krb5_get_tkt_flags(s2) & FORWARDED
    # forwardable 이 아닌 TGT: 위임 요청은 조용히 무시된다 (actual_flags 에 없고 delegated_creds None, 오류 없음)
    nofwd = f"FILE:{tmp_path / 'nofwd'}"
    cli("kinit", "-F", "alice", env={"KRB5CCNAME": nofwd}, input=USER_PASSWORD + "\n")
    c, s = handshake(nofwd, plain, plain_creds, RF.mutual_authentication | RF.delegate_to_peer)
    assert RF.delegate_to_peer not in c.actual_flags and s.delegated_creds is None
    # 플래그를 안 주면 당연히 없다
    c, s = handshake(tgt, plain, plain_creds)
    assert s.delegated_creds is None
    # ok_as_delegate "정책" 플래그: KDC 가 서비스 티켓에 O 를 찍어 준 서비스에만 위임한다 (클라이언트가 서비스마다 판단하지 않아도 된다)
    c, s = handshake(tgt, plain, plain_creds, RF.mutual_authentication | RF.ok_as_delegate)
    assert s.delegated_creds is None and RF.delegate_to_peer not in c.actual_flags
    c, s = handshake(tgt, deleg, deleg_creds, RF.mutual_authentication | RF.ok_as_delegate)
    assert str(s.delegated_creds.name) == f"alice@{REALM}" and RF.delegate_to_peer in c.actual_flags and raw.krb5_get_tkt_flags(s) & OK_AS_DELEGATE
    # KDC 정책으로 사용자 자체를 forwardable 불가로 두면 어떤 요청도 위임이 안 된다
    user = principal("nofwd2", password=USER_PASSWORD, opts="-allow_forwardable")
    ucc = f"FILE:{tmp_path / 'ucc'}"
    cli("kinit", "-f", user, env={"KRB5CCNAME": ucc}, input=USER_PASSWORD + "\n")
    c, s = handshake(ucc, deleg, deleg_creds, RF.mutual_authentication | RF.delegate_to_peer)
    assert s.delegated_creds is None


def test_s4u2self_and_s4u2proxy(kdc, services, tmp_path):
    plain_name, plain_kt, plain = services["plain"]
    deleg_name, deleg_kt, deleg = services["deleg"]
    plain_creds = Credentials(usage="accept", name=plain, store={"keytab": plain_kt})
    # 서비스 자신의 initiator 자격 증명: client_keytab 으로 keytab 로그인 (kinit 없이)
    svc_cc = f"FILE:{tmp_path / 'svc'}"
    me = Credentials(usage="initiate", name=plain, store={"client_keytab": plain_kt, "ccache": svc_cc})
    assert str(me.name) == plain_name and me.lifetime == 36000 and f"Default principal: {plain_name}" in klist(svc_cc)
    # S4U2Self(protocol transition): 사용자의 TGT 없이 "사용자 이름" 만으로 자기 자신 앞으로 그 사용자의 서비스 티켓을 받는다
    alice = Name(f"alice@{REALM}", NameType.kerberos_principal)
    s4u = Credentials(base=raw.acquire_cred_impersonate_name(me, alice).creds)
    assert str(s4u.name) == f"alice@{REALM}"
    c = SecurityContext(name=plain, creds=s4u, usage="initiate", flags=RF.mutual_authentication)
    s = SecurityContext(creds=plain_creds, usage="accept")
    c.step(s.step(c.step()))
    assert s.complete and str(s.initiator_name) == f"alice@{REALM}"  # acceptor 는 alice 로 본다
    assert raw.krb5_get_tkt_flags(s) & FORWARDABLE and "OK_TO_AUTH_AS_DELEGATE" not in getprinc(plain_name)["Attributes"]
    # 없는 사용자는 KDC 가 거절
    with pytest.raises(GSSError, match="Client not found in Kerberos database"):
        raw.acquire_cred_impersonate_name(me, Name(f"nobody@{REALM}", NameType.kerberos_principal))
    # S4U2Proxy(constrained delegation): 그 티켓으로 다른 서비스에 가려면 KDC 의 위임 허용 목록이 필요하다.
    # MIT 의 DB2 백엔드엔 allowed_to_delegate_to 가 없어(LDAP 백엔드만) +ok_to_auth_as_delegate 를 줘도 "KDC can't fulfill requested option"
    kadmin(f"modprinc +ok_to_auth_as_delegate {plain_name}")
    assert "OK_TO_AUTH_AS_DELEGATE" in getprinc(plain_name)["Attributes"]
    me2 = Credentials(usage="initiate", name=plain, store={"client_keytab": plain_kt, "ccache": f"FILE:{tmp_path / 'svc2'}"})
    s4u2 = Credentials(base=raw.acquire_cred_impersonate_name(me2, alice).creds)
    with pytest.raises(GSSError, match="KDC can't fulfill requested option"):
        c = SecurityContext(name=deleg, creds=s4u2, usage="initiate", flags=RF.mutual_authentication)
        c.step()
        c.complete
