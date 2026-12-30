"""04. GSSAPI: python-gssapi 로 이름/자격 증명/보안 컨텍스트, 토큰 왕복(상호 인증), wrap/unwrap/MIC, replay·순서 검출, 채널 바인딩, keytab 불일치 오류."""
import os
import re
import time

import gssapi
import gssapi.raw as raw
import pytest
from gssapi import Credentials, MechType, Name, NameType, SecurityContext
from gssapi import RequirementFlag as RF
from gssapi.exceptions import GSSError

from conftest import LOCAL_DIR, REALM, USER_PASSWORD, cli, kadmin, kinit, klist

KRB5 = MechType.kerberos
ALL = RF.mutual_authentication | RF.integrity | RF.confidentiality | RF.replay_detection | RF.out_of_sequence_detection


@pytest.fixture(scope="module")
def svc(principal):
    return principal("gsvc/localhost", randkey=True)


@pytest.fixture(scope="module")
def keytab(svc, tmp_path_factory):
    kt = tmp_path_factory.mktemp("kt") / "svc.keytab"
    kadmin(f"ktadd -k {kt} {svc}")
    return str(kt)


@pytest.fixture(scope="module", autouse=True)
def env(kdc, tmp_path_factory):
    """모듈 공용: alice 의 TGT(FILE 캐시). acceptor replay cache 는 conftest 가 KRB5RCACHEDIR=.kerberos 로 고정했다."""
    d = tmp_path_factory.mktemp("gss")
    cc = f"FILE:{d / 'cc'}"
    cli("kinit", "-l", "1h", "alice", env={"KRB5CCNAME": cc}, input=USER_PASSWORD + "\n")
    old = {k: os.environ.get(k) for k in ("KRB5CCNAME",)}
    os.environ["KRB5CCNAME"] = cc
    yield {"ccache": cc, "dir": LOCAL_DIR}
    for k, v in old.items():
        os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)


def server_creds(svc, keytab, name=True):
    return Credentials(usage="accept", name=Name(svc, NameType.kerberos_principal) if name else None, store={"keytab": keytab})


def handshake(target, screds, flags=ALL, cb_c=None, cb_s=None, ccreds=None):
    c = SecurityContext(name=target, creds=ccreds, usage="initiate", flags=flags, channel_bindings=cb_c)
    s = SecurityContext(creds=screds, usage="accept", channel_bindings=cb_s)
    tokens = []
    tok = c.step()
    while tok:
        tokens.append(tok)
        tok = s.step(tok)
        if tok:
            tokens.append(tok)
            tok = c.step(tok)
    assert c.complete and s.complete
    return c, s, tokens


def test_names_principal_vs_hostbased(kdc, svc):
    n = Name(svc, NameType.kerberos_principal)
    assert str(n) == svc and n.name_type == NameType.kerberos_principal
    # 호스트 기반 이름 "service@host" 는 mech 에 맞게 canonicalize 하면 service/host@REALM 이 된다 (SPNEGO/HTTP 클라이언트가 쓰는 형태)
    hb = Name("gsvc@localhost", NameType.hostbased_service)
    assert str(hb.canonicalize(KRB5)) == f"gsvc/localhost@{REALM}"
    assert hb.canonicalize(KRB5).name_type == NameType.kerberos_principal
    assert Name("alice") == Name("alice")  # 비교는 이름/타입으로


def test_credentials_sources(kdc, svc, keytab, env, tmp_path):
    # initiate: 기본 캐시(KRB5CCNAME) 의 TGT. lifetime 은 TGT 남은 시간
    ccreds = Credentials(usage="initiate")
    assert str(ccreds.name) == f"alice@{REALM}" and 3500 < ccreds.lifetime <= 3600
    assert KRB5 in ccreds.mechs and gssapi.OID.from_int_seq("1.3.6.1.5.5.2") in ccreds.mechs  # SPNEGO 도 같이
    # 다른 캐시는 cred store 로
    other = f"FILE:{tmp_path / 'bobcc'}"
    kinit(f"bob@{REALM}", USER_PASSWORD, other)
    assert str(Credentials(usage="initiate", store={"ccache": other}).name) == f"bob@{REALM}"
    # accept: keytab. 수명 개념이 없다(None). keytab 이 없으면 획득 시점에 실패
    screds = server_creds(svc, keytab)
    assert str(screds.name) == svc and screds.lifetime is None
    with pytest.raises(GSSError, match="Key table file '.*nope.keytab' not found"):
        server_creds(svc, str(tmp_path / "nope.keytab"))
    # TGT 가 없으면: 획득 시점에 "No Kerberos credentials available"
    with pytest.raises(GSSError, match="No credentials cache found"):
        Credentials(usage="initiate", store={"ccache": "FILE:/nonexistent"})
    # 비밀번호로 직접 (kinit 없이, MEMORY 캐시에 TGT 를 받는다)
    pw = raw.acquire_cred_with_password(Name(f"bob@{REALM}", NameType.kerberos_principal), USER_PASSWORD.encode(), usage="initiate")
    bob = Credentials(base=pw.creds)
    assert str(bob.name) == f"bob@{REALM}" and bob.lifetime == 36000
    with pytest.raises(GSSError, match="Preauthentication failed"):
        raw.acquire_cred_with_password(Name(f"bob@{REALM}", NameType.kerberos_principal), b"wrong", usage="initiate")
    # 그 자격 증명을 파일 캐시로 내보내기 (mech 를 줘야 하고, Credentials 로 감싼 뒤엔 raw 핸들이 아니라 그 객체를 넘긴다)
    out = f"FILE:{tmp_path / 'bob-stored'}"
    with pytest.raises(GSSError, match="A required input parameter could not be read"):
        raw.store_cred_into({"ccache": out}, pw.creds, mech=KRB5, overwrite=True)
    raw.store_cred_into({"ccache": out}, bob, mech=KRB5, overwrite=True)
    assert f"Default principal: bob@{REALM}" in klist(out)
    c, s, _ = handshake(Name(svc, NameType.kerberos_principal), screds, ccreds=bob)
    assert str(s.initiator_name) == f"bob@{REALM}"


def test_handshake_tokens_mutual_auth_and_context_attributes(kdc, svc, keytab):
    target = Name(svc, NameType.kerberos_principal)
    screds = server_creds(svc, keytab)
    c, s, tokens = handshake(target, screds)
    # 상호 인증: 토큰 2개 (AP-REQ, AP-REP). 둘 다 RFC 2743 프레이밍: 0x60 <len> OID(1.2.840.113554.1.2.2) 뒤에 토큰 id 01 00 / 02 00
    assert len(tokens) == 2
    assert tokens[0][:1] == b"\x60" and tokens[0][4:17] == bytes.fromhex("06092a864886f712010202") + b"\x01\x00"
    assert tokens[1][:1] == b"\x60" and tokens[1][3:16] == bytes.fromhex("06092a864886f712010202") + b"\x02\x00"
    assert 500 < len(tokens[0]) < 1000 and len(tokens[1]) < 200  # AP-REQ 엔 티켓이 통째로 들어 있다
    assert str(s.initiator_name) == f"alice@{REALM}" and str(s.target_name) == svc and str(c.target_name) == svc
    assert c.mech == KRB5 and c.locally_initiated and not s.locally_initiated
    assert RF.mutual_authentication in c.actual_flags and RF.confidentiality in c.actual_flags and RF.delegate_to_peer not in c.actual_flags
    # 컨텍스트 수명 = 서비스 티켓 수명(TGT -l 1h 를 넘지 못함). acceptor 는 clockskew(300초) 를 더해 본다
    assert 3500 < c.lifetime <= 3600 and s.lifetime - c.lifetime == 300
    assert abs(raw.krb5_extract_authtime_from_sec_context(s) - time.time()) < 3600 + 10  # TGT 의 authtime
    flags = raw.krb5_get_tkt_flags(s)
    assert flags & 0x40000000 and flags & 0x00800000 and flags & 0x00200000  # FORWARDABLE, RENEWABLE, PRE_AUTHENT
    assert s.delegated_creds is None  # 위임 플래그 없음 (07장)
    # 상호 인증을 안 하면 토큰 하나로 끝나고 acceptor 는 응답 토큰이 없다
    c1 = SecurityContext(name=target, usage="initiate", flags=RF.integrity)
    s1 = SecurityContext(creds=screds, usage="accept")
    assert s1.step(c1.step()) is None and s1.complete and c1.complete
    # export/import: 다른 프로세스(워커) 로 컨텍스트를 넘길 수 있다. export 는 원본 컨텍스트를 소비한다
    s2 = SecurityContext(token=s.export())
    assert s2.complete and str(s2.initiator_name) == f"alice@{REALM}"
    with pytest.raises(GSSError, match="No context has been established"):
        raw.krb5_get_tkt_flags(s)
    # 양쪽이 같은 세션 키(lucid 컨텍스트의 서브키) 를 가진다. lucid export 도 컨텍스트를 소비한다 (두 번째 호출은 실패)
    lc, ls = raw.krb5_export_lucid_sec_context(c, 1), raw.krb5_export_lucid_sec_context(s2, 1)
    assert lc.cfx_kd.ctx_key == ls.cfx_kd.ctx_key and lc.cfx_kd.ctx_key_type == 18 and len(lc.cfx_kd.ctx_key) == 32
    with pytest.raises(GSSError, match="No context has been established"):
        raw.krb5_export_lucid_sec_context(c, 1)


def test_wrap_unwrap_and_mic(kdc, svc, keytab):
    c, s, _ = handshake(Name(svc, NameType.kerberos_principal), server_creds(svc, keytab))
    w = c.wrap(b"secret payload", encrypt=True)
    assert w.encrypted and w.message[:2] == b"\x05\x04" and b"secret" not in w.message  # RFC 4121 wrap 토큰, 암호화됨
    u = s.unwrap(w.message)
    assert u.message == b"secret payload" and u.encrypted
    # 무결성만: 평문이 그대로 보인다
    w = c.wrap(b"plain payload", encrypt=False)
    assert not w.encrypted and b"plain payload" in w.message
    assert s.unwrap(w.message).message == b"plain payload" and not s.unwrap(c.wrap(b"x", encrypt=False).message).encrypted
    # MIC: 데이터와 분리된 서명
    mic = c.get_signature(b"document")
    assert len(mic) == 28
    s.verify_signature(b"document", mic)
    with pytest.raises(GSSError, match="invalid Message Integrity Check"):
        s.verify_signature(b"document2", mic)
    # 양방향: 서버 → 클라이언트도 같은 컨텍스트로
    assert c.unwrap(s.wrap(b"reply", encrypt=True).message).message == b"reply"


def test_replay_and_out_of_sequence_detection(kdc, svc, keytab, env):
    target = Name(svc, NameType.kerberos_principal)
    screds = server_creds(svc, keytab)
    c, s, tokens = handshake(target, screds)
    # AP-REQ 재전송: acceptor 의 replay cache(KRB5RCACHEDIR 아래 krb5_<uid>.rcache2) 가 같은 authenticator 를 거부한다.
    # python-gssapi 의 step() 은 오류가 나도 상대에게 보낼 오류 토큰(KRB-ERROR) 이 있으면 그걸 돌려주고 예외는 다음 호출로 미룬다
    s2 = SecurityContext(creds=screds, usage="accept")
    err_token = s2.step(tokens[0])
    assert err_token[:1] == b"\x60" and bytes.fromhex("06092a864886f712010202") + b"\x03\x00" in err_token[:20]  # KRB_ERROR 토큰 id 03 00
    with pytest.raises(GSSError, match="Request is a replay"):
        s2.complete
    # initiator 가 그 오류 토큰을 받으면 역시 실패한다
    c2 = SecurityContext(name=target, usage="initiate", flags=ALL)
    s3 = SecurityContext(creds=screds, usage="accept")
    t = c2.step()
    err_token = s3.step(t)  # 정상 처리라면 AP-REP
    c2.step(err_token)
    assert c2.complete
    assert any(f.name.endswith(".rcache2") for f in env["dir"].iterdir())  # .kerberos/krb5_<uid>.rcache2
    # per-message 토큰: 순서 번호로 gap / 역순 / 중복을 구분한다
    a, b, d = (c.wrap(x, True).message for x in (b"a", b"b", b"d"))
    s.unwrap(a)
    with pytest.raises(GSSError, match="An expected per-message token was not received"):  # GSS_S_GAP_TOKEN
        s.unwrap(d)
    with pytest.raises(GSSError, match="A later token has already been processed"):  # GSS_S_UNSEQ_TOKEN
        s.unwrap(b)
    with pytest.raises(GSSError, match="duplicate of an earlier token"):  # GSS_S_DUPLICATE_TOKEN
        s.unwrap(d)
    # 플래그를 안 주면 검출하지 않는다
    c2, s2, _ = handshake(target, screds, flags=RF.mutual_authentication | RF.confidentiality | RF.integrity)
    a, b = (c2.wrap(x, True).message for x in (b"a", b"b"))
    assert [s2.unwrap(m).message for m in (b, a, a)] == [b"b", b"a", b"a"]


def test_channel_bindings(kdc, svc, keytab):
    target = Name(svc, NameType.kerberos_principal)
    screds = server_creds(svc, keytab)
    cb1 = raw.ChannelBindings(application_data=b"tls-unique:abc")
    cb2 = raw.ChannelBindings(application_data=b"tls-unique:xyz")
    handshake(target, screds, cb_c=cb1, cb_s=cb1)
    with pytest.raises(GSSError):  # 양쪽이 다 주는데 다르면 거부 (MITM 이 TLS 세션을 바꿔치기한 상황)
        handshake(target, screds, cb_c=cb1, cb_s=cb2)
    # 한쪽만 주면 MIT 는 통과시킨다 (initiator 가 안 보냈으면 검사할 게 없고, acceptor 가 안 주면 검사를 안 한다)
    handshake(target, screds, cb_c=cb1, cb_s=None)
    handshake(target, screds, cb_c=None, cb_s=cb1)


def test_keytab_mismatch_errors(kdc, svc, keytab, principal, tmp_path):
    target = Name(svc, NameType.kerberos_principal)
    other = principal("gsvc2/localhost", randkey=True)
    kt2 = tmp_path / "other.keytab"
    kadmin(f"ktadd -k {kt2} {other}")
    # 티켓은 svc 용인데 acceptor 가 other 의 키로 풀려 하면
    with pytest.raises(GSSError, match=f"Cannot decrypt ticket for {re.escape(svc)} using keytab key for {re.escape(other)}"):
        handshake(target, server_creds(other, str(kt2)))
    # acceptor 이름을 비우면 keytab 에서 티켓의 서비스 이름을 찾는다. 없으면 "not found in keytab (ticket kvno N)"
    with pytest.raises(GSSError, match=f"Request ticket server {re.escape(other)} not found in keytab \\(ticket kvno \\d+\\)"):
        handshake(Name(other, NameType.kerberos_principal), server_creds(svc, keytab, name=False))
    c, s, _ = handshake(target, server_creds(svc, keytab, name=False))
    assert str(s.target_name) == svc
    # 서비스 키를 바꿨는데(ktadd) 옛 keytab 을 쓰는 acceptor: 새 티켓은 kvno 가 달라 못 푼다 (03장의 GSSAPI 판)
    old_kt = tmp_path / "old.keytab"
    old_kt.write_bytes(open(keytab, "rb").read())
    kadmin(f"ktadd -k {keytab} {svc}")
    cli("kdestroy", "-c", os.environ["KRB5CCNAME"], check=False)
    cli("kinit", "-l", "1h", "alice", input=USER_PASSWORD + "\n")
    with pytest.raises(GSSError, match=f"Cannot find key for {re.escape(svc)} kvno \\d+ in keytab"):
        handshake(target, server_creds(svc, str(old_kt)))
    handshake(target, server_creds(svc, keytab))  # 새 keytab 은 된다
