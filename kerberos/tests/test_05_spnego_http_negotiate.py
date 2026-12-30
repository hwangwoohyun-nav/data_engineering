"""05. SPNEGO 와 HTTP Negotiate: negTokenInit/negTokenResp 해부, mech 협상(request-mic/MIC), 401 Negotiate 왕복(requests-gssapi), 상호 인증 모드, 대상 이름, 실패 진단."""
import base64
import json
import logging
import os
import re
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import gssapi
import gssapi.raw as raw
import pytest
import requests
import spnego
from gssapi import Credentials, MechType, Name, NameType, SecurityContext
from gssapi import RequirementFlag as RF
from gssapi.exceptions import GSSError
from requests_gssapi import DISABLED, OPTIONAL, REQUIRED, HTTPSPNEGOAuth
from requests_gssapi.exceptions import MutualAuthenticationError
from spnego._spnego import NegTokenInit, NegTokenResp, pack_mech_type_list, unpack_token

from conftest import CONTAINER, REALM, USER_PASSWORD, cli, docker_logs, kadmin, klist

SPNEGO = gssapi.OID.from_int_seq("1.3.6.1.5.5.2")
KRB5 = MechType.kerberos
KRB5_OID = "1.2.840.113554.1.2.2"
NTLM_OID = "1.3.6.1.4.1.311.2.2.10"
ACCEPT_COMPLETED, ACCEPT_INCOMPLETE, REJECT, REQUEST_MIC = 0, 1, 2, 3  # RFC 4178 negState
HOSTBASED = Name("HTTP@localhost4", NameType.hostbased_service)


@pytest.fixture(scope="module")
def http_svc(principal):
    # HTTP/localhost 는 12장 HDFS(WebHDFS) 가 keytab 으로 쓰므로, /etc/hosts 의 다른 loopback 이름(localhost4) 을 이 장의 서비스 호스트로 쓴다
    return principal("HTTP/localhost4", randkey=True, exact=True)


@pytest.fixture(scope="module")
def keytab(http_svc, tmp_path_factory):
    kt = tmp_path_factory.mktemp("kt") / "http.keytab"
    kadmin(f"ktadd -k {kt} {http_svc}")
    return str(kt)


@pytest.fixture(scope="module")
def server(keytab, tgt):
    """최소 Negotiate 서버: 401 + WWW-Authenticate: Negotiate → Authorization 토큰을 SPNEGO acceptor 로 검증 → 200 + 상호 인증 토큰."""
    screds = Credentials(usage="accept", name=HOSTBASED, store={"keytab": keytab})
    state = {"keytab": keytab, "_orig": keytab, "log": []}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            auth = self.headers.get("Authorization")
            state["log"].append((self.path, auth.split(" ")[0] if auth else None))
            if not auth or not auth.startswith("Negotiate "):
                self.send_response(401)
                self.send_header("WWW-Authenticate", "Negotiate")
                self.end_headers()
                return
            try:
                creds = screds if state["keytab"] == keytab else Credentials(usage="accept", name=HOSTBASED, store={"keytab": state["keytab"]})
                ctx = SecurityContext(creds=creds, usage="accept")
                out = ctx.step(base64.b64decode(auth.split(" ", 1)[1]))
                if not ctx.complete:
                    raise GSSError(0, 0)
            except GSSError as e:
                state["log"].append(("error", e.gen_message()))
                self.send_response(401)
                self.send_header("WWW-Authenticate", "Negotiate")
                self.end_headers()
                return
            body = json.dumps({"user": str(ctx.initiator_name), "mech": str(ctx.mech), "flags": int(ctx.actual_flags)}).encode()
            self.send_response(200)
            if self.path == "/badmutual":
                self.send_header("WWW-Authenticate", "Negotiate " + base64.b64encode(b"\x60\x08garbage").decode())
            elif out and self.path != "/nomutual":
                self.send_header("WWW-Authenticate", "Negotiate " + base64.b64encode(out).decode())
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    srv = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    state["url"] = f"http://localhost4:{srv.server_address[1]}"
    state["ip_url"] = f"http://127.0.0.1:{srv.server_address[1]}"
    yield state
    srv.shutdown()


def test_spnego_token_anatomy_with_pyspnego(http_svc, keytab, tgt):
    # pyspnego 는 자체 SPNEGO 구현(negotiate) 안에서 gssapi 로 Kerberos 토큰을 만든다. hostname+service → SPN HTTP/localhost4
    c = spnego.client(hostname="localhost4", service="HTTP", protocol="negotiate")
    assert c.spn == "HTTP/localhost4" and c.negotiated_protocol is None
    t1 = c.step()
    # negTokenInit: GSS 프레이밍 0x60 <len> OID 1.3.6.1.5.5.2(SPNEGO) 뒤에 mechTypes 목록 + 첫 mech 의 토큰(Kerberos AP-REQ) 을 미리 싣는다(optimistic)
    assert t1[:2] == b"\x60\x82" and t1[4:12] == bytes.fromhex("06062b0601050502")
    init = unpack_token(t1)
    assert isinstance(init, NegTokenInit) and init.mech_types == [KRB5_OID] and init.mech_token[:2] == b"\x60\x82"
    assert bytes.fromhex("06092a864886f712010202") in init.mech_token[:20]  # 안의 토큰은 krb5 OID
    # 서버도 pyspnego 로 (KRB5_KTNAME 으로 keytab 지정)
    os.environ["KRB5_KTNAME"] = keytab
    try:
        s = spnego.server(hostname="localhost4", service="HTTP", protocol="negotiate")
        t2 = s.step(t1)
    finally:
        del os.environ["KRB5_KTNAME"]
    resp = unpack_token(t2)
    # negTokenResp: accept-completed, 고른 mech, 그 mech 의 응답 토큰(AP-REP). 클라이언트가 고른 첫 mech 를 서버도 골랐으니 MIC 는 없다
    assert isinstance(resp, NegTokenResp) and resp.neg_state == ACCEPT_COMPLETED and str(resp.supported_mech) == KRB5_OID
    assert resp.mech_list_mic is None and len(resp.response_token) < 200
    assert c.step(t2) is None and c.complete and s.complete
    assert s.client_principal == f"alice@{REALM}" and c.negotiated_protocol == s.negotiated_protocol == "kerberos"
    assert c.session_key == s.session_key and len(c.session_key) == 32
    assert s.unwrap(c.wrap(b"hello").data).data == b"hello"
    # protocol="kerberos" 면 SPNEGO 포장 없이 krb5 토큰이 바로 나온다
    k = spnego.client(hostname="localhost4", service="HTTP", protocol="kerberos")
    assert bytes.fromhex("06092a864886f712010202") in k.step()[:20]


def test_mechanism_negotiation_states(http_svc, keytab, tgt):
    all_creds = Credentials(usage="accept", name=HOSTBASED, store={"keytab": keytab})
    krb_only = Credentials(usage="accept", name=HOSTBASED, store={"keytab": keytab}, mechs=[KRB5])
    assert set(map(str, all_creds.mechs)) >= {str(SPNEGO), str(KRB5)} and [str(m) for m in krb_only.mechs] == [str(KRB5)]
    # python-gssapi 로 SPNEGO initiator: 완료 전엔 mech 가 SPNEGO, 완료되면 협상된 krb5 로 바뀐다
    c = SecurityContext(name=HOSTBASED, usage="initiate", mech=SPNEGO, flags=RF.mutual_authentication)
    t1 = c.step()
    assert str(c.mech) == str(SPNEGO) and [str(m) for m in unpack_token(t1).mech_types] == [KRB5_OID]
    s = SecurityContext(creds=all_creds, usage="accept")
    t2 = s.step(t1)
    c.step(t2)
    assert c.complete and s.complete and str(c.mech) == str(s.mech) == str(KRB5)
    # SPNEGO acceptor 자격 증명은 포장 없는 krb5 토큰도 받는다 (mech 를 토큰 OID 로 고른다)
    raw_tok = SecurityContext(name=HOSTBASED, usage="initiate", mech=KRB5).step()
    s = SecurityContext(creds=all_creds, usage="accept")
    s.step(raw_tok)
    assert s.complete
    # 반대로 krb5 만 가진 acceptor 는 SPNEGO 토큰을 못 받는다
    with pytest.raises(GSSError, match="No credentials were supplied"):
        SecurityContext(creds=krb_only, usage="accept").step(SecurityContext(name=HOSTBASED, usage="initiate", mech=SPNEGO).step())
    # 서버가 모르는 mech(NTLM) 만 제시 → reject(2) 토큰을 돌려주고(python-gssapi 지연 예외) unsupported mechanism
    s = SecurityContext(creds=all_creds, usage="accept")
    assert unpack_token(s.step(NegTokenInit(mech_types=[NTLM_OID], mech_token=b"NTLMSSP\x00").pack())).neg_state == REJECT
    with pytest.raises(GSSError, match="An unsupported mechanism was requested"):
        s.complete
    # [NTLM, krb5] 순서로 제시하고 토큰은 안 실으면: 서버는 krb5 를 고르고 request-mic(3). 첫 선호 mech 가 아니라서 mechlist MIC 로 다운그레이드를 막는다
    mechs = [NTLM_OID, KRB5_OID]
    s = SecurityContext(creds=all_creds, usage="accept")
    resp = unpack_token(s.step(NegTokenInit(mech_types=mechs).pack()))
    assert resp.neg_state == REQUEST_MIC and str(resp.supported_mech) == KRB5_OID and resp.response_token is None and not s.complete
    ck = SecurityContext(name=HOSTBASED, usage="initiate", mech=KRB5, flags=RF.mutual_authentication | RF.integrity)
    resp2 = unpack_token(s.step(NegTokenResp(response_token=ck.step()).pack()))
    assert resp2.neg_state == ACCEPT_INCOMPLETE and resp2.mech_list_mic is not None and not s.complete
    ck.step(resp2.response_token)
    ck.verify_signature(pack_mech_type_list(mechs), resp2.mech_list_mic)  # 서버 MIC = 세션 키로 서명한 mechTypes DER
    assert s.step(NegTokenResp(neg_state=ACCEPT_COMPLETED, mech_list_mic=ck.get_signature(pack_mech_type_list(mechs))).pack()) is None and s.complete
    # 틀린 MIC 면 거부
    s = SecurityContext(creds=all_creds, usage="accept")
    s.step(NegTokenInit(mech_types=mechs).pack())
    ck = SecurityContext(name=HOSTBASED, usage="initiate", mech=KRB5, flags=RF.mutual_authentication | RF.integrity)
    r = unpack_token(s.step(NegTokenResp(response_token=ck.step()).pack()))
    ck.step(r.response_token)
    with pytest.raises(GSSError, match="invalid Message Integrity Check"):
        s.step(NegTokenResp(neg_state=ACCEPT_COMPLETED, mech_list_mic=ck.get_signature(b"tampered")).pack())
        s.complete  # 지연 예외


def test_http_401_negotiate_round_trip(server, tgt, http_svc):
    # 인증 없이: 401 + WWW-Authenticate: Negotiate (challenge 에는 토큰이 없다)
    r = requests.get(server["url"] + "/")
    assert r.status_code == 401 and r.headers["WWW-Authenticate"] == "Negotiate"
    # requests-gssapi: 401 을 보고 Authorization: Negotiate <base64 negTokenInit> 로 재시도 → 200
    server["log"].clear()
    r = requests.get(server["url"] + "/", auth=HTTPSPNEGOAuth())
    assert r.status_code == 200 and [h.status_code for h in r.history] == [401]
    assert server["log"] == [("/", None), ("/", "Negotiate")]
    assert r.json()["user"] == f"alice@{REALM}" and r.json()["mech"] == str(KRB5)
    sent = base64.b64decode(r.request.headers["Authorization"].split(" ")[1])
    assert isinstance(unpack_token(sent), NegTokenInit)
    # 서버의 200 응답에 온 WWW-Authenticate 는 negTokenResp(AP-REP): 클라이언트가 서버를 검증하는 상호 인증 재료
    back = unpack_token(base64.b64decode(r.headers["WWW-Authenticate"].split(" ")[1]))
    assert isinstance(back, NegTokenResp) and back.neg_state == ACCEPT_COMPLETED
    # 라이브러리 없이 손으로: gssapi 토큰을 base64 로 헤더에 싣는다
    ctx = SecurityContext(name=HOSTBASED, usage="initiate", mech=SPNEGO, flags=RF.mutual_authentication)
    r = requests.get(server["url"] + "/manual", headers={"Authorization": "Negotiate " + base64.b64encode(ctx.step()).decode()})
    assert r.status_code == 200
    ctx.step(base64.b64decode(r.headers["WWW-Authenticate"].split(" ")[1]))
    assert ctx.complete and str(ctx.target_name) == http_svc
    # 서비스 티켓이 캐시에 남고, 다음 요청은 KDC 없이(TGS 없이) 진행된다
    assert http_svc in klist(tgt)
    before = docker_logs(CONTAINER).count(f"for {http_svc}")
    assert requests.get(server["url"] + "/", auth=HTTPSPNEGOAuth()).status_code == 200
    assert docker_logs(CONTAINER).count(f"for {http_svc}") == before


def test_mutual_authentication_modes(server, tgt):
    # 기본 DISABLED: 서버가 보낸 AP-REP 을 보지 않는다. REQUIRED: 200 이어도 서버 토큰이 없거나 깨지면 예외 (응답 본문도 지워 준다)
    assert requests.get(server["url"] + "/nomutual", auth=HTTPSPNEGOAuth()).status_code == 200
    assert requests.get(server["url"] + "/nomutual", auth=HTTPSPNEGOAuth(mutual_authentication=OPTIONAL)).status_code == 200
    with pytest.raises(MutualAuthenticationError, match="Unable to authenticate"):
        requests.get(server["url"] + "/nomutual", auth=HTTPSPNEGOAuth(mutual_authentication=REQUIRED))
    # 함정: 서버가 "깨진" 토큰을 보내면 requests-gssapi 1.4.0 은 통과시킨다. python-gssapi 가 step() 오류를 미루는데(04장) 라이브러리는 step 결과만 보고 .complete 를 확인하지 않는다
    auth = HTTPSPNEGOAuth(mutual_authentication=REQUIRED)
    assert requests.get(server["url"] + "/badmutual", auth=auth).status_code == 200
    with pytest.raises(GSSError, match="Invalid token was supplied"):
        auth.context["localhost4"].complete
    r = requests.get(server["url"] + "/", auth=HTTPSPNEGOAuth(mutual_authentication=REQUIRED))
    assert r.status_code == 200 and r.json()["user"] == f"alice@{REALM}"
    assert requests.get(server["url"] + "/", auth=HTTPSPNEGOAuth(mutual_authentication=DISABLED)).status_code == 200


def test_opportunistic_and_target_name(server, tgt, caplog):
    # opportunistic: 401 을 기다리지 않고 첫 요청부터 토큰을 보낸다 (왕복 1회 절약, 서버가 Negotiate 를 받는 걸 알 때)
    server["log"].clear()
    r = requests.get(server["url"] + "/", auth=HTTPSPNEGOAuth(opportunistic_auth=True))
    assert r.status_code == 200 and r.history == [] and server["log"] == [("/", "Negotiate")]
    # 대상 이름은 기본 "HTTP@<URL 호스트>". IP 로 접속하면 HTTP/127.0.0.1 티켓을 KDC 에 요청하고 실패 → 조용히 401 로 끝난다 (로그에만 남는다)
    with caplog.at_level(logging.ERROR, logger="requests_gssapi"):
        r = requests.get(server["ip_url"] + "/", auth=HTTPSPNEGOAuth())
    assert r.status_code == 401 and f"Server HTTP/127.0.0.1@{REALM} not found in Kerberos database" in caplog.text
    # target_name 으로 SPN 을 고정하면 된다 (리버스 프록시/로드밸런서 뒤의 실제 이름)
    r = requests.get(server["ip_url"] + "/", auth=HTTPSPNEGOAuth(target_name="HTTP@localhost4"))
    assert r.status_code == 200
    # hostbased 이름은 realm 을 [domain_realm] 으로 찾는다
    assert str(Name("HTTP@localhost4", NameType.hostbased_service).canonicalize(KRB5)) == f"HTTP/localhost4@{REALM}"
    # creds= 로 다른 사용자의 자격 증명을 명시할 수 있다 (비밀번호로 직접 획득한 bob). 기본 획득은 krb5 mech 만 들어 있으므로 SPNEGO 도 넣어 획득한다
    bob_name = Name(f"bob@{REALM}", NameType.kerberos_principal)
    assert [str(m) for m in Credentials(base=raw.acquire_cred_with_password(bob_name, b"learn-user-pw0", usage="initiate").creds).mechs] == [str(KRB5)]
    bob = Credentials(base=raw.acquire_cred_with_password(bob_name, b"learn-user-pw0", usage="initiate", mechs=[SPNEGO, KRB5]).creds)
    r = requests.get(server["url"] + "/", auth=HTTPSPNEGOAuth(creds=bob))
    assert r.status_code == 200 and r.json()["user"] == f"bob@{REALM}"


def test_failures_no_ticket_and_stale_keytab(server, tgt, caplog, tmp_path, keytab, http_svc):
    # TGT 가 없으면: 클라이언트가 토큰을 못 만들어 401 그대로 (SPNEGOExchangeError 는 삼켜지고 로그에 남는다). SPNEGO 의 오류 문구는 "mechanisms to negotiate" 뿐이라 원인(캐시 없음) 은 mech=KRB5 로 해 봐야 보인다
    os.environ["KRB5CCNAME"] = "FILE:/nonexistent"
    try:
        with caplog.at_level(logging.ERROR, logger="requests_gssapi"):
            r = requests.get(server["url"] + "/", auth=HTTPSPNEGOAuth())
        assert r.status_code == 401 and "SPNEGO cannot find mechanisms to negotiate" in caplog.text  # SPNEGO 는 krb5 의 원인을 가린다
        caplog.clear()
        with caplog.at_level(logging.ERROR, logger="requests_gssapi"):
            assert requests.get(server["url"] + "/", auth=HTTPSPNEGOAuth(mech=KRB5)).status_code == 401
        assert "No Kerberos credentials available (default cache: FILE:/nonexistent)" in caplog.text
    finally:
        os.environ["KRB5CCNAME"] = tgt
    # 서비스 키를 회전했는데 서버가 옛 keytab 을 쓰면: 클라이언트는 정상 토큰(새 kvno 티켓) 을 보내지만 서버가 못 풀어 401. 원인은 서버 로그에만 있다
    old = tmp_path / "old.keytab"
    old.write_bytes(open(keytab, "rb").read())
    kadmin(f"ktadd -k {keytab} {http_svc}")  # 새 키(kvno+1) 를 keytab 에 덧붙인다
    cli("kdestroy")
    cli("kinit", "-f", "-l", "1h", "alice", input=USER_PASSWORD + "\n")  # 캐시의 옛 kvno 서비스 티켓을 버리고 새로 받게
    server["keytab"] = str(old)
    try:
        server["log"].clear()
        r = requests.get(server["url"] + "/", auth=HTTPSPNEGOAuth())
        assert r.status_code == 401 and [h.status_code for h in r.history] == [401]
        errors = [m for k, m in server["log"] if k == "error"]
        assert errors and all(re.search(rf"Request ticket server {re.escape(http_svc)} kvno \d+ not found in keytab; keytab is likely out of date", e) for e in errors), errors
    finally:
        server["keytab"] = server["_orig"]
    assert requests.get(server["url"] + "/", auth=HTTPSPNEGOAuth()).status_code == 200
