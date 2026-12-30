"""notes/09-tls.md 의 증거: ldaps/StartTLS, 인증서 검증, olcSecurity ssf, 클라이언트 인증서 SASL EXTERNAL, 인증서 교체."""
import ssl
import subprocess
from pathlib import Path

import pytest
from ldap3 import BASE as SCOPE_BASE
from ldap3 import EXTERNAL, MODIFY_DELETE, MODIFY_REPLACE, SASL, Connection, Server, Tls
from ldap3.core.exceptions import LDAPSocketOpenError

from conftest import ADMIN_DN, ADMIN_PW, CONFIG_DN, CONTAINER, HOST, LDAPS_PORT, PORT, ROOT, USER_PW, docker_exec, search, try_bind, user_dn

CA = ROOT / ".ldap" / "ca.crt"
TLS_HOST = "localhost" if HOST == "127.0.0.1" else HOST  # ldap3 의 호스트 이름 검사는 IP SAN 을 못 맞춘다 → DNS SAN 인 localhost 로


@pytest.fixture(scope="module", autouse=True)
def ca_file():
    CA.parent.mkdir(exist_ok=True)
    subprocess.run(["docker", "cp", f"{CONTAINER}:/etc/ldap/certs/ca.crt", str(CA)], check=True, capture_output=True)
    return CA


def tls(**kw):
    return Tls(validate=ssl.CERT_REQUIRED, ca_certs_file=str(CA), **kw)


def ldaps(user=ADMIN_DN, password=ADMIN_PW, host=TLS_HOST, **tls_kw):
    srv = Server(host, port=LDAPS_PORT, use_ssl=True, tls=tls(**tls_kw), connect_timeout=5)
    return Connection(srv, user, password, auto_bind=True)


def test_ldaps_requires_trusting_the_ca_and_matching_name():
    with pytest.raises(LDAPSocketOpenError, match="CERTIFICATE_VERIFY_FAILED"):
        Connection(Server(TLS_HOST, port=LDAPS_PORT, use_ssl=True, tls=Tls(validate=ssl.CERT_REQUIRED), connect_timeout=5), auto_bind=True)
    with pytest.raises(LDAPSocketOpenError, match="doesn't match any name"):  # IP 로 붙으면 ldap3 가 SAN IP 를 못 맞춘다 (파이썬 ssl 은 맞춘다)
        Connection(Server("127.0.0.1", port=LDAPS_PORT, use_ssl=True, tls=tls(), connect_timeout=5), auto_bind=True)
    conn = ldaps()
    assert conn.extend.standard.who_am_i() == f"dn:{ADMIN_DN}"
    assert conn.socket.version() == "TLSv1.3"  # 예측 1 맞음
    assert conn.socket.getpeercert()["subject"] == ((("commonName", "ldap"),),)
    assert ("IP Address", "127.0.0.1") in conn.socket.getpeercert()["subjectAltName"]
    conn.unbind()
    assert ldaps(valid_names=["ldap"]).extend.standard.who_am_i()  # valid_names 는 호스트 이름 대신 받아들일 이름 "추가"


def test_starttls_upgrades_a_plain_connection():
    srv = Server(TLS_HOST, port=PORT, tls=tls(), connect_timeout=5)
    conn = Connection(srv, ADMIN_DN, ADMIN_PW, auto_bind=False)
    assert conn.open() is None or True
    assert conn.start_tls(), conn.result  # 확장 연산 1.3.6.1.4.1.1466.20037
    assert conn.socket.version().startswith("TLSv1")
    assert conn.bind() and conn.extend.standard.who_am_i() == f"dn:{ADMIN_DN}"  # 예측 2 맞음
    assert conn.start_tls() is False and conn.result is None  # 이미 TLS 면 ldap3 가 보내지도 않고 False
    conn.unbind()
    out = docker_exec("sh", "-c", f"LDAPTLS_CACERT=/etc/ldap/certs/ca.crt ldapwhoami -x -ZZ -H ldap://localhost -D {ADMIN_DN} -w {ADMIN_PW}")  # -ZZ: StartTLS 강제, CA 는 환경 변수
    assert out.strip() == f"dn:{ADMIN_DN}"


def test_security_ssf_blocks_plaintext_and_ldapi(config):
    secure = ldaps(CONFIG_DN, ADMIN_PW)  # 평문 세션은 아래 설정 뒤에 막히므로 TLS 로 설정한다
    assert secure.modify("cn=config", {"olcSecurity": [(MODIFY_REPLACE, ["ssf=128"])]}), secure.result
    try:
        ok, r = try_bind(ADMIN_DN, ADMIN_PW)
        assert not ok and r["result"] == 13 and r["description"] == "confidentialityRequired"  # 예측 3 맞음
        assert "confidentiality required" in r["message"]
        anon = Connection(Server(HOST, port=PORT, connect_timeout=5), auto_bind=True)  # 익명 연결 자체는 되지만
        anon.search("", "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["namingContexts"])
        assert anon.result["result"] == 13  # rootDSE 읽기도 막힌다 (헬스체크 깨짐)
        anon.unbind()
        assert ldaps().extend.standard.who_am_i() == f"dn:{ADMIN_DN}"  # TLS 세션은 ssf 256 (AES256)
        r = subprocess.run(["docker", "exec", CONTAINER, "ldapwhoami", "-Y", "EXTERNAL", "-Q", "-H", "ldapi:///"], capture_output=True, text=True)
        assert r.returncode != 0 and "Confidentiality required (13)" in r.stderr  # ldapi 의 기본 olcLocalSSF 71 < 128
        assert secure.modify("cn=config", {"olcLocalSSF": [(MODIFY_REPLACE, ["128"])]}), secure.result
        r = subprocess.run(["docker", "exec", CONTAINER, "ldapwhoami", "-Y", "EXTERNAL", "-Q", "-H", "ldapi:///"], capture_output=True, text=True)
        assert r.returncode == 0
    finally:
        # 함정: olcSecurity 를 delete 하면 성공하지만 요구 사항은 메모리에 남는다 → ssf=0 으로 replace 해 끈 뒤 지운다
        assert secure.modify("cn=config", {"olcSecurity": [(MODIFY_REPLACE, ["ssf=0"])]}), secure.result
        assert secure.modify("cn=config", {"olcSecurity": [(MODIFY_DELETE, [])]}), secure.result
        secure.modify("cn=config", {"olcLocalSSF": [(MODIFY_DELETE, [])]})  # 없으면 noSuchAttribute (무시)
    secure.unbind()
    assert try_bind(ADMIN_DN, ADMIN_PW)[0]


def test_client_certificate_sasl_external(tmp_path):
    # CA 로 서명한 클라이언트 인증서. subject 를 alice 의 DN 과 같게 만들면 EXTERNAL 의 신원이 alice 가 된다
    docker_exec("sh", "-c", "cd /etc/ldap/certs && openssl req -newkey rsa:2048 -nodes -subj '/DC=local/DC=learn/OU=people/UID=alice' "
                "-keyout alice.key -out alice.csr 2>/dev/null && openssl x509 -req -in alice.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 30 -out alice.crt 2>/dev/null")
    for f in ("alice.crt", "alice.key"):
        subprocess.run(["docker", "cp", f"{CONTAINER}:/etc/ldap/certs/{f}", str(tmp_path / f)], check=True, capture_output=True)
    srv = Server(TLS_HOST, port=LDAPS_PORT, use_ssl=True, connect_timeout=5,
                 tls=tls(local_certificate_file=str(tmp_path / "alice.crt"), local_private_key_file=str(tmp_path / "alice.key")))
    conn = Connection(srv, authentication=SASL, sasl_mechanism=EXTERNAL, sasl_credentials="", auto_bind=False)  # 빈 자격 증명을 꼭 준다
    assert conn.bind(), conn.result
    assert conn.extend.standard.who_am_i() == f"dn:{user_dn('alice')}"  # 예측 4 맞음
    noauthz = Connection(srv, authentication=SASL, sasl_mechanism=EXTERNAL, auto_bind=False)
    assert not noauthz.bind() and noauthz.result["description"] == "saslBindInProgress"  # sasl_credentials 가 None 이면 서버가 계속 기다린다
    assert search(conn, user_dn("alice"), scope=SCOPE_BASE, attributes=["userPassword"])[0][1]["userPassword"]  # self 권한으로 동작
    conn.unbind()
    # 인증서 없이 EXTERNAL → 실패
    conn = Connection(Server(TLS_HOST, port=LDAPS_PORT, use_ssl=True, tls=tls(), connect_timeout=5), authentication=SASL, sasl_mechanism=EXTERNAL, sasl_credentials="", auto_bind=False)
    assert not conn.bind() and conn.result["result"] in (7, 48, 49), conn.result
    conn.unbind()


def test_certificate_can_be_replaced_without_restart(config):
    before = ldaps().socket.getpeercert()["serialNumber"]
    docker_exec("sh", "-c", "cd /etc/ldap/certs && openssl req -newkey rsa:2048 -nodes -subj '/CN=ldap-renewed' -keyout server2.key -out server2.csr 2>/dev/null"
                " && printf 'subjectAltName=DNS:ldap,DNS:localhost,IP:127.0.0.1\\n' > san2.cnf"
                " && openssl x509 -req -in server2.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 30 -extfile san2.cnf -out server2.crt 2>/dev/null"
                " && chown openldap:openldap server2.* && chmod 600 server2.key")
    assert config.modify("cn=config", {"olcTLSCertificateFile": [(MODIFY_REPLACE, ["/etc/ldap/certs/server2.crt"])],
                                       "olcTLSCertificateKeyFile": [(MODIFY_REPLACE, ["/etc/ldap/certs/server2.key"])]}), config.result
    try:
        cert = ldaps().socket.getpeercert()
        assert cert["serialNumber"] != before and cert["subject"] == ((("commonName", "ldap-renewed"),),)  # 예측 5 맞음
    finally:
        assert config.modify("cn=config", {"olcTLSCertificateFile": [(MODIFY_REPLACE, ["/etc/ldap/certs/server.crt"])],
                                           "olcTLSCertificateKeyFile": [(MODIFY_REPLACE, ["/etc/ldap/certs/server.key"])]}), config.result
    assert ldaps().socket.getpeercert()["serialNumber"] == before
