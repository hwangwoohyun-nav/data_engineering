"""08 PKI: root/intermediate CA, role 제약, issue/sign, 체인 검증(cryptography), TTL 상한, revoke/CRL, issuers, config/urls, tidy, HTTPS 서버 검증."""
import datetime as dt
import http.server
import ssl
import threading
import socket

import hvac
import pytest
import requests
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa, ec, padding
from cryptography.x509.oid import ExtensionOID, NameOID, ExtendedKeyUsageOID

from conftest import raw, wait_for


@pytest.fixture(scope="module")
def root(reg, vault):
    m = reg.mount("pki", prefix="08root", config={"max_lease_ttl": "87600h"})
    r = vault.secrets.pki.generate_root("internal", "Learn Root CA", mount_point=m, extra_params={"ttl": "87600h", "issuer_name": "root-2026"})
    assert "private_key" not in r["data"] and r["data"]["certificate"].startswith("-----BEGIN CERTIFICATE-----")
    return m


@pytest.fixture(scope="module")
def inter(reg, vault, root):
    m = reg.mount("pki", prefix="08int", config={"max_lease_ttl": "43800h"})
    csr = vault.secrets.pki.generate_intermediate("internal", "Learn Intermediate CA", mount_point=m, extra_params={"issuer_name": "int-2026"})["data"]["csr"]
    signed = vault.secrets.pki.sign_intermediate(csr, "Learn Intermediate CA", mount_point=root, extra_params={"ttl": "43800h", "format": "pem_bundle"})["data"]
    imported = vault.secrets.pki.set_signed_intermediate(signed["certificate"], mount_point=m)["data"]
    # generate-intermediate 의 issuer_name 은 (아직 issuer 가 없어서) 무시된다. 키가 매핑된 issuer 를 찾아 이름을 붙인다
    mine = [i for i, k in imported["mapping"].items() if k][0]
    vault.secrets.pki.update_issuer(mine, mount_point=m, extra_params={"issuer_name": "int-2026"})
    vault.secrets.pki.set_urls({"issuing_certificates": [f"http://vault:8200/v1/{m}/ca"], "crl_distribution_points": [f"http://vault:8200/v1/{m}/crl"]}, mount_point=m)
    vault.secrets.pki.create_or_update_role("web", mount_point=m, extra_params={
        "allowed_domains": ["learn.test"], "allow_subdomains": True, "allow_bare_domains": False, "allow_ip_sans": True,
        "max_ttl": "72h", "ttl": "24h", "key_type": "rsa", "key_bits": 2048, "server_flag": True, "client_flag": False,
    })
    return m


def pem_cert(pem: str) -> x509.Certificate:
    return x509.load_pem_x509_certificate(pem.encode())


def verify_signed_by(child: x509.Certificate, parent: x509.Certificate):
    pub = parent.public_key()
    if isinstance(pub, rsa.RSAPublicKey):
        pub.verify(child.signature, child.tbs_certificate_bytes, padding.PKCS1v15(), child.signature_hash_algorithm)
    else:
        pub.verify(child.signature, child.tbs_certificate_bytes, ec.ECDSA(child.signature_hash_algorithm))


# ---------------------------------------------------------------- CA 체인

def test_root_and_intermediate_chain(vault, root, inter):
    root_pem = raw("GET", f"{root}/ca/pem", token=None).text          # CA 인증서는 인증 없이 읽힌다
    int_chain = raw("GET", f"{inter}/ca_chain", token=None).text
    r = pem_cert(root_pem)
    assert r.subject == r.issuer and r.subject.get_attributes_for_oid(NameOID.COMMON_NAME)[0].value == "Learn Root CA"
    assert r.extensions.get_extension_for_oid(ExtensionOID.BASIC_CONSTRAINTS).value.ca is True
    certs = x509.load_pem_x509_certificates(int_chain.encode())
    assert len(certs) == 2 and certs[0].subject.rfc4514_string().startswith("CN=Learn Intermediate CA") and certs[1] == r
    verify_signed_by(certs[0], r)
    assert certs[0].extensions.get_extension_for_oid(ExtensionOID.BASIC_CONSTRAINTS).value.ca is True
    # 중간 CA 마운트: set-signed 에 pem_bundle(중간+루트) 을 넣었더니 루트도 "키 없는 issuer" 로 들어왔다 (ca_chain 을 만들기 위해)
    issuers = {i: vault.secrets.pki.read_issuer(i, mount_point=inter)["data"] for i in vault.secrets.pki.list_issuers(mount_point=inter)["data"]["keys"]}
    assert len(issuers) == 2
    mine = [d for d in issuers.values() if d["key_id"]][0]
    imported = [d for d in issuers.values() if not d["key_id"]][0]
    assert mine["issuer_name"] == "int-2026" and imported["issuer_name"] == "" and pem_cert(imported["certificate"]) == r   # 루트 키는 root 마운트에만
    assert vault.secrets.pki.read_issuer("default", mount_point=inter)["data"]["issuer_name"] == "int-2026"
    assert vault.secrets.pki.read_issuer("default", mount_point=root)["data"]["issuer_name"] == "root-2026"
    # 루트 CA 는 10년, 중간은 5년
    assert (r.not_valid_after_utc - r.not_valid_before_utc).days >= 3649
    assert (certs[0].not_valid_after_utc - certs[0].not_valid_before_utc).days in (1824, 1825)


# ---------------------------------------------------------------- issue

def test_issue_returns_key_and_chain_and_verifies(vault, inter):
    out = vault.secrets.pki.generate_certificate("web", "app.learn.test", mount_point=inter, extra_params={"alt_names": "api.learn.test", "ip_sans": "127.0.0.1", "ttl": "1h"})
    d = out["data"]
    assert set(d) >= {"certificate", "private_key", "private_key_type", "issuing_ca", "ca_chain", "serial_number", "expiration"}
    assert d["private_key_type"] == "rsa" and d["private_key"].startswith("-----BEGIN RSA PRIVATE KEY-----")
    assert out["lease_id"] == "" and out["lease_duration"] == 0            # 인증서는 lease 가 아니다 (만료는 인증서 자체에)
    cert = pem_cert(d["certificate"])
    assert cert.subject.get_attributes_for_oid(NameOID.COMMON_NAME)[0].value == "app.learn.test"
    san = cert.extensions.get_extension_for_oid(ExtensionOID.SUBJECT_ALTERNATIVE_NAME).value
    assert set(san.get_values_for_type(x509.DNSName)) == {"app.learn.test", "api.learn.test"}
    assert [str(ip) for ip in san.get_values_for_type(x509.IPAddress)] == ["127.0.0.1"]
    eku = cert.extensions.get_extension_for_oid(ExtensionOID.EXTENDED_KEY_USAGE).value
    assert ExtendedKeyUsageOID.SERVER_AUTH in eku and ExtendedKeyUsageOID.CLIENT_AUTH not in eku     # server_flag 만
    with pytest.raises(x509.ExtensionNotFound):                              # 리프엔 basicConstraints 자체를 넣지 않는다
        cert.extensions.get_extension_for_oid(ExtensionOID.BASIC_CONSTRAINTS)
    # 1시간짜리. expiration 은 unix time
    assert abs((cert.not_valid_after_utc - cert.not_valid_before_utc).total_seconds() - 3600) < 60
    assert abs(d["expiration"] - cert.not_valid_after_utc.timestamp()) < 2
    # 체인: 중간 CA 가 서명했고, 응답 ca_chain 은 [중간, 루트]
    verify_signed_by(cert, pem_cert(d["issuing_ca"]))
    assert len(d["ca_chain"]) == 2
    # AIA/CRL DP 가 config/urls 대로 들어갔다
    aia = cert.extensions.get_extension_for_oid(ExtensionOID.AUTHORITY_INFORMATION_ACCESS).value
    assert aia[0].access_location.value == f"http://vault:8200/v1/{inter}/ca"
    crl_dp = cert.extensions.get_extension_for_oid(ExtensionOID.CRL_DISTRIBUTION_POINTS).value
    assert crl_dp[0].full_name[0].value == f"http://vault:8200/v1/{inter}/crl"
    # 개인키-인증서 짝이 맞는다
    key = serialization.load_pem_private_key(d["private_key"].encode(), password=None)
    assert key.public_key().public_numbers() == cert.public_key().public_numbers()
    # 발급된 인증서는 cert/<serial> 로 다시 읽을 수 있다 (개인키는 저장하지 않으므로 없다)
    stored = vault.secrets.pki.read_certificate(d["serial_number"], mount_point=inter)["data"]
    assert stored["certificate"] == d["certificate"] and "private_key" not in stored
    assert d["serial_number"] in vault.secrets.pki.list_certificates(mount_point=inter)["data"]["keys"]


def test_role_rejects_disallowed_names(vault, inter):
    for cn in ("evil.com", "learn.test", "deep.sub.other.test"):
        with pytest.raises(hvac.exceptions.InvalidRequest, match="common name .* not allowed by this role"):
            vault.secrets.pki.generate_certificate("web", cn, mount_point=inter)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="subject alternate name .* not allowed by this role"):
        vault.secrets.pki.generate_certificate("web", "ok.learn.test", mount_point=inter, extra_params={"alt_names": "evil.com"})
    # 깊은 서브도메인은 allow_subdomains 로 허용된다
    vault.secrets.pki.generate_certificate("web", "a.b.learn.test", mount_point=inter, extra_params={"ttl": "1h"})
    # 와일드카드는 allow_wildcard_certificates(기본 true) 지만 glob 은 allow_glob_domains 가 필요
    vault.secrets.pki.generate_certificate("web", "*.learn.test", mount_point=inter, extra_params={"ttl": "1h"})


def test_ttl_is_capped_by_role_max_ttl_and_ca_expiry(vault, reg, inter, root):
    # role max_ttl(72h) 를 넘는 요청은 오류 없이 72h 로 잘린다
    d = vault.secrets.pki.generate_certificate("web", "ttl.learn.test", mount_point=inter, extra_params={"ttl": "1000h"})["data"]
    cert = pem_cert(d["certificate"])
    assert abs((cert.not_valid_after_utc - cert.not_valid_before_utc).total_seconds() - 72 * 3600) < 120
    # ttl 을 안 주면 role ttl(24h)
    d = vault.secrets.pki.generate_certificate("web", "ttl2.learn.test", mount_point=inter)["data"]
    cert = pem_cert(d["certificate"])
    assert abs((cert.not_valid_after_utc - cert.not_valid_before_utc).total_seconds() - 24 * 3600) < 120
    # CA 만료를 넘는 TTL: 짧은 CA 를 하나 만들어 본다. 기본(leaf_not_after_behavior=err) 은 거부
    short = reg.mount("pki", prefix="08short", config={"max_lease_ttl": "87600h"})
    vault.secrets.pki.generate_root("internal", "Short CA", mount_point=short, extra_params={"ttl": "2h"})
    vault.secrets.pki.create_or_update_role("any", mount_point=short, extra_params={"allow_any_name": True, "max_ttl": "100h"})
    with pytest.raises(hvac.exceptions.InvalidRequest, match="cannot satisfy request, as TTL would result in notAfter .* that is beyond the expiration of the CA certificate"):
        vault.secrets.pki.generate_certificate("any", "x.test", mount_point=short, extra_params={"ttl": "10h"})
    # issuer 의 leaf_not_after_behavior=truncate 면 CA 만료로 잘라서 발급
    vault.secrets.pki.update_issuer("default", mount_point=short, extra_params={"leaf_not_after_behavior": "truncate"})
    d = vault.secrets.pki.generate_certificate("any", "x.test", mount_point=short, extra_params={"ttl": "10h"})["data"]
    ca = pem_cert(raw("GET", f"{short}/ca/pem", token=None).text)
    assert pem_cert(d["certificate"]).not_valid_after_utc == ca.not_valid_after_utc


def test_sign_csr_keeps_private_key_on_client(vault, inter):
    key = ec.generate_private_key(ec.SECP256R1())
    csr = (x509.CertificateSigningRequestBuilder()
           .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "csr.learn.test")]))
           .add_extension(x509.SubjectAlternativeName([x509.DNSName("csr.learn.test")]), critical=False)
           .sign(key, hashes.SHA256()))
    pem = csr.public_bytes(serialization.Encoding.PEM).decode()
    # role 은 key_type rsa 인데 CSR 키는 EC → 거부. key_type any 인 role 로
    with pytest.raises(hvac.exceptions.InvalidRequest, match="role requires keys of type rsa"):
        vault.secrets.pki.sign_certificate("web", pem, "csr.learn.test", mount_point=inter)
    vault.secrets.pki.create_or_update_role("web-any", mount_point=inter, extra_params={"allowed_domains": ["learn.test"], "allow_subdomains": True, "key_type": "any", "max_ttl": "72h"})
    d = vault.secrets.pki.sign_certificate("web-any", pem, "csr.learn.test", mount_point=inter, extra_params={"ttl": "1h"})["data"]
    assert "private_key" not in d
    cert = pem_cert(d["certificate"])
    assert cert.public_key().public_numbers() == key.public_key().public_numbers()
    verify_signed_by(cert, pem_cert(d["issuing_ca"]))


# ---------------------------------------------------------------- HTTPS 서버로 실제 검증

def test_issued_cert_serves_https_verified_by_ca_bundle(vault, inter, tmp_path):
    d = vault.secrets.pki.generate_certificate("web", "localhost", mount_point=inter, extra_params={"ip_sans": "127.0.0.1", "ttl": "1h"}) if False else None
    # role 은 learn.test 만 허용하므로 localhost 용 role 을 따로 (allow_localhost 기본 true 지만 allowed_domains 와 별개)
    vault.secrets.pki.create_or_update_role("local", mount_point=inter, extra_params={"allow_localhost": True, "allow_ip_sans": True, "max_ttl": "1h"})
    d = vault.secrets.pki.generate_certificate("local", "localhost", mount_point=inter, extra_params={"ip_sans": "127.0.0.1", "ttl": "1h"})["data"]
    cert_file, key_file, ca_file = tmp_path / "cert.pem", tmp_path / "key.pem", tmp_path / "ca.pem"
    cert_file.write_text(d["certificate"] + "\n" + "\n".join(d["ca_chain"]))         # 서버는 리프 + 중간 CA 를 보낸다
    key_file.write_text(d["private_key"])
    ca_file.write_text(raw("GET", f"{inter}/ca_chain", token=None).text)              # 클라이언트 신뢰 저장소: 루트(+중간)

    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200); self.end_headers(); self.wfile.write(b"hello from vault-issued cert")
        def log_message(self, *a):
            pass

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
    srv = http.server.HTTPServer(("127.0.0.1", port), H)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.load_cert_chain(cert_file, key_file)
    srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
    t = threading.Thread(target=srv.serve_forever, daemon=True); t.start()
    try:
        r = requests.get(f"https://localhost:{port}/", verify=str(ca_file), timeout=5)
        assert r.status_code == 200 and b"vault-issued" in r.content
        # 다른 CA 로는 검증 실패
        with pytest.raises(requests.exceptions.SSLError):
            requests.get(f"https://localhost:{port}/", verify=True, timeout=5)
    finally:
        srv.shutdown()


# ---------------------------------------------------------------- revoke / CRL / tidy

def test_revoke_puts_serial_in_crl(vault, inter):
    d = vault.secrets.pki.generate_certificate("web", "revoke.learn.test", mount_point=inter, extra_params={"ttl": "1h"})["data"]
    crl_before = x509.load_pem_x509_crl(raw("GET", f"{inter}/crl/pem", token=None).text.encode())
    assert len(list(crl_before)) == 0
    r = vault.secrets.pki.revoke_certificate(d["serial_number"], mount_point=inter)["data"]
    assert r["revocation_time"] > 0
    crl = x509.load_pem_x509_crl(raw("GET", f"{inter}/crl/pem", token=None).text.encode())
    serial_int = int(d["serial_number"].replace(":", ""), 16)
    assert crl.get_revoked_certificate_by_serial_number(serial_int) is not None
    assert crl.issuer.rfc4514_string().startswith("CN=Learn Intermediate CA")
    # cert/<serial> 엔 revocation_time 이 찍힌다. 두 번 revoke 는 멱등
    assert vault.secrets.pki.read_certificate(d["serial_number"], mount_point=inter)["data"]["revocation_time"] > 0
    vault.secrets.pki.revoke_certificate(d["serial_number"], mount_point=inter)
    # CRL 은 만료가 있고(기본 72h) rotate 로 강제 갱신
    cfg = vault.secrets.pki.read_crl_configuration(mount_point=inter)["data"]
    assert cfg["expiry"] == "72h" and cfg["disable"] is False
    assert vault.secrets.pki.rotate_crl(mount_point=inter)["data"]["success"] is True


def test_tidy_runs_async_and_reports_status(vault, inter):
    vault.secrets.pki.tidy(mount_point=inter, extra_params={"tidy_cert_store": True, "tidy_revoked_certs": True, "safety_buffer": "1s"})
    st = wait_for(lambda: (lambda d: d if d["state"] in ("Finished", "Error") else None)(raw("GET", f"{inter}/tidy-status").json()["data"]),
                  timeout=30, what="tidy 완료")
    assert st["state"] == "Finished" and st["cert_store_deleted_count"] == 0        # 아직 만료된 인증서가 없다
    assert st["safety_buffer"] == 1


# ---------------------------------------------------------------- issuers

def test_multiple_issuers_and_default(vault, reg, root):
    # 같은 마운트에 두 번째 루트를 만들면 issuer 가 둘. default 는 바꿀 수 있다
    r2 = vault.secrets.pki.generate_root("internal", "Learn Root CA 2", mount_point=root, extra_params={"ttl": "87600h", "issuer_name": "root-2027"})["data"]
    names = {vault.secrets.pki.read_issuer(i, mount_point=root)["data"]["issuer_name"] for i in vault.secrets.pki.list_issuers(mount_point=root)["data"]["keys"]}
    assert names == {"root-2026", "root-2027"}
    assert vault.secrets.pki.read_issuer("default", mount_point=root)["data"]["issuer_name"] == "root-2026"
    # issuer 를 지정해 발급
    vault.secrets.pki.create_or_update_role("any", mount_point=root, extra_params={"allow_any_name": True, "max_ttl": "1h"})
    d = raw("POST", f"{root}/issuer/root-2027/issue/any", json={"common_name": "x.test", "ttl": "30m"}).json()["data"]
    assert pem_cert(d["issuing_ca"]).subject.rfc4514_string() == "CN=Learn Root CA 2"
    # default 교체
    raw("POST", f"{root}/config/issuers", json={"default": "root-2027"}).raise_for_status()
    assert vault.secrets.pki.read_issuer("default", mount_point=root)["data"]["issuer_name"] == "root-2027"
    assert pem_cert(raw("GET", f"{root}/ca/pem", token=None).text).subject.rfc4514_string() == "CN=Learn Root CA 2"
    raw("POST", f"{root}/config/issuers", json={"default": "root-2026"}).raise_for_status()
