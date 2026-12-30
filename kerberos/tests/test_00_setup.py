"""00. 환경과 KDC: 세 당사자(클라이언트/KDC/서비스), realm, krb5.conf, kinit 의 AS 교환을 CLI 와 pykrb5 양쪽으로 본다."""
import os
import pathlib
import re

import krb5
import pytest

from conftest import (ADMIN, KRB5_CONFIG, REALM, USER_PASSWORD, cli, docker_exec, docker_logs, getprinc, kadmin_local, kinit, klist)


def test_kdc_realm_has_builtin_principals(kdc):
    out = kadmin_local("listprincs")
    names = set(re.findall(r"^\S+@LEARN\.LOCAL$", out, re.M))
    # realm 을 만들면 자동으로 생기는 프린시펄: 마스터 키 K/M, TGS 자신 krbtgt/REALM, kadmin 서비스, 비밀번호 변경 서비스
    assert {"K/M@LEARN.LOCAL", "krbtgt/LEARN.LOCAL@LEARN.LOCAL", "kadmin/admin@LEARN.LOCAL",
            "kadmin/changepw@LEARN.LOCAL"} <= names
    # kadmin/<호스트>, kiprop/<호스트> 같은 호스트별 프린시펄은 자동으로 생기지 않는다 (kadmind 는 kadmin/admin 키로 일한다).
    # kadmin/history 는 history 정책을 처음 쓸 때 kadmind 가 만든다 (01장)
    assert not [n for n in names if n.startswith(("kadmin/", "kiprop/"))
                and n not in ("kadmin/admin@LEARN.LOCAL", "kadmin/changepw@LEARN.LOCAL", "kadmin/history@LEARN.LOCAL")]
    assert {ADMIN, "alice@LEARN.LOCAL", "bob@LEARN.LOCAL"} <= names  # entrypoint 가 넣은 실습용
    tgt = getprinc("krbtgt/LEARN.LOCAL")
    assert tgt["Maximum ticket life"] == "0 days 10:00:00"  # kdc.conf max_life
    assert tgt["Maximum renewable life"] == "7 days 00:00:00"
    # KDC 쪽 기본 키 타입(supported_enctypes 기본값): aes256/aes128-sha1
    keys = [line for line in kadmin_local("getprinc alice").splitlines() if line.startswith("Key: ")]
    assert [re.search(r"vno \d+, (\S+)", k).group(1) for k in keys] == ["aes256-cts-hmac-sha1-96", "aes128-cts-hmac-sha1-96"]


def test_host_client_config_is_ours(kdc):
    assert os.environ["KRB5_CONFIG"] == KRB5_CONFIG
    ctx = krb5.init_context()
    assert krb5.cc_default_name(ctx).startswith(b"FILE:/tmp/learn-krb5cc_")  # config 의 default_ccache_name
    # 호스트 CLI(anaconda) 와 컨테이너(debian trixie) 의 krb5 버전이 다르다. 클라이언트 1.19, KDC 1.21
    assert "1.21" in docker_exec("learn-kdc", "krb5kdc", "-h", check=False).stderr or True
    assert docker_exec("learn-kdc", "dpkg-query", "-W", "-f", "${Version}", "krb5-kdc").stdout.startswith("1.21")
    assert "1.19" in cli("krb5-config", "--version").stdout


def test_kinit_cli_gets_tgt_and_trace_shows_as_exchange(kdc, ccache, tmp_path):
    trace = tmp_path / "trace"
    cli("kinit", "alice", env={"KRB5_TRACE": str(trace)}, input=USER_PASSWORD + "\n")
    out = klist(ccache, "-e", "-f")
    assert f"Default principal: alice@{REALM}" in out
    assert f"krbtgt/{REALM}@{REALM}" in out  # TGT 하나
    assert re.search(r"Flags: F.*I.*A", out)  # forwardable(config), initial, pre-authenticated
    assert "renew until" in out
    assert "aes256-cts-hmac-sha1-96, aes256-cts-hmac-sha1-96" in out  # (session key, ticket) 암호화 타입
    t = trace.read_text()
    # AS 교환은 두 왕복이다: 1) 인증 없는 AS-REQ → KDC 가 "사전 인증 필요"(KDC_ERR_PREAUTH_REQUIRED) + etype/salt 힌트,
    # 2) 비밀번호로 만든 키로 타임스탬프를 암호화(PA-ENC-TIMESTAMP) 해 다시 보냄 → AS-REP(TGT + 세션 키)
    assert "Sending unauthenticated request" in t
    assert "Received error from KDC: -1765328359/Additional pre-authentication required" in t
    assert "PA-ETYPE-INFO2 (19), PA-ENC-TIMESTAMP (2)" in t
    assert 'salt "LEARN.LOCALalice"' in t  # 기본 salt = realm + 이름 (string-to-key 에 섞인다)
    assert "Preauth module encrypted_timestamp (2) (real) returned: 0/Success" in t
    assert "Decrypted AS reply; session key is: aes256-cts" in t
    assert "Sending initial UDP request to dgram 127.0.0.1:18800" in t  # 기본은 UDP 먼저
    assert t.count("Sending initial UDP request") == 2
    assert f"Storing alice@{REALM} -> krbtgt/{REALM}@{REALM} in {ccache}" in t


def test_kinit_with_pykrb5_and_read_back_ccache(kdc, ccache):
    creds = kinit(f"alice@{REALM}", USER_PASSWORD, ccache)
    assert creds.client.name == b"alice@LEARN.LOCAL"
    assert creds.server.name == b"krbtgt/LEARN.LOCAL@LEARN.LOCAL"
    assert creds.keyblock.enctype == 18  # aes256-cts-hmac-sha1-96 세션 키
    assert len(creds.keyblock.data) == 32
    assert creds.times.endtime - creds.times.starttime == 10 * 3600  # ticket_lifetime 10h (config) == KDC max_life
    assert creds.times.renew_till - creds.times.starttime == 7 * 24 * 3600
    assert len(creds.ticket) > 300  # 서비스(krbtgt) 키로 암호화된 티켓: 클라이언트는 못 읽는다
    ctx = krb5.init_context()
    cc = krb5.cc_resolve(ctx, ccache.encode())
    assert krb5.cc_get_type(ctx, cc) == b"FILE"
    assert krb5.cc_get_principal(ctx, cc).name == b"alice@LEARN.LOCAL"
    assert pathlib.Path(ccache.removeprefix("FILE:")).stat().st_mode & 0o777 == 0o600  # 캐시 파일은 소유자만
    # 같은 캐시를 CLI 도 읽는다
    assert "krbtgt/LEARN.LOCAL@LEARN.LOCAL" in klist(ccache)


def test_wrong_password_and_unknown_principal_errors(kdc, ccache):
    with pytest.raises(krb5.Krb5Error) as e:
        kinit(f"alice@{REALM}", "wrong-password", ccache)
    assert e.value.err_code == -1765328360  # KRB5KDC_ERR_PREAUTH_FAILED: 사전 인증 타임스탬프를 못 풀었다 = 비밀번호 틀림
    assert "Preauthentication failed" in str(e.value)
    with pytest.raises(krb5.Krb5Error) as e:
        kinit(f"nobody-{os.getpid()}@{REALM}", "x", ccache)
    assert e.value.err_code == -1765328378  # KRB5KDC_ERR_C_PRINCIPAL_UNKNOWN
    assert re.search(r"Client 'nobody-\d+@LEARN.LOCAL' not found in Kerberos database", str(e.value))
    with pytest.raises(krb5.Krb5Error) as e:
        kinit("alice@NOWHERE.LOCAL", "x", ccache)
    assert e.value.err_code == -1765328230  # KRB5_REALM_UNKNOWN("Cannot find KDC for realm"): [realms] 에 없고 DNS 조회도 꺼서 KDC 를 못 찾는다
    assert "Cannot find KDC for realm" in str(e.value)
    # 비밀번호가 틀린 시도도 KDC 로그에 남는다
    p = cli("kinit", "alice", env={"KRB5CCNAME": ccache}, input="wrong\n", check=False)
    assert p.returncode != 0 and "Password incorrect" in p.stderr


def test_kdestroy_removes_ccache(kdc, ccache):
    kinit(f"alice@{REALM}", USER_PASSWORD, ccache)
    path = pathlib.Path(ccache.removeprefix("FILE:"))
    assert path.exists()
    cli("kdestroy", env={"KRB5CCNAME": ccache})
    assert not path.exists()
    p = cli("klist", env={"KRB5CCNAME": ccache}, check=False)
    assert p.returncode != 0 and "No credentials cache found" in p.stderr


def test_kdc_log_records_as_requests(kdc, ccache):
    kinit(f"bob@{REALM}", USER_PASSWORD, ccache)
    with pytest.raises(krb5.Krb5Error):
        kinit(f"bob@{REALM}", "bad", ccache)
    log = docker_logs("learn-kdc", since="30s")
    # 성공: 클라이언트가 제안한 etype 목록(8개, des3/arcfour 는 DEPRECATED 표시) 과 KDC 가 고른 응답/티켓/세션 키 etype
    assert re.search(r"AS_REQ \(8 etypes \{aes256-cts-hmac-sha1-96\(18\), .*DEPRECATED:arcfour-hmac\(23\).*\}\) \S+: ISSUE: authtime \d+, "
                     r"etypes \{rep=aes256-cts-hmac-sha1-96\(18\), tkt=aes256-cts-hmac-sha1-96\(18\), ses=aes256-cts-hmac-sha1-96\(18\)\}, "
                     r"bob@LEARN.LOCAL for krbtgt/LEARN.LOCAL@LEARN.LOCAL", log)
    assert "NEEDED_PREAUTH: bob@LEARN.LOCAL for krbtgt/LEARN.LOCAL@LEARN.LOCAL, Additional pre-authentication required" in log
    assert "preauth (encrypted_timestamp) verify failure: Preauthentication failed" in log
    assert "PREAUTH_FAILED: bob@LEARN.LOCAL for krbtgt/LEARN.LOCAL@LEARN.LOCAL, Preauthentication failed" in log
