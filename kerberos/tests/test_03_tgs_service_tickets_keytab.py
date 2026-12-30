"""03. TGS 교환, 서비스 티켓, keytab: ktadd/kvno, kinit -kt, kvno 로 본 TGS 교환과 캐시 재사용, 키 회전과 kvno 불일치, 이름 정규화, ktutil."""
import re
import time

import krb5
import pytest

from conftest import (CONTAINER, REALM, USER_PASSWORD, cli, docker_logs, kadmin, kadmin_local, kinit, klist, klist_entries)


@pytest.fixture(scope="module")
def svc(principal):
    return principal("svc/localhost", randkey=True)


def test_ktadd_randomizes_key_and_writes_keytab(kdc, svc, tmp_path):
    assert re.findall(r"^Key: vno (\d+)", kadmin_local(f"getprinc {svc}"), re.M) == ["1", "1"]
    kt = tmp_path / "svc.keytab"
    out = kadmin(f"ktadd -k {kt} {svc}")
    # ktadd 는 "키를 새로 뽑고(randkey) 그 키를 keytab 에 쓴다". 그래서 kvno 가 2 가 되고 KDC 의 키도 바뀐다
    assert out.count("added to keytab") == 2 and f"with kvno 2, encryption type aes256-cts-hmac-sha1-96 added" in out
    assert re.findall(r"^Key: vno (\d+)", kadmin_local(f"getprinc {svc}"), re.M) == ["2", "2"]
    out = cli("klist", "-k", "-t", "-e", str(kt)).stdout
    assert out.count(f"   2 {time.strftime('%m/%d/%y')}") == 2 and out.count(f"{svc} (aes") == 2  # kvno, 시각(LANG=C), 프린시펄, etype
    ctx = krb5.init_context()
    entries = [(e.principal.name.decode(), e.kvno, e.key.enctype, len(e.key.data)) for e in krb5.kt_resolve(ctx, f"FILE:{kt}".encode())]
    assert entries == [(svc, 2, 18, 32), (svc, 2, 17, 16)]  # aes256(18) 32 바이트, aes128(17) 16 바이트
    assert (kt.stat().st_mode & 0o777) == 0o600
    # -norandkey(키를 그대로 내보내기) 는 extract(e) 권한이 필요하다. admin/admin 의 '*' 에는 e 가 없다; kadmin.local 은 된다
    out = kadmin(f"ktadd -norandkey -k /tmp/x.keytab {svc}", check=False)
    assert "Operation requires ``extract-keys'' privilege" in out
    out = kadmin_local(f"ktadd -norandkey -k /tmp/learn-norand.keytab {svc}")
    assert "with kvno 2" in out and re.findall(r"^Key: vno (\d+)", kadmin_local(f"getprinc {svc}"), re.M) == ["2", "2"]
    kadmin_local("ktremove -k /tmp/learn-norand.keytab -q " + svc + " all", check=False)
    # 기본 keytab 이름과 KRB5_KTNAME
    assert krb5.kt_default_name(ctx).endswith(b"krb5.keytab")


def test_kinit_with_keytab(kdc, svc, tmp_path, ccache):
    kt = tmp_path / "svc.keytab"
    kadmin(f"ktadd -k {kt} {svc}")
    cli("kinit", "-kt", str(kt), svc, env={"KRB5CCNAME": ccache})
    assert f"Default principal: {svc}" in klist(ccache)
    ctx = krb5.init_context()
    opt = krb5.get_init_creds_opt_alloc(ctx)
    creds = krb5.get_init_creds_keytab(ctx, krb5.parse_name_flags(ctx, svc.encode()), opt, krb5.kt_resolve(ctx, f"FILE:{kt}".encode()))
    assert creds.client.name == svc.encode() and creds.server.name == b"krbtgt/LEARN.LOCAL@LEARN.LOCAL"
    # keytab 의 키가 KDC 와 다르면(옛 kvno) preauth 실패
    kadmin(f"cpw -randkey {svc}")
    p = cli("kinit", "-kt", str(kt), svc, env={"KRB5CCNAME": ccache}, check=False)
    assert p.returncode != 0 and "Preauthentication failed" in p.stderr


def test_tgs_exchange_and_ticket_reuse_from_cache(kdc, svc, ccache, tmp_path):
    kinit(f"alice@{REALM}", USER_PASSWORD, ccache)
    trace = tmp_path / "trace"
    p = cli("kvno", svc, env={"KRB5CCNAME": ccache, "KRB5_TRACE": str(trace)})
    cur = re.search(r"vno (\d+)", kadmin_local(f"getprinc {svc}")).group(1)
    assert p.stdout.strip() == f"{svc}: kvno = {cur}"  # 티켓에 실린 서비스 키 버전
    t = trace.read_text()
    # TGS-REQ: 캐시에 서비스 티켓이 없으니 TGT 로 KDC 에 요청. 요청은 TGT 세션 키로 인증(subkey 생성), 응답은 새 세션 키 + 서비스 키로 암호화된 티켓
    assert f"Retrieving alice@{REALM} -> {svc} from {ccache} with result: -1765328243/Matching credential not found" in t
    assert "Generated subkey for TGS request" in t and "etypes requested in TGS request: aes256-cts, aes128-cts, aes256-sha2" in t
    assert t.count("Sending initial UDP request") == 1
    assert f"TGS reply is for alice@{REALM} -> {svc} with session key aes256-cts" in t
    assert f"Storing alice@{REALM} -> {svc} in {ccache}" in t
    assert re.search(rf"TGS_REQ \(8 etypes .*\) \S+: ISSUE: authtime \d+, etypes \{{rep=aes256-cts-hmac-sha1-96\(18\), tkt=aes256-cts-hmac-sha1-96\(18\), "
                     rf"ses=aes256-cts-hmac-sha1-96\(18\)\}}, alice@{REALM} for {re.escape(svc)}", docker_logs(CONTAINER, since="10s"))
    entries = klist_entries(ccache, "-f")
    assert [e[2] for e in entries] == [f"krbtgt/{REALM}@{REALM}", svc]
    tgt, st = entries
    assert st[1] == tgt[1]  # 서비스 티켓 수명은 TGT 만료를 넘지 못한다
    assert re.search(r"Flags: F.*R.*A", st[3])  # TGT 의 forwardable/renewable 이 서비스 티켓에도 이어지고 preauth(A) 표시
    assert "Etype (skey, tkt): aes256-cts-hmac-sha1-96, aes256-cts-hmac-sha1-96" in klist_entries(ccache, "-e")[1][3]
    # 두 번째 kvno: KDC 에 가지 않고 캐시의 티켓을 쓴다 (티켓은 만료까지 재사용된다)
    trace2 = tmp_path / "trace2"
    cli("kvno", svc, env={"KRB5CCNAME": ccache, "KRB5_TRACE": str(trace2)})
    t2 = trace2.read_text()
    assert "Sending" not in t2 and f"Retrieving alice@{REALM} -> {svc} from {ccache} with result: 0/Success" in t2
    # 없는 서비스: KDC 가 S_PRINCIPAL_UNKNOWN
    p = cli("kvno", "nosuch/localhost", env={"KRB5CCNAME": ccache}, check=False)
    assert p.returncode != 0 and "Server nosuch/localhost@LEARN.LOCAL not found in Kerberos database" in p.stderr
    assert "LOOKING_UP_SERVER: authtime 0,  alice@LEARN.LOCAL for nosuch/localhost@LEARN.LOCAL, Server not found" in docker_logs(CONTAINER, since="10s")


def test_service_decrypts_ticket_with_keytab_and_key_rotation_breaks_old_tickets(kdc, svc, ccache, tmp_path):
    kt = tmp_path / "svc.keytab"
    kadmin(f"ktadd -k {kt} {svc}")
    cur = int(re.search(r"vno (\d+)", kadmin_local(f"getprinc {svc}")).group(1))
    kinit(f"alice@{REALM}", USER_PASSWORD, ccache)
    # kvno -k keytab: 받은 티켓을 keytab 의 서비스 키로 복호화해 본다 = 서비스가 하는 검증 (KDC 에 묻지 않는다)
    p = cli("kvno", "-k", str(kt), svc, env={"KRB5CCNAME": ccache})
    assert p.stdout.strip() == f"{svc}: kvno = {cur}, keytab entry valid"
    # 키 회전: ktadd 를 다시 하면 keytab 에 새 kvno 항목이 "추가" 된다 (옛 항목은 남는다). 캐시의 옛 티켓도 여전히 풀린다
    old_kt = tmp_path / "old.keytab"
    old_kt.write_bytes(kt.read_bytes())
    kadmin(f"ktadd -k {kt} {svc}")
    assert cli("klist", "-k", str(kt)).stdout.count(svc) == 4
    assert f"kvno = {cur}, keytab entry valid" in cli("kvno", "-k", str(kt), svc, env={"KRB5CCNAME": ccache}).stdout
    # k5srvutil delold 로 옛 kvno 를 지우면 캐시에 남은 옛 티켓은 더 못 푼다 → 클라이언트는 kdestroy 뒤 새 티켓을 받아야 한다
    cli("k5srvutil", "delold", "-f", str(kt))
    assert cli("klist", "-k", str(kt)).stdout.count(svc) == 2
    p = cli("kvno", "-k", str(kt), svc, env={"KRB5CCNAME": ccache}, check=False)
    assert p.returncode != 0 and f"kvno = {cur}, keytab entry invalid" in p.stderr and "while decrypting ticket" in p.stderr
    cli("kdestroy", env={"KRB5CCNAME": ccache})
    kinit(f"alice@{REALM}", USER_PASSWORD, ccache)
    assert f"kvno = {cur + 1}, keytab entry valid" in cli("kvno", "-k", str(kt), svc, env={"KRB5CCNAME": ccache}).stdout
    # 서비스가 옛 keytab(회전 전) 을 그대로 쓰면 새 티켓을 못 푼다 = "keytab 을 다시 받지 않은 서버" 장애
    p = cli("kvno", "-k", str(old_kt), svc, env={"KRB5CCNAME": ccache}, check=False)
    assert p.returncode != 0 and f"kvno = {cur + 1}, keytab entry invalid" in p.stderr


def test_service_name_is_case_sensitive_and_sname_canonicalizes(kdc, ccache):
    kinit(f"alice@{REALM}", USER_PASSWORD, ccache)
    assert cli("kvno", "host/kdc", env={"KRB5CCNAME": ccache}).stdout.startswith("host/kdc@LEARN.LOCAL: kvno = ")
    for bad in ("HOST/kdc", "host/KDC"):
        p = cli("kvno", bad, env={"KRB5CCNAME": ccache}, check=False)
        assert p.returncode != 0 and f"Server {bad}@LEARN.LOCAL not found in Kerberos database" in p.stderr
    # -S 서비스 호스트: 호스트 기반 이름을 만들 때 호스트명을 소문자로 바꾼다 (dns_canonicalize_hostname = false 라 DNS 는 안 본다). realm 은 KDC 가 채운다
    p = cli("kvno", "-S", "host", "KDC", env={"KRB5CCNAME": ccache})
    assert p.stdout.startswith("host/kdc@: kvno = ")
    assert "host/kdc@LEARN.LOCAL" in klist(ccache)


def test_ticket_etype_follows_service_key_and_lifetime_follows_service_maxlife(kdc, principal, ccache):
    svc128 = principal("svc128/localhost", randkey=True, opts="-e aes128-cts-hmac-sha1-96:normal -maxlife 5m")
    kinit(f"alice@{REALM}", USER_PASSWORD, ccache)
    cli("kvno", svc128, env={"KRB5CCNAME": ccache})
    entries = {e[2]: e for e in klist_entries(ccache, "-e")}
    # 티켓은 서비스 키로 암호화되니 서비스 키 etype(aes128) 을 따르고, 세션 키는 클라이언트 목록에서 KDC 가 고른 aes256
    assert "Etype (skey, tkt): aes256-cts-hmac-sha1-96, aes128-cts-hmac-sha1-96" in entries[svc128][3]
    assert entries[svc128][1] - entries[svc128][0] == 300  # 서비스의 maxlife 5m
    assert re.search(rf"TGS_REQ .* ISSUE: .*etypes \{{rep=aes256-cts-hmac-sha1-96\(18\), tkt=aes128-cts-hmac-sha1-96\(17\), ses=aes256-cts-hmac-sha1-96\(18\)\}}, alice@LEARN.LOCAL for {re.escape(svc128)}",
                     docker_logs(CONTAINER, since="10s"))


def test_ktutil_builds_user_keytab_from_password(kdc, tmp_path, ccache):
    kt = tmp_path / "alice.keytab"
    # ktutil addent -password: 비밀번호 + salt(기본 REALM+이름) 로 string-to-key 한 키를 keytab 에 넣는다. kvno 는 KDC 의 현재 값과 맞춰야 한다
    kvno_now = re.search(r"vno (\d+)", kadmin_local("getprinc alice")).group(1)
    cli("ktutil", input=f"addent -password -p alice -k {kvno_now} -e aes256-cts-hmac-sha1-96\n{USER_PASSWORD}\nwkt {kt}\nquit\n")
    assert f"{kvno_now} alice@LEARN.LOCAL (aes256-cts-hmac-sha1-96)" in cli("klist", "-k", "-e", str(kt)).stdout
    cli("kinit", "-kt", str(kt), "alice", env={"KRB5CCNAME": ccache})
    assert "Default principal: alice@LEARN.LOCAL" in klist(ccache)
    # 같은 키를 pykrb5 로 재현: c_string_to_key(etype 18, 비밀번호, salt)
    ctx = krb5.init_context()
    entry = krb5.kt_get_entry(ctx, krb5.kt_resolve(ctx, f"FILE:{kt}".encode()), krb5.parse_name_flags(ctx, b"alice"))
    key = krb5.c_string_to_key(ctx, 18, USER_PASSWORD.encode(), b"LEARN.LOCALalice")
    assert entry.key.data == key.data and entry.kvno == int(kvno_now)
    # pykrb5 로 keytab 항목 추가(kt_add_entry) 도 같다
    kt2 = krb5.kt_resolve(ctx, f"FILE:{tmp_path / 'alice2.keytab'}".encode())
    krb5.kt_add_entry(ctx, kt2, krb5.parse_name_flags(ctx, b"alice"), int(kvno_now), 0, key)
    opt = krb5.get_init_creds_opt_alloc(ctx)
    creds = krb5.get_init_creds_keytab(ctx, krb5.parse_name_flags(ctx, b"alice"), opt, kt2)
    assert creds.client.name == b"alice@LEARN.LOCAL"
