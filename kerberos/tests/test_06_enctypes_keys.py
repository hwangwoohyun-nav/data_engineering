"""06. 암호화 타입과 키: 기본 키 목록과 이름, string-to-key 와 salt(normal/norealm/onlyrealm/special), 세션 키 vs 티켓 키 협상, KDC permitted_enctypes, deprecated 타입 경고, 키 회전(keepold/purgekeys) 과 kvno."""
import hashlib
import re
import subprocess

import krb5
import pytest
from gssapi import Credentials, Name, NameType, SecurityContext
from gssapi import RequirementFlag as RF
from gssapi.exceptions import GSSError

from conftest import (CONTAINER, KRB5_CONFIG, REALM, USER_PASSWORD, cli, docker_exec, docker_logs, getprinc, kadmin, kadmin_local, kdc_conf_d, kinit, klist)

AES256, AES128, AES128_SHA256, AES256_SHA384, DES3, RC4 = 18, 17, 19, 20, 16, 23


def keytab_from_kdc(names, tmp_path, label):
    """kadmin.local ktadd -norandkey 로 현재 키를 그대로 꺼낸 keytab 을 호스트로 가져온다 (원격 kadmin 은 extract-keys 권한이 필요)."""
    docker_exec(CONTAINER, "sh", "-c", f"rm -f /tmp/{label}.kt && kadmin.local -q 'ktadd -norandkey -k /tmp/{label}.kt {' '.join(names)}'")
    dst = tmp_path / f"{label}.keytab"
    subprocess.run(["docker", "cp", f"{CONTAINER}:/tmp/{label}.kt", str(dst)], check=True, capture_output=True)
    docker_exec(CONTAINER, "rm", "-f", f"/tmp/{label}.kt")
    return dst


def keytab_keys(ctx, path):
    return {(e.principal.name.decode(), e.key.enctype): e.key.data for e in krb5.kt_resolve(ctx, f"FILE:{path}".encode())}


def dump_salt(name):
    """kdb5_util dump 에서 그 프린시펄의 (마지막 키) salt 바이트를 읽는다. 레코드는 탭 구분, 키 블록 끝이 '<salt type> <salt len> <salt hex> -1;'."""
    docker_exec(CONTAINER, "kdb5_util", "dump", "/tmp/learn-06.dump")
    line = docker_exec(CONTAINER, "grep", "-E", f"^princ.*\t{re.escape(name)}\t", "/tmp/learn-06.dump").stdout.strip()
    docker_exec(CONTAINER, "rm", "-f", "/tmp/learn-06.dump")
    fields = line.split("\t")
    assert fields[-1] == "-1;"
    return int(fields[-4]), bytes.fromhex(fields[-2])


def test_default_keys_and_enctype_names(kdc):
    ctx = krb5.init_context()
    # MIT 기본 supported_enctypes: aes256-cts-hmac-sha1-96 + aes128-cts-hmac-sha1-96 (alice 는 그걸로 만들어졌다)
    assert getprinc("alice")["keys"] == ["vno 1, aes256-cts-hmac-sha1-96", "vno 1, aes128-cts-hmac-sha1-96"]
    assert {e: krb5.enctype_to_name(e) for e in (17, 18, 19, 20, 16, 23, 25, 26)} == {
        17: "aes128-cts-hmac-sha1-96", 18: "aes256-cts-hmac-sha1-96", 19: "aes128-cts-hmac-sha256-128", 20: "aes256-cts-hmac-sha384-192",
        16: "des3-cbc-sha1", 23: "arcfour-hmac", 25: "camellia128-cts-cmac", 26: "camellia256-cts-cmac"}
    # 별칭: aes256-cts = aes256-sha1 = 18, 그리고 패밀리 이름
    assert krb5.string_to_enctype(ctx, "aes256-cts") == krb5.string_to_enctype(ctx, "aes256-sha1") == 18
    assert krb5.string_to_enctype(ctx, "aes256-sha2") == 20 and krb5.string_to_enctype(ctx, "rc4-hmac") == 23
    with pytest.raises(Exception):
        krb5.string_to_enctype(ctx, "aes512-cts")


def test_string_to_key_and_salts(kdc, principal, tmp_path):
    ctx = krb5.init_context()
    pw = USER_PASSWORD.encode()
    normal = principal("salt-normal", password=USER_PASSWORD, opts="-e aes256-cts:normal,aes128-cts:normal")
    norealm = principal("salt-norealm", password=USER_PASSWORD, opts="-e aes256-cts:norealm")
    onlyrealm = principal("salt-onlyrealm", password=USER_PASSWORD, opts="-e aes256-cts:onlyrealm")
    special = principal("salt-special", password=USER_PASSWORD, opts="-e aes256-cts:special")
    assert getprinc(special)["keys"] == ["vno 1, aes256-cts-hmac-sha1-96:special"]  # salt 타입이 normal 이 아니면 getprinc 에 표시
    keys = keytab_keys(ctx, keytab_from_kdc([normal, norealm, onlyrealm, special], tmp_path, "salts"))
    s2k = lambda et, salt: krb5.c_string_to_key(ctx, et, pw, salt).data  # noqa: E731
    # normal salt = REALM + 이름 구성요소 연결 (구분자 없음). 같은 비밀번호라도 realm/이름이 다르면 키가 다르다 → 사용자 이름 변경 = 키 변경
    short = lambda n: n.split("@")[0]  # noqa: E731
    assert keys[(normal, AES256)] == s2k(AES256, f"{REALM}{short(normal)}".encode())
    assert keys[(normal, AES128)] == s2k(AES128, f"{REALM}{short(normal)}".encode()) and len(keys[(normal, AES128)]) == 16
    assert keys[(norealm, AES256)] == s2k(AES256, short(norealm).encode())
    assert keys[(onlyrealm, AES256)] == s2k(AES256, REALM.encode())
    assert len({keys[(n, AES256)] for n in (normal, norealm, onlyrealm)}) == 3  # 같은 비밀번호, salt 만 달라도 전부 다른 키
    # special = 무작위 salt. DB 에 저장되고(dump 로 보인다) KDC 가 ETYPE-INFO2 로 클라이언트에 알려준다
    salt_type, salt = dump_salt(special)
    assert salt_type == 4 and len(salt) == 16 and keys[(special, AES256)] == s2k(AES256, salt)
    assert dump_salt(norealm) == (2, short(norealm).encode())
    trace = cli("kinit", short(special), env={"KRB5CCNAME": f"FILE:{tmp_path / 'cc'}", "KRB5_TRACE": "/dev/stderr"}, input=USER_PASSWORD + "\n").stderr
    assert f'Selected etype info: etype aes256-cts, salt "{salt.decode()}", params ""' in trace
    # string-to-key 는 PBKDF2(4096회) 결과를 그대로 쓰지 않고 DK(…, "kerberos") 로 한 번 더 파생한다
    assert hashlib.pbkdf2_hmac("sha1", pw, f"{REALM}{short(normal)}".encode(), 4096, 32) != keys[(normal, AES256)]
    # 비밀번호가 바뀌면 kvno 가 오르고 키가 바뀐다. 같은 비밀번호로 되돌리면 키도 같아진다 (결정적)
    kadmin(f"cpw -pw other-pw-1 {normal}")
    kadmin(f"cpw -pw {USER_PASSWORD} {normal}")
    assert getprinc(normal)["kvno"] == 3
    assert keytab_keys(ctx, keytab_from_kdc([normal], tmp_path, "again"))[(normal, AES256)] == keys[(normal, AES256)]


def test_session_key_vs_ticket_key(kdc, principal, tmp_path):
    cc = f"FILE:{tmp_path / 'cc'}"
    # 클라이언트가 etype 목록을 aes128 로 좁히면 세션 키는 aes128, TGT 자체는 krbtgt 의 (첫) 키인 aes256 으로 암호화된다
    kinit(f"alice@{REALM}", USER_PASSWORD, cc, etypes=["aes128-cts-hmac-sha1-96"])
    assert "Etype (skey, tkt): aes128-cts-hmac-sha1-96, aes256-cts-hmac-sha1-96" in klist(cc, "-e")
    # 서비스 키가 sha384 뿐이면 서비스 티켓은 그 키로, 세션 키는 클라이언트 선호(aes256-sha1) 로
    svc = principal("svc20/localhost", randkey=True, opts="-e aes256-cts-hmac-sha384-192:normal")
    kinit(f"alice@{REALM}", USER_PASSWORD, cc)
    cli("kvno", svc, env={"KRB5CCNAME": cc})
    tkt = [l for l in klist(cc, "-e").splitlines() if "Etype" in l]
    assert "Etype (skey, tkt): aes256-cts-hmac-sha1-96, aes256-cts-hmac-sha384-192" in tkt[-1]
    # 클라이언트 permitted_enctypes 가 aes128 뿐인데 프린시펄 키가 aes256 뿐이면 AS 단계에서 실패 (암호화 타임스탬프를 만들 키가 없다)
    only256 = principal("only256", password=USER_PASSWORD, opts="-e aes256-cts:normal")
    conf = tmp_path / "krb5-aes128.conf"
    conf.write_text(open(KRB5_CONFIG).read().replace("[libdefaults]", "[libdefaults]\n    permitted_enctypes = aes128-cts-hmac-sha1-96", 1))
    p = cli("kinit", only256, env={"KRB5CCNAME": cc, "KRB5_CONFIG": str(conf)}, input=USER_PASSWORD + "\n", check=False)
    assert p.returncode != 0 and "Generic preauthentication failure" in p.stderr
    p = cli("kinit", "alice", env={"KRB5CCNAME": cc, "KRB5_CONFIG": str(conf)}, input=USER_PASSWORD + "\n")
    assert "Etype (skey, tkt): aes128-cts-hmac-sha1-96, aes256-cts-hmac-sha1-96" in cli("klist", "-e", env={"KRB5CCNAME": cc, "KRB5_CONFIG": str(conf)}).stdout


def test_kdc_permitted_enctypes(kdc, principal, tmp_path):
    cc = f"FILE:{tmp_path / 'cc'}"
    only256 = principal("only256", password=USER_PASSWORD, opts="-e aes256-cts:normal")
    svc = principal("svc20/localhost", randkey=True, opts="-e aes256-cts-hmac-sha384-192:normal")
    # KDC 쪽 permitted_enctypes 는 발급 가능한 타입을 제한한다. krbtgt 에 aes128 키가 있으니 TGT 도 aes128 로 바뀐다
    with kdc_conf_d("learn-06", "[libdefaults]\n    permitted_enctypes = aes128-cts-hmac-sha1-96\n"):
        kinit(f"alice@{REALM}", USER_PASSWORD, cc)
        assert "Etype (skey, tkt): aes128-cts-hmac-sha1-96, aes128-cts-hmac-sha1-96" in klist(cc, "-e")
        p = cli("kinit", only256, env={"KRB5CCNAME": f"FILE:{tmp_path / 'cc2'}"}, input=USER_PASSWORD + "\n", check=False)
        assert "Generic preauthentication failure" in p.stderr
        p = cli("kvno", svc, env={"KRB5CCNAME": cc}, check=False)
        assert "KDC has no support for encryption type" in p.stderr  # 서비스 키(sha384) 로는 발급 불가
    kinit(f"alice@{REALM}", USER_PASSWORD, cc)
    assert "Etype (skey, tkt): aes256-cts-hmac-sha1-96, aes256-cts-hmac-sha1-96" in klist(cc, "-e")


def test_deprecated_enctypes(kdc, principal, tmp_path):
    des3 = principal("des3", password=USER_PASSWORD, opts="-e des3-cbc-sha1:normal")
    rc4 = principal("rc4", password=USER_PASSWORD, opts="-e arcfour-hmac:normal")
    assert getprinc(rc4)["keys"] == ["vno 1, DEPRECATED:arcfour-hmac"]
    # 1.21 KDC 는 아직 받아 주지만(allow_des3/allow_rc4 기본 true), 장기 키만 옛 타입이고 TGT/세션 키는 aes256 이다
    for name in (des3, rc4):
        cc = f"FILE:{tmp_path / name.split('@')[0]}"
        p = cli("kinit", name, env={"KRB5CCNAME": cc}, input=USER_PASSWORD + "\n")
        assert "Etype (skey, tkt): aes256-cts-hmac-sha1-96, aes256-cts-hmac-sha1-96" in klist(cc, "-e")
        if name == des3:
            assert "Warning: encryption type des3-cbc-sha1 used for authentication is weak and will be disabled" in p.stdout  # 1.19 클라이언트 (stdout 에 찍는다)
    # 1.21 클라이언트(컨테이너) 는 둘 다 deprecated 경고
    for name, et in ((des3, "des3-cbc-sha1"), (rc4, "arcfour-hmac")):
        p = docker_exec(CONTAINER, "sh", "-c", f"echo {USER_PASSWORD} | KRB5CCNAME=MEMORY:x kinit {name}")
        assert f"Warning: encryption type {et} used for authentication is deprecated and will be disabled" in p.stdout + p.stderr
    # KDC 로그의 요청 etype 목록에도 DEPRECATED 표시가 붙는다
    assert re.search(r"AS_REQ \(\d+ etypes \{.*DEPRECATED:des3-cbc-sha1\(16\), DEPRECATED:arcfour-hmac\(23\)", docker_logs(CONTAINER, since="30s"))


def test_key_rotation_keepold_purgekeys(kdc, principal, tmp_path):
    svc = principal("rot/localhost", randkey=True)
    target = Name(svc, NameType.kerberos_principal)
    kt1 = tmp_path / "kt1"
    kadmin(f"ktadd -k {kt1} {svc}")  # ktadd 는 키를 새로 뽑으며 kvno 2
    assert getprinc(svc)["kvno"] == 2

    def accept(keytab, ccache):
        c = SecurityContext(name=target, creds=Credentials(usage="initiate", store={"ccache": ccache}), usage="initiate", flags=RF.mutual_authentication)
        s = SecurityContext(creds=Credentials(usage="accept", name=target, store={"keytab": str(keytab)}), usage="accept")
        c.step(s.step(c.step()))
        return s.complete

    cc1 = f"FILE:{tmp_path / 'cc1'}"
    kinit(f"alice@{REALM}", USER_PASSWORD, cc1)
    assert accept(kt1, cc1) and f"{svc}" in klist(cc1)  # cc1 에 kvno 2 서비스 티켓
    # 키 회전 (-keepold): kvno 3 이 생기고 kvno 2 도 남는다
    kadmin(f"cpw -randkey -keepold {svc}")
    assert getprinc(svc)["kvno"] == 3 and len(getprinc(svc)["keys"]) == 4
    # 이미 발급된 kvno 2 티켓은 옛 keytab 으로 계속 열린다 (AP 교환에 KDC 는 관여하지 않는다)
    assert accept(kt1, cc1)
    # 새 티켓(kvno 3) 은 옛 keytab 으로 못 연다
    cc2 = f"FILE:{tmp_path / 'cc2'}"
    kinit(f"alice@{REALM}", USER_PASSWORD, cc2)
    with pytest.raises(GSSError, match=rf"{re.escape(svc)} kvno 3 (not found in keytab; keytab is likely out of date|in keytab)"):
        accept(kt1, cc2)
    # 새 keytab 은 (keepold 덕에) kvno 2, 3 둘 다 담겨 옛/새 티켓을 다 연다 → 무중단 회전 순서: keepold 회전 → 새 keytab 배포 → 옛 티켓 만료 뒤 purgekeys
    kt2 = keytab_from_kdc([svc], tmp_path, "rot")
    ctx = krb5.init_context()
    assert sorted({e.kvno for e in krb5.kt_resolve(ctx, f"FILE:{kt2}".encode())}) == [2, 3]
    assert accept(kt2, cc1) and accept(kt2, cc2)
    kadmin(f"purgekeys -keepkvno 3 {svc}")
    assert len(getprinc(svc)["keys"]) == 2
    assert accept(kt2, cc1)  # KDC 에서 옛 키를 지워도 이미 나간 티켓 + keytab 의 옛 키로는 여전히 열린다
