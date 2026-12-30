"""08. 교차 realm 신뢰: 공유 krbtgt/OTHER@LEARN 키로 단방향/양방향 신뢰, 캐시에 쌓이는 교차 realm TGT 와 KDC 두 개의 로그, 서비스 realm 결정([domain_realm]/명시/referral 없음), capaths 는 직접 경로 우선, 신뢰 키 불일치 오류."""
import re
import subprocess

import pytest
from gssapi import Credentials, Name, NameType, SecurityContext
from gssapi import RequirementFlag as RF
from gssapi.exceptions import GSSError

from conftest import CONTAINER, KRB5_CONFIG, OTHER_CONTAINER, OTHER_REALM, REALM, USER_PASSWORD, cli, docker_exec, docker_logs, getprinc, kadmin_local, klist

TRUST_PW = "learn-trust-pw-1"


def kl2(query, check=True):
    return kadmin_local(query, container=OTHER_CONTAINER, realm=OTHER_REALM, check=check)


@pytest.fixture(scope="module")
def trust(kdc2):
    """신뢰 프린시펄을 양쪽 KDC 에 만들고 지우는 헬퍼. 교차 realm TGT 의 키는 두 KDC 가 같은 비밀번호로 공유한다."""
    made = []

    def add(name, password=TRUST_PW):
        for run in (kadmin_local, kl2):
            out = run(f"addprinc -pw {password} -e aes256-cts:normal {name}")
            assert "created" in out, out
        made.append(name)

    def reset(name):
        for run in (kadmin_local, kl2):
            run(f"delprinc -force {name}", check=False)
        made.remove(name)
        add(name)

    add.reset = reset
    yield add
    for name in made:
        kadmin_local(f"delprinc -force {name}", check=False)
        kl2(f"delprinc -force {name}", check=False)


@pytest.fixture(scope="module")
def other_keytab(kdc2, tmp_path_factory):
    """OTHER.LOCAL 의 host/kdc2 keytab (entrypoint 가 만든 프린시펄) 을 호스트로."""
    docker_exec(OTHER_CONTAINER, "sh", "-c", f"rm -f /tmp/k.kt && kadmin.local -r {OTHER_REALM} -q 'ktadd -norandkey -k /tmp/k.kt host/kdc2'")
    dst = tmp_path_factory.mktemp("kt") / "kdc2.keytab"
    subprocess.run(["docker", "cp", f"{OTHER_CONTAINER}:/tmp/k.kt", str(dst)], check=True, capture_output=True)
    return str(dst)


def fresh(tmp_path, who, name="cc"):
    cc = f"FILE:{tmp_path / name}"
    cli("kinit", who, env={"KRB5CCNAME": cc}, input=USER_PASSWORD + "\n")
    return cc


def kvno(cc, *args, env=None):
    return cli("kvno", *args, env={"KRB5CCNAME": cc, **(env or {})}, check=False)


def test_without_trust(kdc2, tmp_path):
    # OTHER.LOCAL 의 서비스에 가려면 LEARN KDC 에서 krbtgt/OTHER.LOCAL@LEARN.LOCAL(교차 realm TGT) 을 받아야 하는데 그 프린시펄이 없다
    cc = fresh(tmp_path, "alice")
    p = kvno(cc, f"host/kdc2@{OTHER_REALM}")
    assert p.returncode != 0 and f"Server krbtgt/{OTHER_REALM}@{REALM} not found in Kerberos database" in p.stderr
    # 반대 방향도 마찬가지 (OTHER 의 alice 는 호스트 krb5.conf 의 OTHER.LOCAL realm 설정으로 kdc2 에 kinit 한다)
    occ = fresh(tmp_path, f"alice@{OTHER_REALM}", "occ")
    p = kvno(occ, f"host/kdc@{REALM}")
    assert f"Server krbtgt/{REALM}@{OTHER_REALM} not found in Kerberos database" in p.stderr


def test_one_way_trust(kdc2, trust, other_keytab, tmp_path):
    trust(f"krbtgt/{OTHER_REALM}@{REALM}")  # LEARN 사용자 → OTHER 서비스 (단방향)
    cc = fresh(tmp_path, "alice")
    assert f"host/kdc2@{OTHER_REALM}: kvno = " in kvno(cc, f"host/kdc2@{OTHER_REALM}").stdout
    # 캐시: 자기 realm TGT(I) → 교차 realm TGT(krbtgt/OTHER.LOCAL@LEARN.LOCAL, TGS 로 받아 I 없음) → 서비스 티켓
    out = klist(cc, "-f")
    assert [l.split()[-1] for l in out.splitlines() if "@" in l and "principal" not in l] == [
        f"krbtgt/{REALM}@{REALM}", f"krbtgt/{OTHER_REALM}@{REALM}", f"host/kdc2@{OTHER_REALM}"]
    assert re.search(rf"krbtgt/{OTHER_REALM}@{REALM}\n.*Flags: FRAT", out)
    # 두 KDC 의 로그: LEARN 이 교차 TGT 를, OTHER 가 서비스 티켓을 발급 (클라이언트는 "alice@LEARN.LOCAL" 그대로)
    assert f"alice@{REALM} for krbtgt/{OTHER_REALM}@{REALM}" in docker_logs(CONTAINER, since="30s")
    assert f"alice@{REALM} for host/kdc2@{OTHER_REALM}" in docker_logs(OTHER_CONTAINER, since="30s")
    # OTHER 의 서비스(acceptor) 는 initiator 를 다른 realm 의 사용자로 본다. 권한 부여는 realm 까지 보고 해야 한다
    target = Name(f"host/kdc2@{OTHER_REALM}", NameType.kerberos_principal)
    c = SecurityContext(name=target, creds=Credentials(usage="initiate", store={"ccache": cc}), usage="initiate", flags=RF.mutual_authentication)
    s = SecurityContext(creds=Credentials(usage="accept", name=target, store={"keytab": other_keytab}), usage="accept")
    c.step(s.step(c.step()))
    assert s.complete and str(s.initiator_name) == f"alice@{REALM}"
    # 단방향: 반대 방향은 여전히 안 된다
    occ = fresh(tmp_path, f"alice@{OTHER_REALM}", "occ")
    assert f"Server krbtgt/{REALM}@{OTHER_REALM} not found" in kvno(occ, f"host/kdc@{REALM}").stderr


def test_service_realm_resolution(kdc2, trust, tmp_path):
    cc = fresh(tmp_path, "alice")
    # realm 을 안 쓰면 클라이언트가 [domain_realm] 으로 정한다. 호스트 krb5.conf 엔 .other.local 접미사 매핑만 있고 "kdc2" 는 없다
    assert str(Name("host@kdc2.other.local", NameType.hostbased_service).canonicalize(__import__("gssapi").MechType.kerberos)) == f"host/kdc2.other.local@{OTHER_REALM}"
    # 매핑 없는 호스트: referral realm(빈 realm) 으로 두고 KDC 에 물어보지만, 이 KDC 는 referral 을 주지 않아 기본 realm 에서 찾다 실패한다
    hb = Name("host@kdc2", NameType.hostbased_service)
    assert str(hb.canonicalize(__import__("gssapi").MechType.kerberos)) == "host/kdc2@"
    with pytest.raises(GSSError, match=f"Server host/kdc2@{REALM} not found in Kerberos database"):
        SecurityContext(name=hb, creds=Credentials(usage="initiate", store={"ccache": cc}), usage="initiate").step()
    p = cli("kvno", "-S", "host", "kdc2", env={"KRB5CCNAME": cc, "KRB5_TRACE": "/dev/stderr"}, check=False)
    assert "Server has referral realm; starting with host/kdc2@LEARN.LOCAL" in p.stderr and "referrals on" in p.stderr and p.returncode != 0
    # 클라이언트 [domain_realm] 에 kdc2 = OTHER.LOCAL 을 넣으면 해결된다 (KDC 설정이 아니라 클라이언트 설정)
    conf = tmp_path / "krb5-map.conf"
    conf.write_text(open(KRB5_CONFIG).read().replace("[domain_realm]", f"[domain_realm]\n    kdc2 = {OTHER_REALM}", 1))
    assert f"host/kdc2@{OTHER_REALM}: kvno = " in kvno(cc, "-S", "host", "kdc2", env={"KRB5_CONFIG": str(conf)}).stdout


def test_capaths_direct_path_first(kdc2, trust, tmp_path):
    # [capaths] 에 엉뚱한 중간 realm 을 적어도 MIT 클라이언트는 먼저 자기 KDC 에 krbtgt/OTHER.LOCAL@LEARN.LOCAL 을 직접 요청하고, 있으면 그걸로 끝낸다
    conf = tmp_path / "krb5-capaths.conf"
    conf.write_text(open(KRB5_CONFIG).read().replace("[domain_realm]", f"[capaths]\n    {REALM} = {{\n        {OTHER_REALM} = THIRD.LOCAL\n    }}\n\n[domain_realm]", 1))
    cc = f"FILE:{tmp_path / 'cc'}"
    cli("kinit", "alice", env={"KRB5CCNAME": cc, "KRB5_CONFIG": str(conf)}, input=USER_PASSWORD + "\n")
    p = kvno(cc, f"host/kdc2@{OTHER_REALM}", env={"KRB5_CONFIG": str(conf), "KRB5_TRACE": "/dev/stderr"})
    assert p.returncode == 0 and "THIRD.LOCAL" not in p.stderr
    assert f"krbtgt/{OTHER_REALM}@{REALM}" in cli("klist", env={"KRB5CCNAME": cc, "KRB5_CONFIG": str(conf)}).stdout


def test_trust_key_mismatch(kdc2, trust, tmp_path):
    # 한쪽 KDC 에서만 신뢰 비밀번호를 바꾸면: LEARN 은 교차 TGT 를 발급하지만 OTHER 가 그걸 못 풀어 거절한다
    kl2(f"cpw -pw other-trust-pw krbtgt/{OTHER_REALM}@{REALM}")
    try:
        cc = fresh(tmp_path, "alice")
        p = kvno(cc, f"host/kdc2@{OTHER_REALM}")
        assert p.returncode != 0 and "KDC returned error string: PROCESS_TGS" in p.stderr
        assert f"krbtgt/{OTHER_REALM}@{REALM}" in klist(cc) and f"host/kdc2@{OTHER_REALM}" not in klist(cc)
        # OTHER KDC 로그: 교차 TGT 를 못 풀었으니 클라이언트도 모른다(<unknown client>)
        assert f"PROCESS_TGS: authtime 0,  <unknown client> for host/kdc2@{OTHER_REALM}, No matching key in entry" in docker_logs(OTHER_CONTAINER, since="30s")
    finally:
        kl2(f"cpw -pw {TRUST_PW} krbtgt/{OTHER_REALM}@{REALM}")
    # 비밀번호를 같게 되돌려도 안 된다: cpw 로 kvno 가 1 → 3 이 됐고 옛 키는 지워졌다. LEARN 이 kvno 1 로 암호화한 교차 TGT 를 OTHER 는 못 푼다
    other_keys = getprinc(f"krbtgt/{OTHER_REALM}@{REALM}", container=OTHER_CONTAINER, realm=OTHER_REALM)["keys"]
    assert all(k.startswith("vno 3,") for k in other_keys) and getprinc(f"krbtgt/{OTHER_REALM}@{REALM}")["kvno"] == 1
    assert "PROCESS_TGS" in kvno(fresh(tmp_path, "alice", "cc2"), f"host/kdc2@{OTHER_REALM}").stderr
    # 양쪽을 같은 kvno/키로 다시 맞추면(여기선 삭제 후 재생성) 된다. 신뢰 키 회전은 양쪽을 함께, keepold 로
    trust.reset(f"krbtgt/{OTHER_REALM}@{REALM}")
    assert kvno(fresh(tmp_path, "alice", "cc3"), f"host/kdc2@{OTHER_REALM}").returncode == 0


def test_two_way_trust(kdc2, trust, tmp_path):
    trust(f"krbtgt/{REALM}@{OTHER_REALM}")  # 반대 방향 신뢰 추가 → 양방향
    occ = fresh(tmp_path, f"alice@{OTHER_REALM}", "occ")
    assert f"host/kdc@{REALM}: kvno = " in kvno(occ, f"host/kdc@{REALM}").stdout
    assert [l.split()[-1] for l in klist(occ).splitlines() if "@" in l and "principal" not in l] == [
        f"krbtgt/{OTHER_REALM}@{OTHER_REALM}", f"krbtgt/{REALM}@{OTHER_REALM}", f"host/kdc@{REALM}"]
    # 방향마다 프린시펄이 따로다: krbtgt/<목적지>@<출발지>
    assert "krbtgt/OTHER.LOCAL@LEARN.LOCAL" in kadmin_local("listprincs") and "krbtgt/LEARN.LOCAL@OTHER.LOCAL" in kl2("listprincs")
