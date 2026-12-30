"""02. AS 교환, 사전 인증, 자격 증명 캐시: preauth 유무, SPAKE/FAST, 수명·갱신·만료·postdated, ccache 타입, 시계 skew."""
import pathlib
import re
import time

import krb5
import pytest

from conftest import (CONTAINER, REALM, USER_PASSWORD, cli, docker_exec, docker_logs, kadmin, kdc_conf_d, kinit, klist)

SERVICE = f"host/kdc@{REALM}"  # entrypoint 가 만든 서비스 프린시펄. TGS 교환 상대로 쓴다 (`kvno`)


def trace_of(tmp_path, name, *args, **kw):
    trace = tmp_path / f"trace-{name}"
    kw.setdefault("env", {})["KRB5_TRACE"] = str(trace)
    p = cli(*args, **kw)
    return p, trace.read_text()


def test_without_preauth_as_is_one_roundtrip_and_reply_is_offline_attackable(kdc, principal, ccache, tmp_path):
    user = principal("np", opts="-requires_preauth")  # REQUIRES_PRE_AUTH 끄기
    p, t = trace_of(tmp_path, "np", "kinit", user, env={"KRB5CCNAME": ccache}, input=USER_PASSWORD + "\n")
    assert t.count("Sending initial UDP request") == 1  # 왕복 한 번: 첫 AS-REQ 에 바로 AS-REP
    assert "Additional pre-authentication required" not in t and "Encrypted timestamp" not in t
    assert "Decrypted AS reply; session key is" in t
    assert not re.search(r"Flags: \S*A", klist(ccache, "-f"))  # preauthenticated 플래그 없음
    log = docker_logs(CONTAINER, since="20s")
    assert f"NEEDED_PREAUTH: {user}" not in log and re.search(rf"ISSUE: .* {re.escape(user)} for krbtgt", log)
    # 누구나(비밀번호 없이) 이 사용자의 AS-REP 를 받을 수 있다 = 사용자 키로 암호화된 블록을 오프라인에서 무차별 대입할 수 있다(AS-REP roasting).
    # 틀린 비밀번호로도 KDC 는 응답을 주고, 복호화 단계에서야 실패한다
    p = cli("kinit", user, env={"KRB5CCNAME": ccache}, input="wrong\n", check=False)
    assert p.returncode != 0 and "Password incorrect" in p.stderr
    assert f"PREAUTH_FAILED: {user}" not in docker_logs(CONTAINER, since="10s")  # KDC 는 실패를 모른다


def test_kinit_S_gets_service_ticket_directly_from_as(kdc, ccache):
    cli("kinit", "-S", SERVICE, "alice", env={"KRB5CCNAME": ccache}, input=USER_PASSWORD + "\n")
    out = klist(ccache, "-f")
    assert SERVICE in out and "krbtgt" not in out  # TGT 없이 서비스 티켓만 (kadmin 이 kadmin/admin 을 받는 방식)
    assert re.search(r"Flags: \S*I", out)  # initial


def test_spake_preauth_when_kdc_offers_it(kdc, ccache, tmp_path):
    with kdc_conf_d("spake", "[libdefaults]\n    spake_preauth_groups = edwards25519\n"):
        p, t = trace_of(tmp_path, "spake", "kinit", "alice", env={"KRB5CCNAME": ccache}, input=USER_PASSWORD + "\n")
        # KDC 가 PA-SPAKE(151) 를 제안하면 클라이언트(1.19 도 지원) 는 암호화 타임스탬프 대신 SPAKE(PAKE) 로 인증한다
        assert "PA-SPAKE (151), PA-ENC-TIMESTAMP (2)" in t
        assert "Sending SPAKE support message" in t and "SPAKE challenge received with group 1" in t
        assert "SPAKE key generated" in t and "Encrypted timestamp" not in t
        assert t.count("Sending initial UDP request") == 3  # 왕복 3번: 인증 없는 요청 → SPAKE support → SPAKE response
        assert "krbtgt/LEARN.LOCAL@LEARN.LOCAL" in klist(ccache)
        assert re.search(r"Flags: \S*A", klist(ccache, "-f"))
        log = docker_logs(CONTAINER, since="10s")
        # KDC 는 중간 단계(support 메시지) 를 "More preauthentication data is required" 라는 PREAUTH_FAILED 로 적는다. 실패가 아니다
        assert "preauth (spake) verify failure: More preauthentication data is required" in log
        assert re.search(r"PREAUTH_FAILED: alice@LEARN.LOCAL .*More preauthentication data is required", log)
        # 틀린 비밀번호: SPAKE 도 PREAUTH_FAILED
        with pytest.raises(krb5.Krb5Error) as e:
            kinit(f"alice@{REALM}", "wrong", ccache)
        assert e.value.err_code == -1765328360
        assert "preauth (spake) verify failure: Preauthentication failed" in docker_logs(CONTAINER, since="10s")
    # 되돌린 뒤엔 다시 암호화 타임스탬프
    p, t = trace_of(tmp_path, "ts", "kinit", "alice", env={"KRB5CCNAME": ccache}, input=USER_PASSWORD + "\n")
    assert "PA-SPAKE" not in t and "Encrypted timestamp" in t


def test_fast_armor_wraps_preauth(kdc, ccache, tmp_path):
    armor = f"FILE:{tmp_path / 'armor'}"
    cli("kinit", "alice", env={"KRB5CCNAME": armor}, input=USER_PASSWORD + "\n")  # CLI 는 캐시에 fast_avail 설정 항목을 남긴다
    # -T armor_ccache: alice 의 TGT 로 만든 FAST 채널 안에서 bob 의 preauth 를 보낸다. 안쪽 preauth 는 타임스탬프가 아니라
    # PA-ENCRYPTED-CHALLENGE(138): armor 키와 사용자 키를 합친 키로 암호화하므로 암호문을 오프라인에서 사전 공격할 수 없다
    p, t = trace_of(tmp_path, "fast", "kinit", "-T", armor, "bob", env={"KRB5CCNAME": ccache}, input=USER_PASSWORD + "\n")
    assert f"FAST armor ccache: {armor}" in t and "Using FAST due to armor ccache negotiation result" in t
    assert "FAST armor key: aes256-cts" in t and "Armor ccache sesion key" in t
    assert "Encoding request body and padata into FAST request" in t
    assert "Preauth module encrypted_challenge (138) (real) returned: 0/Success" in t
    assert "Encrypted timestamp" not in t and "FAST reply key" in t
    assert "Default principal: bob@LEARN.LOCAL" in klist(ccache)
    # pykrb5: opt 에 armor 캐시 + FAST 필수 플래그(1 = KRB5_FAST_REQUIRED)
    ctx = krb5.init_context()
    opt = krb5.get_init_creds_opt_alloc(ctx)
    krb5.get_init_creds_opt_set_fast_ccache_name(ctx, opt, armor.encode())
    krb5.get_init_creds_opt_set_fast_flags(ctx, opt, 1)
    creds = krb5.get_init_creds_password(ctx, krb5.parse_name_flags(ctx, b"bob"), opt, USER_PASSWORD.encode())
    assert creds.server.name == b"krbtgt/LEARN.LOCAL@LEARN.LOCAL"
    # 캐시에는 KDC 가 FAST 를 지원한다는 사실(fast_avail) 과 쓴 preauth 종류(pa_type) 가 설정 항목으로 남는다
    cc = krb5.cc_resolve(ctx, ccache.encode())
    tgt = krb5.parse_name_flags(ctx, b"krbtgt/LEARN.LOCAL@LEARN.LOCAL")
    assert krb5.cc_get_config(ctx, cc, tgt, b"fast_avail") == b"yes"
    assert krb5.cc_get_config(ctx, cc, tgt, b"pa_type") == b"138"  # PA-ENCRYPTED-CHALLENGE (FAST 없이면 2 = PA-ENC-TIMESTAMP)
    assert "config: fast_avail(krbtgt/LEARN.LOCAL@LEARN.LOCAL) = yes" in klist(ccache, "-C")  # klist -C 로만 보인다


def test_lifetime_renew_and_kdc_caps(kdc, principal, ccache):
    # -l/-r 요청은 KDC max_life(10h)/max_renewable_life(7d) 와 프린시펄 maxlife 로 잘린다
    creds = kinit(f"alice@{REALM}", USER_PASSWORD, ccache, lifetime=3600, renew_life=2 * 86400)
    assert creds.times.endtime - creds.times.starttime == 3600
    assert creds.times.renew_till - creds.times.starttime == 2 * 86400
    creds = kinit(f"alice@{REALM}", USER_PASSWORD, ccache, lifetime=20 * 3600, renew_life=30 * 86400)
    assert creds.times.endtime - creds.times.starttime == 10 * 3600
    assert creds.times.renew_till - creds.times.starttime == 7 * 86400
    # 갱신: 티켓 수명은 renew_till 안에서 새로 시작하고 renew_till 은 그대로. 비밀번호 없이(TGT 로) 된다
    creds = kinit(f"alice@{REALM}", USER_PASSWORD, ccache, lifetime=3600, renew_life=2 * 86400)
    time.sleep(1.1)
    cli("kinit", "-R", env={"KRB5CCNAME": ccache})
    ctx = krb5.init_context()
    cc = krb5.cc_resolve(ctx, ccache.encode())
    renewed = krb5.get_renewed_creds(ctx, krb5.parse_name_flags(ctx, b"alice"), cc)  # 또 한 번, 라이브러리로
    assert renewed.times.starttime > creds.times.starttime
    assert renewed.times.endtime - renewed.times.starttime == 3600
    assert renewed.times.renew_till == creds.times.renew_till
    assert re.search(r"Flags: \S*R", klist(ccache, "-f"))
    # 갱신 불가 티켓: -r 없이 받으면 renew_till 이 없고 kinit -R 은 KDC 가 거부
    kinit(f"alice@{REALM}", USER_PASSWORD, ccache, renew_life=0)
    assert "renew until" not in klist(ccache)
    p = cli("kinit", "-R", env={"KRB5CCNAME": ccache}, check=False)
    assert p.returncode != 0 and "KDC can't fulfill requested option" in p.stderr  # KRB5KDC_ERR_BADOPTION
    # 프린시펄에 -allow_renewable 이면 -r 을 요청해도 조용히 갱신 불가 티켓을 준다
    nr = principal("nr", opts="-allow_renewable")
    creds = kinit(nr, USER_PASSWORD, ccache, renew_life=86400)
    assert creds.times.renew_till == 0 and "renew until" not in klist(ccache)


def test_expired_ticket_is_rejected_for_tgs(kdc, ccache):
    creds = kinit(f"alice@{REALM}", USER_PASSWORD, ccache, lifetime=1)
    assert creds.times.endtime - creds.times.starttime == 1
    time.sleep(2)
    p = cli("kvno", SERVICE, env={"KRB5CCNAME": ccache}, check=False)
    assert p.returncode != 0 and "Ticket expired" in p.stderr  # 클라이언트가 캐시의 TGT 만료를 보고 KDC 에 가지도 않는다
    assert creds.times.endtime < time.time()


def test_postdated_ticket_is_invalid_until_validated(kdc, ccache):
    cli("kinit", "-s", "1h", "alice", env={"KRB5CCNAME": ccache}, input=USER_PASSWORD + "\n")
    out = klist(ccache, "-f")
    assert re.search(r"Flags: \S*d\S*i", out)  # postdated + invalid: 시작 시각 전엔 쓸 수 없고 KDC 에서 validate 해야 한다
    starting = re.search(r"^(\d\d/\d\d/\d\d \d\d:\d\d:\d\d)\s+\S+ \S+\s+krbtgt", out, re.M).group(1)  # LANG=C 형식
    assert time.mktime(time.strptime(starting, "%m/%d/%y %H:%M:%S")) > time.time() + 3500
    p = cli("kvno", SERVICE, env={"KRB5CCNAME": ccache}, check=False)
    assert p.returncode != 0 and "Ticket not yet valid" in p.stderr
    p = cli("kinit", "-v", env={"KRB5CCNAME": ccache}, check=False)  # 아직 시작 전이라 validate(KDC 에 유효화 요청) 도 거부
    assert p.returncode != 0 and "Ticket not yet valid while validating credentials" in p.stderr


def test_ccache_types_file_memory_dir(kdc, tmp_path, monkeypatch):
    ctx = krb5.init_context()
    # FILE: 파일 하나, 0600. MEMORY: 프로세스 안에서만 (다른 프로세스엔 없다)
    f = f"FILE:{tmp_path / 'f'}"
    kinit(f"alice@{REALM}", USER_PASSWORD, f)
    assert krb5.cc_get_type(ctx, krb5.cc_resolve(ctx, f.encode())) == b"FILE"
    kinit(f"alice@{REALM}", USER_PASSWORD, "MEMORY:learn")
    assert krb5.cc_get_principal(ctx, krb5.cc_resolve(ctx, b"MEMORY:learn")).name == b"alice@LEARN.LOCAL"
    p = cli("klist", env={"KRB5CCNAME": "MEMORY:learn"}, check=False)
    assert p.returncode != 0 and "No credentials cache found" in p.stderr
    # DIR: 디렉터리 하나에 프린시펄별 캐시를 모은 컬렉션. kswitch 로 기본(primary) 을 바꾼다
    d = tmp_path / "dir"
    d.mkdir()
    dircc = f"DIR:{d}"
    cli("kinit", "alice", env={"KRB5CCNAME": dircc}, input=USER_PASSWORD + "\n")
    cli("kinit", "bob", env={"KRB5CCNAME": dircc}, input=USER_PASSWORD + "\n")
    assert sorted(x.name for x in d.iterdir() if x.name != "primary") == sorted(["tkt"] + [x.name for x in d.iterdir() if x.name.startswith("tkt") and x.name != "tkt"])
    assert "Default principal: bob@LEARN.LOCAL" in klist(dircc)  # 마지막 kinit 이 primary
    assert klist(dircc, "-A").count("Default principal") == 2
    cli("kswitch", "-p", "alice", env={"KRB5CCNAME": dircc})
    assert "Default principal: alice@LEARN.LOCAL" in klist(dircc)
    assert (d / "primary").read_text().strip() == "tkt"
    assert krb5.cc_support_switch(ctx, b"DIR") and not krb5.cc_support_switch(ctx, b"FILE")
    monkeypatch.setenv("KRB5CCNAME", dircc)
    ctx2 = krb5.init_context()
    assert krb5.cc_get_principal(ctx2, krb5.cc_cache_match(ctx2, krb5.parse_name_flags(ctx2, b"bob"))).name == b"bob@LEARN.LOCAL"
    assert krb5.cc_get_principal(ctx2, krb5.cc_default(ctx2)).name == b"alice@LEARN.LOCAL"
    # KEYRING(리눅스 커널 키링) 은 이 anaconda 빌드에 없다. 호스트 /etc/krb5.conf 의 기본 KEYRING:persistent 를 쓸 수 없는 이유
    p = cli("klist", env={"KRB5CCNAME": "KEYRING:session:learn"}, check=False)
    assert "Unknown credential cache type" in p.stderr


def test_clock_skew_as_is_corrected_but_tgs_is_not(kdc, principal):
    """컨테이너 안 클라이언트(faketime) 로 시계를 10분 틀어 본다. KDC 는 같은 컨테이너의 krb5kdc.
    TGS 교환을 강제하려면 캐시에 없는 서비스여야 하므로 kvno 마다 새 서비스 프린시펄을 쓴다."""
    svc = [principal(f"svc{i}/kdc", randkey=True) for i in range(4)]
    def fake(offset, cmd, cc="FILE:/tmp/learn-skew-cc"):
        return docker_exec(CONTAINER, "sh", "-c", f"KRB5CCNAME={cc} KRB5_TRACE=/dev/stderr faketime -f '{offset}' {cmd}", check=False)

    docker_exec(CONTAINER, "rm", "-f", "/tmp/learn-skew-cc")
    # AS: 첫 응답(KRB-ERROR) 에 KDC 시각이 실려 오므로 클라이언트가 오프셋을 배워 타임스탬프를 KDC 시각으로 만든다 → 성공
    p = fake("+10m", "sh -c 'echo " + USER_PASSWORD + " | kinit alice'")
    assert p.returncode == 0, p.stderr
    m = re.search(r"\[\d+\] (\d+)\.\d+: Encrypted timestamp \(for (\d+)\.", p.stderr)
    assert 590 <= int(m.group(1)) - int(m.group(2)) <= 610  # 트레이스 시각(가짜) 과 타임스탬프(KDC 시각) 차이 = 10분
    # 배운 오프셋은 FILE 캐시 헤더에 저장된다. 같은 가짜 시계의 TGS 는 성공
    p = fake("+10m", f"kvno {svc[0]}")
    assert p.returncode == 0 and "kvno = " in p.stdout
    # 정상 시계 프로세스가 그 캐시를 쓰면 저장된 오프셋(-10분) 때문에 거꾸로 skew 가 난다. TGS-REQ 의 authenticator 는 5분(clockskew) 까지만
    p = docker_exec(CONTAINER, "sh", "-c", f"KRB5CCNAME=FILE:/tmp/learn-skew-cc kvno {svc[1]}", check=False)
    assert p.returncode != 0 and "Clock skew too great" in p.stderr
    assert re.search(rf"PROCESS_TGS: .* alice@LEARN.LOCAL for {re.escape(svc[1])}, Clock skew too great", docker_logs(CONTAINER, since="10s"))
    # 정상 시계로 받은 캐시를 틀린 시계로 쓰면 역시 skew. 4분은 clockskew(기본 300초) 안이라 된다
    docker_exec(CONTAINER, "sh", "-c", f"rm -f /tmp/learn-skew-cc; echo {USER_PASSWORD} | KRB5CCNAME=FILE:/tmp/learn-skew-cc kinit alice")
    p = fake("+10m", f"kvno {svc[2]}")
    assert p.returncode != 0 and "Clock skew too great" in p.stderr
    p = fake("+4m", f"kvno {svc[3]}")
    assert p.returncode == 0, p.stderr
    docker_exec(CONTAINER, "rm", "-f", "/tmp/learn-skew-cc")
