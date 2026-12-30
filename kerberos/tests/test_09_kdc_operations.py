"""09. KDC 운영과 복제: kdb5_util dump/load(-update)/tabdump, 마스터 키와 stash, kprop/kpropd 복제본과 kdc 목록 failover(primary 가 죽어도 TGT 발급, kadmin/kpasswd 는 불가), KDC 로그 읽기와 lockout 해제, 만료 프린시펄 정리."""
import re
import subprocess
import time

import pytest

from conftest import (ADMIN, ADMIN_PASSWORD, CONTAINER, HOST, KADMIN_PORT, KRB5_CONFIG, MASTER_PASSWORD, PORT, REALM, USER_PASSWORD, _tcp_open, cli,
                      docker_exec, docker_logs, getprinc, kadmin, kadmin_local, klist, wait_for)

REPLICA, REPLICA_PORT = "learn-kdc-replica", 18802


@pytest.fixture(scope="module")
def replica(kdc):
    if not _tcp_open(HOST, REPLICA_PORT):
        pytest.skip(f"복제 KDC 가 없다: docker compose --profile replica up -d --wait kdc-replica (127.0.0.1:{REPLICA_PORT})")
    return REPLICA


def kprop():
    """primary 에서 전체 덤프를 복제본으로 보낸다 (운영에선 cron). kprop 은 host/kdc keytab 으로 host/kdc-replica 에 인증한다."""
    out = docker_exec(CONTAINER, "sh", "-c", "kdb5_util dump /var/lib/krb5kdc/replica_datatrans && kprop -P 754 -f /var/lib/krb5kdc/replica_datatrans kdc-replica").stdout
    assert "Database propagation to kdc-replica: SUCCEEDED" in out, out
    return out


def replica_principals():
    return set(re.findall(r"^\S+@\S+$", docker_exec(REPLICA, "kadmin.local", "-q", "listprincs").stdout, re.M))


def test_dump_load_tabdump(kdc, principal):
    name = principal("backup")
    # dump = 텍스트 한 줄에 프린시펄 하나 (키는 마스터 키로 암호화된 채). 백업의 기본 단위
    docker_exec(CONTAINER, "kdb5_util", "dump", "/tmp/learn-09.dump")
    dump = docker_exec(CONTAINER, "cat", "/tmp/learn-09.dump").stdout
    assert dump.startswith("kdb5_util load_dump version 7\n") and f"\t{name}\t" in dump
    assert len(re.findall(r"^princ\t", dump, re.M)) == len(re.findall(r"^\S+@\S+$", kadmin_local("listprincs"), re.M))
    # 실수로 지운 프린시펄을 load -update 로 되살린다 (전체 load 는 DB 를 통째로 교체)
    kadmin_local(f"delprinc -force {name}")
    assert getprinc(name) is None
    docker_exec(CONTAINER, "kdb5_util", "load", "-update", "/tmp/learn-09.dump")
    assert getprinc(name)["Principal"] == name
    # tabdump: 표 형태 보고서 (운영 점검용). 첫 줄이 열 이름 (-H 는 머리글 생략, -c 는 CSV)
    tab = docker_exec(CONTAINER, "kdb5_util", "tabdump", "princ_tktpolicy").stdout
    assert tab.splitlines()[0].split("\t") == ["name", "expiration", "pw_expiration", "max_life", "max_renew_life"]
    assert f"{name}\t1970-01-01T00:00:00Z\t1970-01-01T00:00:00Z\t36000\t604800" in tab  # 만료 없음 = epoch 0
    docker_exec(CONTAINER, "rm", "-f", "/tmp/learn-09.dump")


def test_master_key_and_stash(kdc):
    # 마스터 키(K/M) 가 DB 의 모든 키를 감싼다. stash 파일이 있어야 krb5kdc/kadmin.local 이 사람 없이 뜬다
    mk = docker_exec(CONTAINER, "kdb5_util", "list_mkeys").stdout
    assert "Master keys for Principal: K/M@LEARN.LOCAL" in mk and "KVNO: 1, Enctype: aes256-cts-hmac-sha1-96" in mk
    assert docker_exec(CONTAINER, "ls", "-l", "/var/lib/krb5kdc/stash").stdout.startswith("-rw-------")
    # stash 가 사라지면 kadmin.local 은 "Can not fetch master key". 떠 있는 KDC 는 메모리의 키로 계속 돈다
    docker_exec(CONTAINER, "mv", "/var/lib/krb5kdc/stash", "/var/lib/krb5kdc/stash.bak")
    try:
        out = kadmin_local("getprinc alice", check=False)
        assert "kadmin.local: Can not fetch master key (error: No such file or directory)" in out
        assert cli("kinit", "alice", env={"KRB5CCNAME": "MEMORY:x"}, input=USER_PASSWORD + "\n", check=False).returncode == 0
        # 마스터 비밀번호를 알면 다시 만들 수 있다 (비밀번호를 잃으면 DB 전체가 무용지물)
        docker_exec(CONTAINER, "kdb5_util", "stash", "-P", MASTER_PASSWORD)
        assert getprinc("alice")["Principal"] == f"alice@{REALM}"
        # stash 는 keytab 형식이다 (timestamp 가 들어 있어 바이트는 다르지만 같은 K/M 키)
        for f in ("stash", "stash.bak"):
            assert re.search(rf"1 .* K/M@{REALM} \(aes256-cts-hmac-sha1-96\)", docker_exec(CONTAINER, "klist", "-kte", f"/var/lib/krb5kdc/{f}").stdout)
    finally:
        docker_exec(CONTAINER, "sh", "-c", "[ -f /var/lib/krb5kdc/stash ] || mv /var/lib/krb5kdc/stash.bak /var/lib/krb5kdc/stash; rm -f /var/lib/krb5kdc/stash.bak")


def test_kprop_replication(kdc, replica, principal, tmp_path):
    # 복제본은 kpropd 가 받은 덤프를 load 한 읽기 전용 KDC. kpropd.acl 에 허용된 primary(host/kdc) 만 보낼 수 있다
    assert docker_exec(REPLICA, "cat", "/etc/krb5kdc/kpropd.acl").stdout.strip() == f"host/kdc@{REALM}"
    name = principal("repl")
    assert name not in replica_principals()  # kprop 전엔 복제본이 모른다
    kprop()
    assert name in replica_principals()
    assert "Database load process for full propagation completed" in docker_logs(REPLICA, since="30s")
    # 복제본 KDC(18802) 가 새 프린시펄에게 TGT 를 준다
    conf = tmp_path / "krb5-replica.conf"
    conf.write_text(open(KRB5_CONFIG).read().replace(f"kdc = {HOST}:{PORT}", f"kdc = {HOST}:{REPLICA_PORT}", 1))
    cc = f"FILE:{tmp_path / 'cc'}"
    cli("kinit", name, env={"KRB5CCNAME": cc, "KRB5_CONFIG": str(conf)}, input=USER_PASSWORD + "\n")
    assert f"krbtgt/{REALM}@{REALM}" in klist(cc)
    assert re.search(rf"AS_REQ.*ISSUE.*{re.escape(name)} for krbtgt", docker_logs(REPLICA, since="20s"))
    # 비밀번호 변경은 primary 에서만 일어나고 다음 kprop 까지 복제본은 옛 키를 갖는다 → 복제본에선 새 비밀번호가 안 먹는다
    kadmin(f"cpw -pw new-pw-9 {name}")
    p = cli("kinit", name, env={"KRB5CCNAME": cc, "KRB5_CONFIG": str(conf)}, input="new-pw-9\n", check=False)
    assert p.returncode != 0 and "Password incorrect" in p.stderr
    kprop()
    cli("kinit", name, env={"KRB5CCNAME": cc, "KRB5_CONFIG": str(conf)}, input="new-pw-9\n")


def test_kdc_failover(kdc, replica, tmp_path):
    conf = tmp_path / "krb5-failover.conf"
    conf.write_text(open(KRB5_CONFIG).read().replace(f"kdc = {HOST}:{PORT}", f"kdc = {HOST}:{PORT}\n        kdc = {HOST}:{REPLICA_PORT}", 1))
    env = {"KRB5CCNAME": f"FILE:{tmp_path / 'cc'}", "KRB5_CONFIG": str(conf)}
    subprocess.run(["docker", "stop", CONTAINER], check=True, capture_output=True)
    try:
        # kdc 목록의 첫 KDC 가 죽어도 다음 KDC 로 넘어간다 (UDP 라 타임아웃 없이 다음으로)
        p = cli("kinit", "alice", env={**env, "KRB5_TRACE": "/dev/stderr"}, input=USER_PASSWORD + "\n")
        assert f"Sending initial UDP request to dgram {HOST}:{PORT}" in p.stderr and f"Sending initial UDP request to dgram {HOST}:{REPLICA_PORT}" in p.stderr
        assert f"krbtgt/{REALM}@{REALM}" in cli("klist", env=env).stdout
        # 서비스 티켓도 복제본이 준다
        cli("kvno", f"host/kdc@{REALM}", env=env)
        # 하지만 쓰기(kadmin, 비밀번호 변경) 는 primary(admin_server/kpasswd_server) 에만 있다
        p = cli("kadmin", "-p", ADMIN, "-w", ADMIN_PASSWORD, "-q", "listprincs", env=env, check=False)
        assert p.returncode != 0 and re.search(r"Cannot contact any KDC|Connection refused|Communication failure", p.stdout + p.stderr), p.stdout + p.stderr
        p = cli("kpasswd", "alice", env=env, input=f"{USER_PASSWORD}\nx\nx\n", check=False)
        assert p.returncode != 0, p.stdout + p.stderr
        # 복제본을 모르는 기본 설정(primary 만) 은 "Cannot contact any KDC"
        p = cli("kinit", "alice", env={"KRB5CCNAME": f"FILE:{tmp_path / 'cc2'}"}, input=USER_PASSWORD + "\n", check=False)
        assert f"Cannot contact any KDC for realm '{REALM}'" in p.stderr
    finally:
        subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
        wait_for(lambda: _tcp_open(HOST, PORT) and _tcp_open(HOST, KADMIN_PORT), what="primary 재기동")
        time.sleep(1)


def test_logs_and_lockout(kdc, principal, policy):
    pol = policy("-maxfailure 2 -failurecountinterval 0 -lockoutduration 0")
    user = principal("lk9", password=USER_PASSWORD, opts=f"-policy {pol}")
    for pw in ("wrong", "wrong", USER_PASSWORD):
        p = cli("kinit", user, env={"KRB5CCNAME": "MEMORY:x"}, input=pw + "\n", check=False)
    assert "Client's credentials have been revoked" in p.stderr  # 맞는 비밀번호도 막힌다
    # KDC 로그: 요청 종류와 결과가 한 줄에 (PREAUTH_FAILED → LOCKED_OUT)
    log = docker_logs(CONTAINER, since="30s")
    assert len(re.findall(rf"PREAUTH_FAILED: {re.escape(user)} for krbtgt/{REALM}@{REALM}, Preauthentication failed", log)) == 2
    assert f"LOCKED_OUT: {user} for krbtgt/{REALM}@{REALM}, Client's credentials have been revoked" in log
    info = getprinc(user)
    assert info["Failed password attempts"] == "2" and "Last failed authentication" in info
    # 운영자가 푸는 법: modprinc -unlock (kadmind 로그에 누가 무엇을 했는지 남는다)
    kadmin(f"modprinc -unlock {user}")
    assert getprinc(user)["Failed password attempts"] == "0"
    assert cli("kinit", user, env={"KRB5CCNAME": "MEMORY:x"}, input=USER_PASSWORD + "\n", check=False).returncode == 0
    assert f"Request: kadm5_modify_principal, {user}, success, client={ADMIN}, service=kadmin/admin@{REALM}" in docker_logs(CONTAINER, since="30s")


def test_expired_principals_cleanup(kdc, principal):
    old1 = principal("old", password=USER_PASSWORD, opts="-expire 2020-01-01")
    old2 = principal("old", password=USER_PASSWORD, opts="-expire 2021-06-30")
    live = principal("live", password=USER_PASSWORD, opts="-expire 2099-01-01")
    p = cli("kinit", old1, env={"KRB5CCNAME": "MEMORY:x"}, input=USER_PASSWORD + "\n", check=False)
    assert "Client's entry in database has expired" in p.stderr
    # tabdump 로 만료일을 표로 뽑아 지난 것만 고른다 (expiration 0 = 만료 없음). kadmin 엔 "만료된 것 정리" 명령이 없다
    rows = [l.split("\t") for l in docker_exec(CONTAINER, "kdb5_util", "tabdump", "-H", "princ_tktpolicy").stdout.splitlines()]
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    expired = [name for name, exp, *_ in rows if exp != "1970-01-01T00:00:00Z" and exp < now]
    assert set(expired) >= {old1, old2} and live not in expired
    for name in expired:
        if name.startswith("learn-old-"):  # 테스트가 만든 것만
            kadmin_local(f"delprinc -force {name}")
    assert getprinc(old1) is None and getprinc(old2) is None and getprinc(live)["Expiration date"].startswith("Thu Jan 01")
