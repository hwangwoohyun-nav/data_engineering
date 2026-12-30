"""10. PostgreSQL GSSAPI: pg_hba `gss` 인증(프린시펄 = DB 역할, include_realm/krb_realm/map), gssencmode(hostgssenc/hostnogssenc), krbsrvname/호스트 이름이 정하는 서비스 프린시펄, pg_ident 매핑, 자격 위임(gssdelegation + gss_accept_delegation → dblink 가 내 이름으로 다시 접속), keytab 회전."""
import os
import re
import subprocess

import psycopg
import pytest

from conftest import CONTAINER, HOST, LOCAL_DIR, REALM, ROOT, USER_PASSWORD, _tcp_open, cli, docker_logs, klist, wait_for

PG_CONTAINER, PG_PORT = "learn-kdc-pg", 15490
SERVICE = f"postgres/localhost@{REALM}"


@pytest.fixture(scope="module")
def pg(kdc, tgt):
    if not _tcp_open(HOST, PG_PORT) or not (LOCAL_DIR / "pg" / "pg.keytab").exists():
        pytest.skip(f"GSSAPI PostgreSQL 이 없다: scripts/pg-keytab.sh && docker compose --profile pg up -d --wait pg (127.0.0.1:{PG_PORT})")
    return PG_CONTAINER


def connect(**kw):
    # hostaddr 를 못 박아 ::1 시도를 없앤다 (서비스 프린시펄은 host= 로 정해진다). gssencmode 는 항상 명시한다 (psycopg[binary] 가 기본값에 경고)
    params = {"host": "localhost", "hostaddr": HOST, "port": PG_PORT, "dbname": "postgres", "user": "alice", "connect_timeout": 5, "gssencmode": "disable", "autocommit": True}
    return psycopg.connect(**(params | kw))


def gss_status(conn):
    """pg_stat_gssapi 의 내 백엔드 행: (gss_authenticated, principal, encrypted, credentials_delegated)."""
    return conn.execute("select gss_authenticated, principal, encrypted, credentials_delegated from pg_stat_gssapi where pid = pg_backend_pid()").fetchone()


def superuser():
    return psycopg.connect(host=HOST, port=PG_PORT, dbname="postgres", user="postgres", password=os.environ.get("LEARN_PG_SUPER_PASSWORD", "learn-pg-pw0"), gssencmode="disable", autocommit=True)


def connect_error(**kw):
    with pytest.raises(psycopg.OperationalError) as e:
        connect(**kw)
    return str(e.value)


def test_gss_authentication(pg):
    # TGT 만 있으면 비밀번호 없이 접속된다: 프린시펄 이름(realm 뗀) 이 DB 역할 이름과 같아야 한다
    with connect() as c:
        assert c.execute("select current_user").fetchone() == ("alice",)
        assert gss_status(c) == (True, f"alice@{REALM}", False, False)
    assert f"{SERVICE[:-len(REALM) - 1]}@{REALM}" in klist(os.environ["KRB5CCNAME"])  # 서비스 티켓이 캐시에 남는다
    log = docker_logs(PG_CONTAINER, since="20s")
    assert f'connection authenticated: identity="alice@{REALM}" method=gss (/etc/postgresql/pg_hba.conf:13)' in log
    assert f"connection authorized: user=alice database=postgres GSS (authenticated=yes, encrypted=no, delegated_credentials=no, principal=alice@{REALM})" in log
    # 다른 역할 이름을 대면: 인증은 되지만 이름이 안 맞아 거부
    assert 'GSSAPI authentication failed for user "bob"' in connect_error(user="bob")
    assert "provided user name (bob) and authenticated user name (alice) do not match" in docker_logs(PG_CONTAINER, since="10s")
    # 티켓이 없으면 서버까지 가기 전에 클라이언트(libpq) 가 실패
    saved, os.environ["KRB5CCNAME"] = os.environ["KRB5CCNAME"], "FILE:/nonexistent"
    try:
        assert "GSSAPI continuation error" in connect_error() and "No credentials were supplied" in connect_error()
        assert "GSSAPI encryption required but no credential cache" in connect_error(gssencmode="require")
    finally:
        os.environ["KRB5CCNAME"] = saved


def test_gss_encryption_modes(pg):
    # gssencmode=require: 인증 뒤 세션 자체를 GSS 로 암호화 (TLS 없이). hostgssenc/hostnogssenc 규칙으로 서버가 강제한다
    with connect(gssencmode="require") as c:
        assert gss_status(c) == (True, f"alice@{REALM}", True, False)
    with connect(gssencmode="require", dbname="db_enc") as c:
        assert gss_status(c)[2] is True
    err = connect_error(gssencmode="disable", dbname="db_enc")
    assert "pg_hba.conf rejects connection" in err and 'database "db_enc", no encryption' in err  # hostnogssenc … reject
    log = docker_logs(PG_CONTAINER, since="10s")
    assert re.search(r'connection authorized: user=alice database=db_enc GSS \(authenticated=yes, encrypted=yes', log)


def test_service_principal_resolution(pg):
    # 서비스 프린시펄 = <krbsrvname>/<host 파라미터의 이름>@<realm>. hostaddr 가 아니라 host 문자열이 쓰인다
    assert f"Server other/localhost@{REALM} not found in Kerberos database" in connect_error(krbsrvname="other")
    assert f"Server postgres/127.0.0.1@{REALM} not found in Kerberos database" in connect_error(host="127.0.0.1")
    # KDC 로그: 클라이언트가 postgres/localhost 서비스 티켓을 TGS 로 받아 간다
    cli("kdestroy", "-c", os.environ["KRB5CCNAME"], check=False)
    cli("kinit", "-f", "alice", input=USER_PASSWORD + "\n")
    with connect():
        pass
    assert re.search(rf"TGS_REQ .*ISSUE: .* alice@{REALM} for {re.escape(SERVICE)}", docker_logs(CONTAINER, since="10s"))


def test_ident_map_and_realm_filter(pg, tmp_path):
    # include_realm=1 + map: pg_ident 로 bob@LEARN.LOCAL → bobby (정확 매치), alice 는 정규식 매치
    bob_cc = f"FILE:{tmp_path / 'bob'}"
    cli("kinit", "bob", env={"KRB5CCNAME": bob_cc}, input=USER_PASSWORD + "\n")
    saved, os.environ["KRB5CCNAME"] = os.environ["KRB5CCNAME"], bob_cc
    try:
        with connect(dbname="db_map", user="bobby") as c:
            assert c.execute("select current_user").fetchone() == ("bobby",) and gss_status(c)[1] == f"bob@{REALM}"
        assert 'GSSAPI authentication failed for user "bob"' in connect_error(dbname="db_map", user="bob")  # 맵에 bob→bob 이 없다
        assert f'no match in usermap "learnmap" for user "bob" authenticated as "bob@{REALM}"' in docker_logs(PG_CONTAINER, since="10s")
    finally:
        os.environ["KRB5CCNAME"] = saved
    with connect(dbname="db_map") as c:
        assert gss_status(c)[1] == f"alice@{REALM}"
    # krb_realm=OTHER.LOCAL 규칙: LEARN.LOCAL 프린시펄은 인증은 성공해도 거부된다
    assert 'GSSAPI authentication failed for user "alice"' in connect_error(dbname="db_other")
    log = docker_logs(PG_CONTAINER, since="10s")
    assert re.search(rf'identity="alice@{REALM}" method=gss \(/etc/postgresql/pg_hba.conf:11\)\n.*FATAL:  GSSAPI authentication failed for user "alice"', log)


def test_credential_delegation(pg, tmp_path):
    # 위임은 클라이언트(gssdelegation=1, forwardable TGT) 와 서버(gss_accept_delegation=on) 둘 다 켜야 한다
    with connect(gssdelegation=1) as c:
        assert gss_status(c)[3] is False  # 서버 기본값 off → 보내도 버린다
    with superuser() as su:
        assert su.execute("show gss_accept_delegation").fetchone() == ("off",)
        su.execute("create extension if not exists dblink")
        su.execute("grant execute on function dblink(text, text) to alice")
        inner = "select * from dblink('host=localhost hostaddr=127.0.0.1 port=5432 dbname=postgres user=alice', 'select current_user::text, principal from pg_stat_gssapi where pid = pg_backend_pid()') as t(u text, p text)"
        # 위임 없이 dblink: 비밀번호도 위임 자격도 없다
        with connect(gssdelegation=1) as c, pytest.raises(psycopg.errors.ProhibitedSqlStatementAttempted, match="password or GSSAPI delegated credentials required"):
            c.execute(inner)
        su.execute("alter system set gss_accept_delegation = on")
        su.execute("select pg_reload_conf()")
        wait_for(lambda: su.execute("show gss_accept_delegation").fetchone() == ("on",))
        try:
            with connect(gssdelegation=1) as c:
                assert gss_status(c)[3] is True
                # 백엔드가 위임받은 TGT 로 다시 Kerberos 접속 → 안쪽 세션도 alice 다 (double hop)
                assert c.execute(inner).fetchall() == [("alice", f"alice@{REALM}")]
            with connect() as c:
                assert gss_status(c)[3] is False  # 클라이언트가 안 보내면 없다
            # forwardable 이 아닌 TGT 로는 gssdelegation=1 이어도 위임이 안 된다 (조용히)
            nf = f"FILE:{tmp_path / 'nf'}"
            cli("kinit", "-F", "alice", env={"KRB5CCNAME": nf}, input=USER_PASSWORD + "\n")
            saved, os.environ["KRB5CCNAME"] = os.environ["KRB5CCNAME"], nf
            try:
                with connect(gssdelegation=1) as c:
                    assert gss_status(c)[3] is False
            finally:
                os.environ["KRB5CCNAME"] = saved
            assert "delegated_credentials=yes" in docker_logs(PG_CONTAINER, since="20s")
        finally:
            su.execute("alter system reset gss_accept_delegation")
            su.execute("select pg_reload_conf()")


def test_keytab_rotation(pg):
    # 서버 keytab 을 새 키로 바꾸면(kvno+1) 클라이언트가 캐시한 옛 서비스 티켓은 복호화할 수 없다
    before = cli("klist", "-k", str(LOCAL_DIR / "pg" / "pg.keytab")).stdout
    kvno = max(int(m) for m in re.findall(r"^\s*(\d+) ", before, re.M))
    subprocess.run([str(ROOT / "scripts" / "pg-keytab.sh")], check=True, capture_output=True)
    try:
        after = cli("klist", "-k", str(LOCAL_DIR / "pg" / "pg.keytab")).stdout
        assert all(int(m) == kvno + 1 for m in re.findall(r"^\s*(\d+) ", after, re.M))
        assert SERVICE in klist(os.environ["KRB5CCNAME"])  # 옛 kvno 의 티켓이 캐시에 있다
        # 클라이언트에는 KRB-ERROR 가 전달돼 "Key version is not available", 서버 로그에 진짜 이유가 남는다
        assert "GSSAPI continuation error" in connect_error() and "Key version is not available" in connect_error()
        assert f"Request ticket server {SERVICE} kvno {kvno} not found in keytab; ticket is likely out of date" in docker_logs(PG_CONTAINER, since="10s")
        # 캐시를 비우고 새 서비스 티켓을 받으면 된다 (서버 재시작은 필요 없다: 접속마다 keytab 을 읽는다)
        cli("kdestroy", "-c", os.environ["KRB5CCNAME"], check=False)
        cli("kinit", "-f", "alice", input=USER_PASSWORD + "\n")
        with connect() as c:
            assert gss_status(c)[0] is True
    finally:
        cli("kdestroy", "-c", os.environ["KRB5CCNAME"], check=False)
        cli("kinit", "-f", "-l", "1h", "alice", input=USER_PASSWORD + "\n")
