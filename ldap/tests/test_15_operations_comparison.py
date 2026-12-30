"""notes/15-operations-comparison.md 의 증거: 온라인 백업/복원, slapadd vs ldapadd 대량 적재, mdb 크기와 cn=Monitor, auditlog/accesslog 오버레이, idle timeout."""
import subprocess
import time

import pytest
from ldap3 import BASE as SCOPE_BASE
from ldap3 import MODIFY_ADD, MODIFY_REPLACE, Connection
from ldap3.core.exceptions import LDAPException

from conftest import (ADMIN_DN, ADMIN_PW, BASE, CONTAINER, MDB, MODULE_LIST, PEOPLE, docker_exec, ensure_module, ensure_overlay, monitor, search,
                      server, unique, user_dn, wait_for)

IMAGE = "learn-openldap:2.6.10"
N = 3000
# 복원 전 준비: 설정 덤프의 모든 olcDbDirectory(accesslog DB 포함) 가 있어야 slapadd/slapd 가 뜬다 (없으면 overlay 가 "logdb missing" 으로 db_open 실패)
PREP = ("set -e; mkdir -p /etc/ldap/slapd.d /var/lib/ldap && rm -rf /etc/ldap/slapd.d/* /var/lib/ldap/*;"
        " for d in $(sed -n 's/^olcDbDirectory: //p' /tmp/config.ldif); do mkdir -p $d; done;")


def people_ldif(ou, n):
    return "".join(f"dn: uid=u{i:05d},{ou}\nobjectClass: inetOrgPerson\nuid: u{i:05d}\ncn: U {i}\nsn: {i}\nmail: u{i:05d}@bulk.local\n\n" for i in range(n))


def throwaway(script, files):
    """이미지로 1회용 컨테이너를 만들어 파일을 넣고 sh 스크립트를 돌린 stdout."""
    name = unique("ldap-tmp")
    subprocess.run(["docker", "create", "--name", name, "--entrypoint", "sh", IMAGE, "-c", script], check=True, capture_output=True)
    try:
        for path, content in files.items():
            subprocess.run(["docker", "cp", "-", f"{name}:/"], input=_tar(path, content), check=True, capture_output=True)
        r = subprocess.run(["docker", "start", "-a", name], capture_output=True, text=True, timeout=600)
        assert r.returncode == 0, r.stderr[-2000:]
        return r.stdout
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)


def _tar(path, content):
    import io
    import tarfile
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        data = content.encode()
        info = tarfile.TarInfo(path.lstrip("/"))
        info.size = len(data)
        tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def test_online_backup_restores_into_a_fresh_server(admin):
    cfg, data = docker_exec("slapcat", "-n0"), docker_exec("slapcat", "-n1")  # slapd 가 도는 중에도 일관된 덤프
    assert "olcRootPW:: " in cfg and f"dn: {user_dn('alice')}" in data
    live = len(search(admin, BASE, attributes=[]))
    out = throwaway(PREP + " slapadd -n0 -F /etc/ldap/slapd.d -l /tmp/config.ldif 2>/dev/null; slapadd -q -n1 -F /etc/ldap/slapd.d -l /tmp/data.ldif 2>/dev/null;"
                    " slapcat -n1 -F /etc/ldap/slapd.d 2>/dev/null | grep -c '^dn:'; slapcat -n1 -F /etc/ldap/slapd.d 2>/dev/null | grep -c '^entryUUID'",
                    {"/tmp/config.ldif": cfg, "/tmp/data.ldif": data})
    dns, uuids = map(int, out.split())
    assert dns == live == uuids  # 예측 1 맞음: entryUUID/CSN 까지 그대로 복원 (복제 재개 가능)


def test_bulk_load_slapadd_is_much_faster_than_ldapadd(admin, ou):
    ldif = people_ldif(ou, N)
    t = time.monotonic()
    docker_exec("ldapadd", "-x", "-H", "ldap://localhost", "-D", ADMIN_DN, "-w", ADMIN_PW, input=ldif)  # Debian 의 ldapadd 엔 -q(비동기) 가 없다
    t_ldapadd = time.monotonic() - t
    assert len(search(admin, ou, "(mail=*@bulk.local)", attributes=[])) == N or wait_for(lambda: len(search(admin, ou, "(mail=*@bulk.local)", attributes=[])) == N, timeout=60, what="ldapadd 반영")
    cfg = docker_exec("slapcat", "-n0")
    base = docker_exec("slapcat", "-n1", "-s", BASE, "-a", f"(|(dc=learn)(ou={ou.split(',')[0][3:]}))")  # 부모 엔트리만 (suffix 는 dcObject+organization 이라 objectClass=domain 이 아니다)
    assert base.count("\ndn: ") + base.startswith("dn: ") == 2, base[:300]
    out = throwaway(PREP + " slapadd -n0 -F /etc/ldap/slapd.d -l /tmp/config.ldif 2>/dev/null; slapadd -q -n1 -F /etc/ldap/slapd.d -l /tmp/base.ldif;"
                    " s=$(date +%s%N); slapadd -q -n1 -F /etc/ldap/slapd.d -l /tmp/bulk.ldif 2>/dev/null; e=$(date +%s%N); echo $(( (e - s) / 1000000 ));"  # ms (이미지에 bc 없음)
                    " slapcat -n1 -F /etc/ldap/slapd.d 2>/dev/null | grep -c '^dn: uid=u'",
                    {"/tmp/config.ldif": cfg, "/tmp/base.ldif": base, "/tmp/bulk.ldif": ldif})
    t_slapadd, loaded = int(out.split()[0]) / 1000, int(out.split()[1])
    assert loaded == N
    print(f"\nldapadd {N} entries: {t_ldapadd:.2f}s, slapadd -q: {t_slapadd:.2f}s")
    assert t_slapadd * 2 < t_ldapadd  # 예측 2 맞음: 오프라인 slapadd 가 훨씬 빠르다 (프로토콜/ACL/오버레이/트랜잭션 fsync 생략)
    docker_exec("ldapdelete", "-x", "-H", "ldap://localhost", "-D", ADMIN_DN, "-w", ADMIN_PW, "-r", ou)
    admin.add(ou, ["organizationalUnit"])  # 픽스처가 지울 수 있게 다시 만든다


def test_mdb_size_and_monitor_counters(admin, config):
    maxsize = int(search(config, MDB, scope=SCOPE_BASE, attributes=["olcDbMaxSize"])[0][1]["olcDbMaxSize"][0])
    db = monitor(admin, "cn=Database 1,cn=Databases,cn=Monitor")
    assert int(db["olmMDBPagesMax"][0]) * 4096 == maxsize  # 예측 3 맞음: maxsize 는 4KB 페이지 수 상한 (mmap 크기, 파일은 sparse)
    assert int(db["olmMDBPagesUsed"][0]) < int(db["olmMDBPagesMax"][0])
    assert int(db["olmMDBEntries"][0]) == len(search(admin, BASE, attributes=[]))
    file_size = int(docker_exec("stat", "-c", "%s", "/var/lib/ldap/data.mdb"))
    assert file_size <= maxsize and int(db["olmMDBPagesUsed"][0]) * 4096 <= file_size
    before = int(monitor(admin, "cn=Search,cn=Operations,cn=Monitor")["monitorOpCompleted"][0])
    for _ in range(5):
        search(admin, PEOPLE, "(uid=alice)", attributes=[])
    after = int(monitor(admin, "cn=Search,cn=Operations,cn=Monitor")["monitorOpCompleted"][0])
    assert after - before >= 5
    cur = int(monitor(admin, "cn=Current,cn=Connections,cn=Monitor")["monitorCounter"][0])
    extra = Connection(server(), ADMIN_DN, ADMIN_PW, auto_bind=True)
    assert int(monitor(admin, "cn=Current,cn=Connections,cn=Monitor")["monitorCounter"][0]) == cur + 1
    extra.unbind()
    assert wait_for(lambda: int(monitor(admin, "cn=Current,cn=Connections,cn=Monitor")["monitorCounter"][0]) == cur, what="연결 수 복귀")


def test_auditlog_overlay_appends_ldif_of_every_change(admin, config, ou):
    ensure_module(config, "auditlog.la")
    ensure_overlay(config, "auditlog", "olcAuditlogConfig", {"olcAuditlogFile": "/var/lib/ldap/audit.ldif"})
    dn = f"cn={unique('audit')},{ou}"
    assert admin.add(dn, ["organizationalRole"], {"description": "v1"}) and admin.modify(dn, {"description": [(MODIFY_REPLACE, ["v2"])]}) and admin.delete(dn)
    log = wait_for(lambda: docker_exec("cat", "/var/lib/ldap/audit.ldif") if dn in docker_exec("cat", "/var/lib/ldap/audit.ldif") else None, what="audit.ldif")
    tail = log[log.index(f"# add "):] if f"dn: {dn}" in log else log
    assert f"# add " in tail and f"# modify " in tail and f"# delete " in tail  # 예측 4 맞음: 변경마다 LDIF 와 시각·수행자 주석
    assert f"dn: {dn}\nchangetype: add" in tail and f"dn: {dn}\nchangetype: modify\nreplace: description\ndescription: v2" in tail
    assert f"# modify 1" in tail and f"{ADMIN_DN}" in tail  # "# modify <epoch> <modifiersName>" 형식


def test_accesslog_overlay_records_changes_in_a_log_database(admin, config, ou):
    ensure_module(config, "accesslog.la")
    if not search(config, "cn=config", "(olcSuffix=cn=accesslog)", attributes=["olcDatabase"]):
        docker_exec("sh", "-c", "mkdir -p /var/lib/ldap/accesslog && chown openldap:openldap /var/lib/ldap/accesslog")
        assert config.add("olcDatabase=mdb,cn=config", ["olcDatabaseConfig", "olcMdbConfig"],
                          {"olcDatabase": "mdb", "olcSuffix": "cn=accesslog", "olcDbDirectory": "/var/lib/ldap/accesslog", "olcRootDN": "cn=accesslog",
                           "olcDbIndex": ["reqStart eq", "reqDN eq", "reqResult eq"], "olcDbMaxSize": "104857600",
                           # 함정: olcAccess 가 없는 DB 는 frontend 의 규칙(rootDSE/Subschema 만 read) 으로 떨어져 아무도 못 읽는다 (base 검색도 32)
                           "olcAccess": f'{{0}}to * by dn.exact="{ADMIN_DN}" read by * none'}), config.result
    ensure_overlay(config, "accesslog", "olcAccessLogConfig", {"olcAccessLogDB": "cn=accesslog", "olcAccessLogOps": "writes", "olcAccessLogSuccess": "TRUE",
                                                               "olcAccessLogPurge": "07+00:00 01+00:00"})
    dn = f"cn={unique('acc')},{ou}"
    assert admin.add(dn, ["organizationalRole"], {"description": "v1"}) and admin.modify(dn, {"description": [(MODIFY_REPLACE, ["v2"])]}), admin.result
    assert not admin.add(dn, ["organizationalRole"])  # 실패(68) 는 Success 만 기록할 땐 빠진다
    rows = wait_for(lambda: search(admin, "cn=accesslog", f"(reqDN={dn})", attributes=["reqType", "reqMod", "reqResult", "reqAuthzID", "reqEntryUUID"]) or None, what="accesslog")
    types = [a["reqType"][0] for _, a in sorted(rows)]
    assert types == ["add", "modify"]  # 예측 5 맞음
    mod = [a for _, a in rows if a["reqType"] == ["modify"]][0]
    mods = [v.decode() if isinstance(v, bytes) else v for v in mod["reqMod"]]  # reqMod 는 octetString 이라 ldap3 가 bytes 로 준다
    assert "description:= v2" in mods and any(m.startswith("modifiersName:= ") for m in mods)  # 운영 속성 변경도 같이 기록
    assert mod["reqAuthzID"] == [ADMIN_DN] and mod["reqResult"] == [0]
    assert search(admin, "cn=accesslog", scope=SCOPE_BASE, attributes=["contextCSN"])[0][1]["contextCSN"]  # delta-syncrepl 의 재료
    assert search(admin, "cn=accesslog", f"(&(reqDN={dn})(reqResult=68))", attributes=[]) == []


def test_idle_timeout_closes_quiet_connections(config):
    assert config.modify("cn=config", {"olcIdleTimeout": [(MODIFY_REPLACE, ["2"])]}), config.result
    try:
        conn = Connection(server(), ADMIN_DN, ADMIN_PW, auto_bind=True)
        assert conn.search(PEOPLE, "(uid=alice)", attributes=[])
        time.sleep(4)
        with pytest.raises(LDAPException):  # 예측 6 맞음: 서버가 끊어 SYNC 연결은 다음 연산에서 예외
            conn.search(PEOPLE, "(uid=alice)", attributes=[])
        busy = Connection(server(), ADMIN_DN, ADMIN_PW, auto_bind=True)
        for _ in range(4):
            time.sleep(1)
            assert busy.search(PEOPLE, "(uid=alice)", attributes=[])  # 활동이 있으면 유지
        busy.unbind()
    finally:
        assert config.modify("cn=config", {"olcIdleTimeout": [(MODIFY_REPLACE, ["0"])]}), config.result
