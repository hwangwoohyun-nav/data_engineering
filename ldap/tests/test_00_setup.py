"""notes/00-setup.md 의 증거: 서버 구성 요소(rootDSE, cn=config, cn=Monitor, 시드 DIT), ldap3 와 CLI 의 대응, 디스크 파일."""
import re
import subprocess
import uuid

import ldap3
import pytest
from ldap3 import BASE as SCOPE_BASE
from ldap3 import LEVEL, SUBTREE, Connection

from conftest import (ADMIN_DN, ADMIN_PW, BASE, CONFIG_DN, GROUPS, PEOPLE, SERVICES, USER_PW, attrs, bind, docker_exec,
                      docker_logs, monitor, search, server, try_bind, user_dn, wait_for)

STARTTLS = "1.3.6.1.4.1.1466.20037"
PASSWORD_MODIFY = "1.3.6.1.4.1.4203.1.11.1"
WHOAMI = "1.3.6.1.4.1.4203.1.11.3"
PAGED_RESULTS = "1.2.840.113556.1.4.319"


def test_root_dse_is_readable_anonymously_and_lists_contexts(ldap_server):
    anon = bind(srv=ldap_server)
    assert anon.search("", "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["*", "+"])
    dse = attrs(anon)
    assert BASE in dse["namingContexts"]  # 15장이 cn=accesslog 를 더한다
    assert dse["configContext"] == ["cn=config"]
    assert dse["monitorContext"] == ["cn=Monitor"]
    assert dse["subschemaSubentry"] == ["cn=Subschema"]
    assert dse["supportedLDAPVersion"] == [3]  # ldap3 가 스키마(INTEGER) 로 int 변환
    assert {STARTTLS, PASSWORD_MODIFY, WHOAMI} <= set(dse["supportedExtension"])
    assert PAGED_RESULTS in dse["supportedControl"]
    assert "vendorName" not in dse  # OpenLDAP 은 rootDSE 에 vendorName/vendorVersion 을 넣지 않는다
    anon.unbind()


def test_server_info_and_schema_come_from_root_dse_and_subschema(ldap_server, admin):
    info = ldap_server.info
    assert BASE in info.naming_contexts  # 15장 뒤엔 cn=accesslog 도
    assert info.vendor_name is None or info.vendor_name == []  # 예측 1 틀림: 빈 값
    assert STARTTLS in {e[0] for e in info.supported_extensions}
    schema = ldap_server.schema
    assert {"inetOrgPerson", "posixAccount", "groupOfNames", "organizationalUnit"} <= set(schema.object_classes)
    person = schema.object_classes["inetOrgPerson"]
    assert person.superior == ["organizationalPerson"]
    assert "mail" in person.may_contain
    assert "uid" in schema.attribute_types


def test_seed_dit(admin):
    top = [dn for dn, _ in search(admin, BASE, scope=LEVEL, attributes=["ou"]) if "ou=learn-" not in dn]  # 다른 모듈의 실험 ou 제외
    assert sorted(top) == sorted([GROUPS, PEOPLE, SERVICES, f"ou=policies,{BASE}"])
    people = search(admin, PEOPLE, "(objectClass=inetOrgPerson)", attributes=["uid", "cn", "uidNumber"])
    assert sorted(a["uid"][0] for _, a in people) == ["alice", "bob", "carol", "dave"]
    groups = search(admin, GROUPS, "(objectClass=groupOfNames)", attributes=["member"])
    assert {dn.split(",")[0] for dn, _ in groups} == {"cn=data-eng", "cn=analysts", "cn=admins"}
    posix = search(admin, GROUPS, "(objectClass=posixGroup)", attributes=["memberUid"])
    assert len(posix) == 2
    svc = search(admin, SERVICES, "(objectClass=simpleSecurityObject)", attributes=["cn"])
    assert len(svc) == 4  # svc-grafana/svc-trino/svc-etl/replicator


def test_bind_as_user_and_wrong_password(ldap_server):
    ok, result = try_bind(user_dn("alice"), USER_PW)
    assert ok and result["whoami"] == f"dn:{user_dn('alice')}"
    ok, result = try_bind(user_dn("alice"), "wrong")
    assert not ok and result["description"] == "invalidCredentials" and result["result"] == 49
    ok, result = try_bind(user_dn("nobody"), USER_PW)
    assert not ok and result["result"] == 49  # 없는 DN 도 같은 코드 (계정 존재를 노출하지 않는다)


def test_dn_with_empty_password_is_refused_by_client_and_server(ldap_server):
    # 예측 4 절반만 맞음: ldap3 는 빈 비밀번호를 보내지도 않고 클라이언트에서 막는다 (LDAPPasswordIsMandatoryError)
    with pytest.raises(ldap3.core.exceptions.LDAPPasswordIsMandatoryError):
        try_bind(user_dn("alice"), "")
    # 서버도 기본값(olcAllows 에 bind_anon_cred 없음) 에서 unauthenticated bind(DN + 빈 비밀번호) 를 53 으로 거부한다
    r = subprocess.run(["docker", "exec", "learn-ldap", "ldapwhoami", "-x", "-H", "ldap://localhost",
                        "-D", user_dn("alice"), "-w", ""], capture_output=True, text=True)
    assert r.returncode == 53 and "unauthenticated bind (DN with no password) disallowed" in r.stderr
    # user 없이 bind 하면 anonymous: 성공하지만 whoami 는 빈 문자열
    ok, result = try_bind(None, None)
    assert ok and result["whoami"] in ("", None)  # ldap3 는 빈 whoami 응답을 None 으로


def test_cn_config_tree(config):
    dbs = search(config, "cn=config", "(objectClass=olcDatabaseConfig)", scope=LEVEL,
                 attributes=["olcDatabase", "olcSuffix", "olcRootDN", "olcRootPW"])
    by_name = {a["olcDatabase"][0]: a for _, a in dbs}
    assert {"{-1}frontend", "{0}config", "{1}mdb", "{2}monitor"} <= set(by_name)  # 15장이 cn=accesslog DB 를 더한다
    assert by_name["{1}mdb"]["olcSuffix"] == [BASE]
    assert by_name["{1}mdb"]["olcRootDN"] == [ADMIN_DN]
    assert by_name["{1}mdb"]["olcRootPW"][0].startswith(b"{SSHA}")  # 스키마에 없는 속성은 bytes  # slappasswd 기본 해시
    assert by_name["{0}config"]["olcRootDN"] == [CONFIG_DN]
    assert by_name["{0}config"]["olcSuffix"] == []  # ldap3 return_empty_attributes=True: 요청한 속성이 없으면 빈 리스트
    mods = search(config, "cn=config", "(objectClass=olcModuleList)", attributes=["olcModuleLoad"])
    assert {"back_mdb.la", "back_monitor.la"} <= {m.split("}")[-1] for m in mods[0][1]["olcModuleLoad"]}  # 뒤 장이 오버레이 모듈을 더 싣는다
    schemas = search(config, "cn=schema,cn=config", "(objectClass=olcSchemaConfig)", scope=LEVEL, attributes=["cn"])
    assert {"core", "cosine", "inetorgperson", "nis"} <= {a["cn"][0].split("}")[-1] for _, a in schemas}


def test_directory_admin_cannot_read_cn_config_but_config_admin_cannot_read_directory(admin, config):
    # 두 rootdn 은 서로 다른 데이터베이스의 관리자다. 권한 밖의 base 는 noSuchObject(32) 로 보인다 (존재 자체를 숨긴다)
    assert not admin.search("cn=config", "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["cn"])
    assert admin.result["description"] == "noSuchObject"
    assert config.search(BASE, "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["dc"])  # ACL {1}to * by * read
    assert config.search(user_dn("alice"), "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["userPassword", "mail"])
    assert attrs(config) == {"userPassword": [], "mail": ["alice@learn.local"]}  # config rootdn 도 디렉터리에선 일반 사용자: 비밀번호는 안 보인다


def test_monitor_backend_counts_connections(admin, ldap_server):
    # monitor 속성(monitorCounter 등) 은 cn=Subschema 에 없어 ldap3 가 이름 지정을 거부하고 운영 속성이라 "*" 에도 안 온다 → "*"+"+" (conftest.monitor)
    before = int(monitor(admin, "cn=Current,cn=Connections,cn=Monitor")["monitorCounter"][0])
    extra = bind(srv=ldap_server)
    assert int(monitor(admin, "cn=Current,cn=Connections,cn=Monitor")["monitorCounter"][0]) == before + 1
    extra.unbind()
    wait_for(lambda: int(monitor(admin, "cn=Current,cn=Connections,cn=Monitor")["monitorCounter"][0]) == before,
             what="연결 감소")
    ops = search(admin, "cn=Operations,cn=Monitor", scope=LEVEL, attributes=["*", "+"])
    names = {dn.split(",")[0] for dn, _ in ops}
    assert {"cn=Bind", "cn=Search", "cn=Add", "cn=Modify"} <= names
    assert int(dict(ops)["cn=Search,cn=Operations,cn=Monitor"]["monitorOpCompleted"][0]) > 0


def test_monitor_is_hidden_from_anonymous_and_users(ldap_server):
    anon = bind(srv=ldap_server)
    assert not anon.search("cn=Monitor", "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["*"])
    assert anon.result["description"] == "noSuchObject"  # 예측 2 틀림: 50 이 아니라 32
    alice = bind(user_dn("alice"), USER_PW, srv=ldap_server)
    assert not alice.search("cn=Monitor", "(objectClass=*)", search_scope=SCOPE_BASE, attributes=["*"])
    assert alice.result["description"] == "noSuchObject"
    anon.unbind(); alice.unbind()


def test_cli_ldapsearch_matches_ldap3(admin):
    out = docker_exec("ldapsearch", "-x", "-LLL", "-H", "ldap://localhost", "-D", ADMIN_DN, "-w", ADMIN_PW,
                      "-b", PEOPLE, "(uid=alice)", "mail", "uidNumber")
    assert "dn: uid=alice,ou=people,dc=learn,dc=local" in out
    assert "mail: alice@learn.local" in out and "uidNumber: 10001" in out
    rows = search(admin, PEOPLE, "(uid=alice)", attributes=["mail", "uidNumber"])
    assert rows[0][1] == {"mail": ["alice@learn.local"], "uidNumber": [10001]}  # ldap3 는 스키마로 INTEGER 를 int 로 바꾼다


def test_ldapi_sasl_external_as_root_manages_cn_config():
    # 컨테이너 안 root 의 ldapi 연결은 peercred (uid 0) 로 인증되고 config DB ACL 이 manage 를 준다 → 비밀번호 없이 설정을 읽는다
    out = docker_exec("ldapsearch", "-Y", "EXTERNAL", "-H", "ldapi:///", "-LLL", "-Q", "-b", "cn=config",
                      "-s", "base", "olcLogLevel")
    assert "olcLogLevel: stats" in out
    who = docker_exec("ldapwhoami", "-Y", "EXTERNAL", "-H", "ldapi:///", "-Q")
    assert who.strip() == "dn:gidNumber=0+uidNumber=0,cn=peercred,cn=external,cn=auth"


def test_slapcat_dumps_while_running_and_files_on_disk(admin):
    out = docker_exec("slapcat", "-n", "1")
    dns = re.findall(r"^dn::? (.*)$", out, re.M)  # 특수 문자 DN 은 "dn::" base64
    assert len(dns) == len(search(admin, BASE, attributes=[]))
    assert "entryUUID:" in out and "entryCSN:" in out  # 운영 속성까지 포함 (백업용)
    cfg = docker_exec("slapcat", "-n", "0")
    assert "dn: olcDatabase={1}mdb,cn=config" in cfg
    files = docker_exec("ls", "/var/lib/ldap").split()
    assert {"data.mdb", "lock.mdb"} <= set(files)
    cfgfiles = docker_exec("ls", "/etc/ldap/slapd.d/cn=config").split()
    assert "olcDatabase={1}mdb.ldif" in cfgfiles  # cn=config 는 LDIF 파일 트리로 저장된다


def test_stats_log_records_each_operation(admin):
    marker = f"learn-marker-{uuid.uuid4().hex}"
    admin.search(PEOPLE, f"(cn={marker})", attributes=[])
    logs = wait_for(lambda: docker_logs("20s") if marker in docker_logs("20s") else None, what="stats 로그")
    line = next(l for l in logs.splitlines() if marker in l)
    assert re.search(r"conn=\d+ op=\d+ SRCH base=\"ou=people,dc=learn,dc=local\" scope=2", line)
    assert "SEARCH RESULT" in logs and "nentries=0" in logs


def test_ldaps_listener_is_open(ldap_server):
    from ldap3 import Tls
    import ssl
    srv = server(port=13896, use_ssl=True, tls=Tls(validate=ssl.CERT_NONE))
    conn = bind(ADMIN_DN, ADMIN_PW, srv=srv)
    assert conn.extend.standard.who_am_i() == f"dn:{ADMIN_DN}"
    conn.unbind()
