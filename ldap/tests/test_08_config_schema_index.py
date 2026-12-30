"""notes/08-config-schema-index.md 의 증거: cn=config 온라인 변경과 영속, 틀린 설정 거부, 커스텀 스키마, 인덱스 추가와 자동 재색인."""
import pytest
from ldap3 import BASE as SCOPE_BASE
from ldap3 import LEVEL, MODIFY_ADD, MODIFY_DELETE, MODIFY_REPLACE

from conftest import (ADMIN_DN, ADMIN_PW, MDB, USER_PW, bind, docker_exec, docker_logs, restart_server, search, unique, user_dn, wait_for)

FRONTEND = "olcDatabase={-1}frontend,cn=config"
SCHEMA = "cn=learn,cn=schema,cn=config"
OID = "1.3.6.1.4.1.99999"  # 학습용 임의 arc. 실제로는 IANA PEN 을 받아 자기 arc 아래에 만든다
ATTR_TEAM = f"( {OID}.1.1 NAME 'learnTeamCode' DESC 'team code' EQUALITY caseIgnoreMatch SUBSTR caseIgnoreSubstringsMatch SYNTAX 1.3.6.1.4.1.1466.115.121.1.15 SINGLE-VALUE )"
ATTR_SLACK = f"( {OID}.1.2 NAME 'learnSlackId' EQUALITY caseExactIA5Match SYNTAX 1.3.6.1.4.1.1466.115.121.1.26 )"
OC_PERSON = f"( {OID}.2.1 NAME 'learnPerson' DESC 'learn extras' SUP top AUXILIARY MAY ( learnTeamCode $ learnSlackId ) )"


def frontend(config, attr):
    return search(config, FRONTEND, scope=SCOPE_BASE, attributes=[attr])[0][1][attr]


@pytest.fixture(scope="module")
def many(admin, ou):
    for i in range(600):
        assert admin.add(f"cn=i{i:04d},{ou}", ["inetOrgPerson"], {"sn": "i", "mail": f"i{i:04d}@idx.local"}), admin.result
    return ou


def test_config_tree_is_ldif_files_on_disk(config):
    files = docker_exec("ls", "/etc/ldap/slapd.d/cn=config").split()
    assert {"olcDatabase={-1}frontend.ldif", "olcDatabase={1}mdb.ldif", "cn=schema.ldif", "cn=module{0}.ldif"} <= set(files)
    overlays = docker_exec("ls", "/etc/ldap/slapd.d/cn=config/olcDatabase={1}mdb").split()
    assert "olcOverlay={0}memberof.ldif" in overlays
    core = search(config, "cn=schema,cn=config", "(cn={0}core)", scope=LEVEL, attributes=["olcObjectClasses"])[0][1]["olcObjectClasses"]
    assert any(v.startswith("{") and "NAME 'person'" in v for v in core)  # 스키마도 그냥 엔트리의 다중값 속성


def test_online_change_applies_immediately(config, many):
    assert frontend(config, "olcSizeLimit") == ["500"]
    alice = bind(user_dn("alice"), USER_PW)
    alice.search(many, "(objectClass=inetOrgPerson)", attributes=[])
    assert alice.result["result"] == 4 and len(alice.entries) == 500
    assert config.modify(FRONTEND, {"olcSizeLimit": [(MODIFY_REPLACE, ["1000"])]}), config.result
    try:
        alice.search(many, "(objectClass=inetOrgPerson)", attributes=[])
        assert alice.result["result"] == 0 and len(alice.entries) == 600  # 예측 1 맞음: 재시작 없이 즉시
        assert "olcSizeLimit: 1000" in docker_exec("cat", "/etc/ldap/slapd.d/cn=config/olcDatabase={-1}frontend.ldif")  # 디스크에도 바로 기록
    finally:
        assert config.modify(FRONTEND, {"olcSizeLimit": [(MODIFY_REPLACE, ["500"])]}), config.result
    alice.unbind()


def test_invalid_values_are_rejected_atomically(config):
    before = search(config, "cn=config", scope=SCOPE_BASE, attributes=["olcLogLevel"])[0][1]["olcLogLevel"]
    assert not config.modify("cn=config", {"olcLogLevel": [(MODIFY_REPLACE, ["bogus"])]})
    assert config.result["result"] == 80 and "unknown level" in config.result["message"]  # 예측 2 맞음
    assert search(config, "cn=config", scope=SCOPE_BASE, attributes=["olcLogLevel"])[0][1]["olcLogLevel"] == before
    assert not config.modify(FRONTEND, {"olcSizeLimit": [(MODIFY_REPLACE, ["lots"])]})
    assert config.result["result"] == 80
    assert not config.modify(MDB, {"olcDbIndex": [(MODIFY_ADD, ["noSuchAttr eq"])]})
    assert config.result["result"] == 80 and 'index attribute "noSuchAttr" undefined' in config.result["message"]
    assert not config.add("olcDatabase={9}mdb,cn=config", ["olcDatabaseConfig", "olcMdbConfig"], {"olcDbDirectory": "/nope", "olcSuffix": "dc=x"})
    assert config.result["result"] in (80, 53)  # 디렉터리가 없으면 DB 를 열 수 없다


def test_custom_schema_added_online(config, admin, ou):
    if not search(config, "cn=schema,cn=config", "(cn={*}learn)", scope=LEVEL, attributes=["cn"]):
        assert config.add(SCHEMA, ["olcSchemaConfig"], {"olcAttributeTypes": [ATTR_TEAM, ATTR_SLACK], "olcObjectClasses": [OC_PERSON]}), config.result
    schema_dn = search(config, "cn=schema,cn=config", "(cn={*}learn)", scope=LEVEL, attributes=["cn"])[0][0]
    assert schema_dn != SCHEMA and schema_dn.startswith("cn={")  # 서버가 순서 번호를 RDN 에 붙인다 (cn={5}learn): 이후엔 그 DN 으로
    admin.server.get_info_from_server(admin)
    assert admin.server.schema.object_classes["learnPerson"].kind == "AUXILIARY"
    assert admin.server.schema.attribute_types["learnTeamCode"].single_value
    dn = f"uid=schema-user,{ou}"
    assert admin.add(dn, ["inetOrgPerson", "learnPerson"], {"sn": "s", "cn": "s", "uid": "schema-user", "learnTeamCode": "DATA", "learnSlackId": "U123"}), admin.result
    assert search(admin, ou, "(learnTeamCode=data)", attributes=["learnSlackId"])[0][1]["learnSlackId"] == ["U123"]  # caseIgnore
    assert search(admin, ou, "(learnSlackId=u123)", attributes=[]) == []  # caseExactIA5
    assert not admin.modify(dn, {"learnTeamCode": [(MODIFY_ADD, ["ETL"])]}) and admin.result["result"] == 19  # SINGLE-VALUE
    # 없는 속성을 참조하는 objectClass 는 거부, 스키마 엔트리 삭제는 불가
    bad = f"( {OID}.2.9 NAME 'learnBad' SUP top AUXILIARY MAY ( noSuchAttribute ) )"
    assert not config.modify(schema_dn, {"olcObjectClasses": [(MODIFY_ADD, [bad])]})
    assert config.result["result"] == 80 and "AttributeType not found" in config.result["message"]  # 예측 3 맞음
    assert not config.delete(schema_dn)
    assert config.result["result"] == 53 and config.result["description"] == "unwillingToPerform"
    # 함정: 쓰이는 중인 속성 정의를 지우는 것은 "허용" 된다 → 디스크의 설정이 깨져 slapcat -n0 / 재시작이 실패한다. 곧바로 되돌린다
    stored = next(v for v in search(config, schema_dn, scope=SCOPE_BASE, attributes=["olcAttributeTypes"])[0][1]["olcAttributeTypes"] if "learnTeamCode" in v)
    assert config.modify(schema_dn, {"olcAttributeTypes": [(MODIFY_DELETE, [stored])]}), config.result  # 저장된 {n} 접두사 값으로 지운다
    try:
        broken = docker_exec("sh", "-c", "slapcat -n0 2>&1 >/dev/null; true")
        assert 'AttributeType not found: "learnTeamCode"' in broken and "bad configuration file" in broken
    finally:
        assert config.modify(schema_dn, {"olcAttributeTypes": [(MODIFY_ADD, [ATTR_TEAM])]}), config.result
    docker_exec("sh", "-c", "slapcat -n0 >/dev/null")  # 복구됨
    assert search(admin, ou, "(learnTeamCode=data)", attributes=[])  # 데이터는 그대로


def test_adding_index_reindexes_existing_entries(config, admin, many):
    indexed = search(config, MDB, scope=SCOPE_BASE, attributes=["olcDbIndex"])[0][1]["olcDbIndex"]
    assert not any(v.split("}")[-1].startswith("mail") for v in indexed)
    marker = unique("before")
    admin.search(many, f"(mail={marker})", attributes=[])
    logs = wait_for(lambda: docker_logs("20s") if marker in docker_logs("20s") else None, what="검색 로그")
    assert "(mail) not indexed" in logs
    assert config.modify(MDB, {"olcDbIndex": [(MODIFY_ADD, ["mail eq,sub"])]}), config.result
    try:
        def indexed_now():
            m = unique("after")
            admin.search(many, f"(mail={m})", attributes=[])
            l = wait_for(lambda: docker_logs("10s") if m in docker_logs("10s") else None, what="검색 로그")
            line_block = l[l.index(m):]
            return "(mail) not indexed" not in line_block[:2000]
        wait_for(indexed_now, timeout=30, interval=1, what="자동 재색인")  # 예측 4 맞음: 기존 600 엔트리도 색인된다
        assert search(admin, many, "(mail=i0599@idx.local)", attributes=[])[0][0] == f"cn=i0599,{many}"
        assert len(search(admin, many, "(mail=i05*)", attributes=[])) == 100  # sub 인덱스
        files = docker_exec("ls", "/etc/ldap/slapd.d/cn=config")
        assert "olcDbIndex: mail eq,sub" in docker_exec("cat", "/etc/ldap/slapd.d/cn=config/olcDatabase={1}mdb.ldif")
    finally:
        assert config.modify(MDB, {"olcDbIndex": [(MODIFY_DELETE, ["mail eq,sub"])]}), config.result
    marker = unique("removed")
    admin.search(many, f"(mail={marker})", attributes=[])
    logs = wait_for(lambda: docker_logs("20s") if marker in docker_logs("20s") else None, what="검색 로그")
    assert "(mail) not indexed" in logs[logs.index(marker):]


def test_config_backup_and_changes_survive_restart(config, admin):
    assert config.modify(FRONTEND, {"olcSizeLimit": [(MODIFY_REPLACE, ["700"])]}), config.result
    try:
        dump = docker_exec("slapcat", "-n", "0")
        assert "olcSizeLimit: 700" in dump and "olcRootPW:: " in dump  # 설정 백업엔 (base64 된) rootpw 해시도 들어간다
        restart_server()
        assert frontend(config, "olcSizeLimit") == ["700"]  # 예측 1 맞음: 영속 (RESTARTABLE 전략이 다시 붙는다)
        assert search(admin, user_dn("alice"), scope=SCOPE_BASE, attributes=["uid"])[0][1]["uid"] == ["alice"]
    finally:
        assert config.modify(FRONTEND, {"olcSizeLimit": [(MODIFY_REPLACE, ["500"])]}), config.result
