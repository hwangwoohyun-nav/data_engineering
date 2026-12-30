"""11. Kafka SASL/GSSAPI: 브로커 JAAS keytab(kafka/localhost) 과 kafka-python sasl_mechanism=GSSAPI, 서비스 프린시펄은 bootstrap 호스트 이름(sasl_kerberos_domain_name/sasl_kerberos_name 으로 덮기), 프린시펄 → 사용자 이름 규칙(principal.to.local.rules, DEFAULT) 과 StandardAuthorizer ACL, 티켓 만료: 재인증 없는 리스너는 기존 연결 유지·KIP-368 재인증 리스너는 끊김 → kinit 으로 복구."""
import logging
import os
import re
import time
import uuid
from contextlib import contextmanager

import gssapi
import pytest
from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka import errors as kerr
from kafka.admin import ACL, ACLFilter, ACLOperation, ACLPermissionType, ACLResourcePatternType, NewTopic, ResourcePattern, ResourcePatternFilter, ResourceType

from conftest import ADMIN, ADMIN_PASSWORD, CONTAINER, HOST, LOCAL_DIR, REALM, USER_PASSWORD, _tcp_open, cli, docker_exec, docker_logs, klist

KAFKA_CONTAINER, PORT, REAUTH_PORT = "learn-kdc-kafka", 19490, 19491
SERVICE = f"kafka/localhost@{REALM}"


def base(port=PORT, **kw):
    # bootstrap_timeout_ms 기본 30초: 인증 실패는 전부 "Unable to bootstrap" 타임아웃으로 끝나므로 짧게 준다
    return {"bootstrap_servers": f"localhost:{port}", "security_protocol": "SASL_PLAINTEXT", "sasl_mechanism": "GSSAPI", "sasl_kerberos_service_name": "kafka", "request_timeout_ms": 10000, "bootstrap_timeout_ms": 3000, **kw}


@contextmanager
def ccache(name):
    """kafka-python 은 연결마다 기본 캐시(KRB5CCNAME) 로 gssapi 컨텍스트를 만든다 → 환경 변수로 사용자를 바꾼다."""
    saved, os.environ["KRB5CCNAME"] = os.environ.get("KRB5CCNAME"), name
    try:
        yield
    finally:
        os.environ["KRB5CCNAME"] = saved


@pytest.fixture(scope="module")
def kafka(kdc, tgt):
    if not _tcp_open(HOST, PORT) or not (LOCAL_DIR / "kafka" / "kafka.keytab").exists():
        pytest.skip(f"SASL/GSSAPI Kafka 가 없다: scripts/kafka-keytab.sh && docker compose --profile kafka up -d --wait kafka (127.0.0.1:{PORT})")
    return KAFKA_CONTAINER


@pytest.fixture(scope="module")
def admin_cc(kafka, tmp_path_factory):
    """admin/admin@LEARN.LOCAL → DEFAULT 규칙으로 'admin' = super.users. 토픽/ACL 관리용."""
    cc = f"FILE:{tmp_path_factory.mktemp('admin') / 'cc'}"
    cli("kinit", ADMIN, env={"KRB5CCNAME": cc}, input=ADMIN_PASSWORD + "\n")
    return cc


@pytest.fixture(scope="module")
def bob_cc(kafka, tmp_path_factory):
    cc = f"FILE:{tmp_path_factory.mktemp('bob') / 'cc'}"
    cli("kinit", "bob", env={"KRB5CCNAME": cc}, input=USER_PASSWORD + "\n")
    return cc


@pytest.fixture
def topic(admin_cc):
    name = f"learn-11-{uuid.uuid4().hex[:8]}"
    with ccache(admin_cc):
        admin = KafkaAdminClient(**base())
        admin.create_topics([NewTopic(name, 1, 1)])
    yield name
    with ccache(admin_cc):
        admin.delete_acls([ACLFilter(None, None, ACLOperation.ANY, ACLPermissionType.ANY, ResourcePatternFilter(ResourceType.ANY, name, ACLResourcePatternType.ANY))])
        admin.delete_acls([ACLFilter(None, None, ACLOperation.ANY, ACLPermissionType.ANY, ResourcePatternFilter(ResourceType.GROUP, "g-" + name, ACLResourcePatternType.LITERAL))])
        admin.delete_topics([name])
        admin.close()


def authorizer_log():
    return docker_exec(KAFKA_CONTAINER, "cat", "/opt/kafka/logs/kafka-authorizer.log").stdout


def allow(admin, principal, op, rtype, name):
    r = admin.create_acls([ACL(principal, "*", op, ACLPermissionType.ALLOW, ResourcePattern(rtype, name))])
    assert r["failed"] == []


def test_gssapi_authentication(kafka, caplog):
    caplog.set_level(logging.INFO, logger="kafka.net.connection")
    # TGT 만으로 SASL/GSSAPI 핸드셰이크: 클라이언트가 kafka/localhost 서비스 티켓을 받아 브로커에 보낸다
    admin = KafkaAdminClient(**base())
    assert admin.describe_cluster()["cluster_id"]
    admin.close()
    assert f"Authenticated as alice@{REALM} to {SERVICE} via SASL / GSSAPI" in caplog.text
    assert SERVICE in klist(os.environ["KRB5CCNAME"])
    assert re.search(rf"TGS_REQ .*ISSUE: .* alice@{REALM} for {re.escape(SERVICE)}", docker_logs(CONTAINER, since="20s"))
    # 서비스 프린시펄 = sasl_kerberos_service_name + '/' + bootstrap 의 호스트 문자열. IP 로 붙으면 kafka/127.0.0.1 을 찾는다
    caplog.clear()
    with pytest.raises(kerr.KafkaTimeoutError, match="Unable to bootstrap"):
        KafkaAdminClient(**base(bootstrap_servers=f"{HOST}:{PORT}"))
    assert f"Server kafka/{HOST}@{REALM} not found in Kerberos database" in caplog.text
    # 호스트 이름만 덮거나(sasl_kerberos_domain_name) 프린시펄 전체를 주면(sasl_kerberos_name) IP 로도 된다
    KafkaAdminClient(**base(bootstrap_servers=f"{HOST}:{PORT}", sasl_kerberos_domain_name="localhost")).close()
    KafkaAdminClient(**base(bootstrap_servers=f"{HOST}:{PORT}", sasl_kerberos_name=gssapi.Name(SERVICE, gssapi.NameType.kerberos_principal))).close()
    # 실패들은 모두 "Unable to bootstrap" 으로 뭉뚱그려지고 진짜 이유는 kafka.net 로그에 있다
    caplog.clear()
    with ccache("FILE:/nonexistent"), pytest.raises(kerr.KafkaTimeoutError, match="Unable to bootstrap"):
        KafkaAdminClient(**base())
    assert "No Kerberos credentials available (default cache: FILE:/nonexistent)" in caplog.text
    caplog.clear()
    with pytest.raises(kerr.KafkaTimeoutError, match="Unable to bootstrap"):
        KafkaAdminClient(**base(sasl_kerberos_service_name="other"))
    assert f"Server other/localhost@{REALM} not found in Kerberos database" in caplog.text
    # 브로커가 GSSAPI 만 켰으므로 PLAIN 핸드셰이크는 연결이 끊긴다
    caplog.clear()
    with pytest.raises(kerr.KafkaTimeoutError, match="Unable to bootstrap"):
        KafkaAdminClient(**base(sasl_mechanism="PLAIN", sasl_plain_username="x", sasl_plain_password="y"))
    assert "socket disconnected" in caplog.text
    assert "Failed authentication with" in docker_exec(KAFKA_CONTAINER, "tail", "-n", "200", "/opt/kafka/logs/server.log").stdout and "(Unsupported SASL mechanism PLAIN)" in docker_exec(KAFKA_CONTAINER, "tail", "-n", "200", "/opt/kafka/logs/server.log").stdout


def test_acls_and_principal_mapping(kafka, topic, admin_cc, bob_cc):
    # allow.everyone.if.no.acl.found=false: ACL 없는 alice 는 토픽을 볼 수도(DESCRIBE) 쓸 수도 없다
    with pytest.raises(kerr.TopicAuthorizationFailedError):
        KafkaProducer(**base()).send(topic, b"x").get(timeout=10)
    assert f"Principal = User:alice is Denied operation = DESCRIBE from host = " in authorizer_log()
    # ACL 은 Kerberos 프린시펄이 아니라 매핑된 사용자 이름(User:alice) 기준. admin/admin@LEARN.LOCAL 도 DEFAULT 규칙으로 'admin'(super.users) 이 된다
    with ccache(admin_cc):
        admin = KafkaAdminClient(**base())
        for op in (ACLOperation.WRITE, ACLOperation.DESCRIBE):
            allow(admin, "User:alice", op, ResourceType.TOPIC, topic)
        # bob@LEARN.LOCAL 은 principal.to.local.rules 로 'robert' 다: ACL 도 User:robert 에 준다
        for op in (ACLOperation.READ, ACLOperation.DESCRIBE):
            allow(admin, "User:robert", op, ResourceType.TOPIC, topic)
        allow(admin, "User:robert", ACLOperation.READ, ResourceType.GROUP, "g-" + topic)
        acls = admin.describe_acls(ACLFilter(None, None, ACLOperation.ANY, ACLPermissionType.ANY, ResourcePatternFilter(ResourceType.TOPIC, topic, ACLResourcePatternType.LITERAL)))[0]
        assert {(a.principal, a.operation.name) for a in acls} == {("User:alice", "WRITE"), ("User:alice", "DESCRIBE"), ("User:robert", "READ"), ("User:robert", "DESCRIBE")}
        admin.close()
    p = KafkaProducer(**base())
    assert p.send(topic, b"hello").get(timeout=10).offset == 0
    p.close()
    with ccache(bob_cc):
        # kafka-python 3 의 producer 는 기본 멱등(idempotent) 이라 먼저 InitProducerId 에서 클러스터 권한(IDEMPOTENT_WRITE) 에 걸린다
        with pytest.raises(kerr.KafkaError, match="ClusterAuthorizationFailedError"):
            KafkaProducer(**base()).send(topic, b"x").get(timeout=10)
        with pytest.raises(kerr.TopicAuthorizationFailedError):
            KafkaProducer(enable_idempotence=False, **base()).send(topic, b"x").get(timeout=10)
        assert f"Principal = User:robert is Denied operation = WRITE from host = " in authorizer_log()
        c = KafkaConsumer(topic, group_id="g-" + topic, auto_offset_reset="earliest", consumer_timeout_ms=5000, **base())
        assert [m.value for m in c] == [b"hello"]
        c.close()
    assert re.search(rf"Principal = User:robert is Allowed operation = READ from host = .* on resource = Topic:LITERAL:{topic}", authorizer_log()) is None  # Allowed 는 기본 로그 레벨(INFO) 에 안 남는다


def test_ticket_expiry_and_reauth(kafka, topic, admin_cc, tmp_path, caplog):
    caplog.set_level(logging.DEBUG, logger="kafka.net.connection")
    with ccache(admin_cc):
        admin = KafkaAdminClient(**base())
        for op in (ACLOperation.WRITE, ACLOperation.DESCRIBE):
            allow(admin, "User:alice", op, ResourceType.TOPIC, topic)
        admin.close()
    short = f"FILE:{tmp_path / 'short'}"
    with ccache(short):
        cli("kinit", "-l", "25s", "alice", input=USER_PASSWORD + "\n")
        t0 = time.monotonic()
        plain = KafkaProducer(**base())          # connections.max.reauth.ms=0: 인증은 연결할 때 한 번
        reauth = KafkaProducer(**base(REAUTH_PORT))  # 10초마다 SASL 재인증 (KIP-368)
        assert plain.send(topic, b"a").get(timeout=10).offset == 0
        assert reauth.send(topic, b"b").get(timeout=10).offset == 1
        assert re.search(r"Scheduling SASL re-authentication in \d+\.\d+s \(session_lifetime_ms=10000\)", caplog.text)
        time.sleep(max(0, 12 - (time.monotonic() - t0)))
        assert reauth.send(topic, b"c").get(timeout=10).offset == 2  # 티켓이 살아 있는 동안의 재인증은 조용히 지나간다
        time.sleep(max(0, 28 - (time.monotonic() - t0)))  # TGT 만료
        # 브로커는 세션 수명을 min(connections.max.reauth.ms, 티켓 남은 시간) 으로 주므로 마지막 재인증은 만료 직전에 시도돼 실패한다
        assert "SASL re-authentication failed" in caplog.text and "Ticket expired" in caplog.text
        # 재인증 없는 연결은 TGT 가 만료돼도 그대로 쓴다 (세션은 이미 인증됨)
        assert plain.send(topic, b"d").get(timeout=10).offset == 3
        # 재인증 리스너: 만료된 TGT 로는 재인증이 "Ticket expired" 로 실패하고 연결이 끊긴다
        with pytest.raises(kerr.KafkaTimeoutError):
            reauth.send(topic, b"e").get(timeout=10)
        # 새 연결도 안 된다
        with pytest.raises(kerr.KafkaTimeoutError, match="Unable to bootstrap"):
            KafkaAdminClient(**base())
        # 재로그인(kinit) 하면 같은 producer 객체가 다음 재연결/재인증에서 새 TGT 를 집어 되살아난다
        cli("kinit", "-l", "1h", "alice", input=USER_PASSWORD + "\n")
        assert reauth.send(topic, b"f").get(timeout=15).offset >= 4
        plain.close()
        reauth.close()
