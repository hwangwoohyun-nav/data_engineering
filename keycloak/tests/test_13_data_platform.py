"""13. 데이터 플랫폼 연계: Grafana generic OAuth, Kafka OAUTHBEARER.

realm 은 고정 이름 `learn-platform`(compose 의 grafana/kafka 서비스가 이 이름을 본다). 모듈 시작 때 지우고 다시 만든다.
- Grafana(`--profile grafana`, :13001): generic OAuth + PKCE. userinfo 의 `roles`/`groups` 클레임을 JMESPath 로 org role 에 매핑, strict 면 역할 없는 사용자는 거부.
- Kafka(`--profile kafka`, :19495): 브로커가 Keycloak JWKS 로 서명·iss·aud 를 검증(OAuthBearerValidatorCallbackHandler), principal = preferred_username, ACL 은 StandardAuthorizer.
  클라이언트는 confluent-kafka 의 OIDC client_credentials(`sasl.oauthbearer.method=oidc`) 또는 `oauth_cb` 로 토큰을 준다.
"""
import os
import re
import socket
import subprocess
import time
import uuid

import json

import jwt
import pytest
import requests

from conftest import BASE, browser_session, create_client, create_user, form_action, hidden_fields, make_admin, token_url, wait_for

REALM = "learn-platform"
SECRET = os.environ.get("LEARN_KC_PLATFORM_SECRET", "learn-platform-secret0")
G = "http://127.0.0.1:13001"
KAFKA = "127.0.0.1:19495"
KAFKA_CONTAINER = "learn-keycloak-kafka"


def port_open(host, port):
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex((host, port)) == 0


def dec(t):
    return jwt.decode(t, options={"verify_signature": False})


@pytest.fixture(scope="module")
def platform(server, admin):
    """realm learn-platform: 역할 grafana-admin/editor/viewer, 그룹 /analytics, 클라이언트 grafana(confidential)/pipeline(service account, aud kafka)/kafka-cli(public, aud kafka)."""
    if REALM in {r["realm"] for r in admin.get_realms()}:
        admin.delete_realm(REALM)
    admin.create_realm({"realm": REALM, "enabled": True, "displayName": "learn platform"})
    kc = make_admin(REALM)
    for role in ("grafana-admin", "grafana-editor", "grafana-viewer"):
        kc.create_realm_role({"name": role})
    gid = kc.create_group({"name": "analytics"})
    _, giid, _ = create_client(kc, "grafana", redirect=f"{G}/*", secret=SECRET, attributes={"post.logout.redirect.uris": f"{G}/*"})
    kc.add_mapper_to_client(giid, {"name": "roles", "protocol": "openid-connect", "protocolMapper": "oidc-usermodel-realm-role-mapper", "config": {"claim.name": "roles", "jsonType.label": "String", "multivalued": "true", "userinfo.token.claim": "true", "id.token.claim": "true", "access.token.claim": "true"}})
    kc.add_mapper_to_client(giid, {"name": "groups", "protocol": "openid-connect", "protocolMapper": "oidc-group-membership-mapper", "config": {"claim.name": "groups", "full.path": "true", "userinfo.token.claim": "true", "id.token.claim": "true", "access.token.claim": "true"}})
    _, piid, _ = create_client(kc, "pipeline", serviceAccountsEnabled=True, standardFlowEnabled=False, secret=SECRET)
    kc.add_mapper_to_client(piid, {"name": "aud-kafka", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper", "config": {"included.custom.audience": "kafka", "access.token.claim": "true"}})
    _, ciid, _ = create_client(kc, "kafka-cli", public=True)
    kc.add_mapper_to_client(ciid, {"name": "aud-kafka", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper", "config": {"included.custom.audience": "kafka", "access.token.claim": "true"}})
    users = {}
    for u, roles, grp in (("alice", ["grafana-admin"], True), ("bob", ["grafana-viewer"], False), ("carol", [], False), ("dave", ["grafana-editor"], True)):
        uid = create_user(kc, u, password="pw", email=f"{u}@learn.local", firstName=u.title(), lastName="Learn")
        if roles:
            kc.assign_realm_roles(uid, [kc.get_realm_role(r) for r in roles])
        if grp:
            kc.group_user_add(uid, gid)
        users[u] = uid
    return {"kc": kc, "users": users, "grafana": giid, "pipeline": piid}


@pytest.fixture(scope="module")
def grafana(platform):
    if not port_open("127.0.0.1", 13001):
        pytest.skip("grafana 프로필이 없다 (docker compose --profile grafana up -d)")
    ga = requests.Session()
    ga.auth = ("admin", os.environ.get("LEARN_KC_GRAFANA_PASSWORD", "learn-grafana-pw0"))
    for u in ga.get(f"{G}/api/users", timeout=10).json():  # 이전 realm 의 sub 로 연결된 Grafana 사용자가 남아 있으면 "unable to create user: user not found"
        if u["login"] != "admin":
            ga.delete(f"{G}/api/admin/users/{u['id']}", timeout=10)
    return G


def grafana_login(username, password="pw", s=None):
    """브라우저처럼: /login/generic_oauth → Keycloak 폼 → 콜백. 반환 (세션, 콜백 응답)."""
    s = s or browser_session()
    r = s.get(f"{G}/login/generic_oauth", allow_redirects=False, timeout=10)
    assert r.status_code == 302, r.text[:200]
    r = s.get(r.headers["Location"], allow_redirects=False, timeout=10)
    if r.status_code == 200:
        r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": username, "password": password}, allow_redirects=False, timeout=10)
    assert r.status_code == 302 and r.headers["Location"].startswith(f"{G}/login/generic_oauth?"), r.text[:300]
    return s, s.get(r.headers["Location"], allow_redirects=False, timeout=10)


def test_grafana_generic_oauth_login(grafana, platform):
    from urllib.parse import parse_qs, urlparse
    s = browser_session()
    r = s.get(f"{G}/login/generic_oauth", allow_redirects=False, timeout=10)
    q = parse_qs(urlparse(r.headers["Location"]).query)
    assert r.headers["Location"].startswith(f"{BASE}/realms/{REALM}/protocol/openid-connect/auth?") and q["code_challenge_method"] == ["S256"] and q["redirect_uri"] == [f"{G}/login/generic_oauth"] and q["scope"] == ["openid profile email"]
    assert {"oauth_state", "oauth_code_verifier"} <= {c.name for c in s.cookies}  # state 와 PKCE verifier 는 Grafana 쿠키에
    s, r = grafana_login("alice", s=s)
    assert r.status_code == 302 and r.headers["Location"] == "/" and "grafana_session" in {c.name for c in s.cookies}
    me = s.get(f"{G}/api/user", timeout=10).json()
    assert (me["login"], me["email"], me["name"], me["isGrafanaAdmin"], me["authLabels"]) == ("alice", "alice@learn.local", "Alice Learn", True, ["Generic OAuth"])  # login/email/name attribute path
    assert s.get(f"{G}/api/user/orgs", timeout=10).json() == [{"orgId": 1, "name": "Main Org.", "role": "Admin"}]  # GrafanaAdmin → 서버 admin + org Admin
    assert len(platform["kc"].get_sessions(platform["users"]["alice"])) == 1  # Keycloak 세션 하나


def test_grafana_role_and_org_mapping(grafana, platform):
    # role_attribute_path: roles 클레임 JMESPath → Viewer/Editor/GrafanaAdmin. org_mapping: /analytics 그룹 → org 1 Editor (role_attribute_path 보다 우선하지 않고 GrafanaAdmin 은 Admin)
    for user, role, is_admin in (("bob", "Viewer", False), ("dave", "Editor", False)):
        s, r = grafana_login(user)
        me = s.get(f"{G}/api/user", timeout=10).json()
        assert me["isGrafanaAdmin"] is is_admin and s.get(f"{G}/api/user/orgs", timeout=10).json()[0]["role"] == role, (user, me)
    # 역할이 하나도 없는 carol: role_attribute_strict → 로그인 거부 (JMESPath 가 'None' 을 돌려주면 "None" 역할로 로그인된다!)
    s, r = grafana_login("carol")
    assert r.status_code == 302 and r.headers["Location"] == "/login" and "login_error" in {c.name for c in s.cookies} and "grafana_session" not in {c.name for c in s.cookies}
    assert s.get(f"{G}/api/user", timeout=10).status_code == 401
    log = subprocess.run(["docker", "logs", "--since", "30s", "learn-keycloak-grafana"], capture_output=True, text=True).stdout
    assert "role_attribute_strict_violation" in log and "idP did not return a role attribute" in log


def test_grafana_signout(grafana, platform):
    kc = platform["kc"]
    before = {x["id"] for x in kc.get_sessions(platform["users"]["bob"])}  # 앞 테스트의 세션이 남아 있다
    s, _ = grafana_login("bob")
    (sid,) = {x["id"] for x in kc.get_sessions(platform["users"]["bob"])} - before
    r = s.get(f"{G}/logout", allow_redirects=False, timeout=10)  # signout_redirect_url + id_token_hint → RP 로그아웃
    assert r.status_code == 302 and r.headers["Location"].startswith(f"{BASE}/realms/{REALM}/protocol/openid-connect/logout?client_id=grafana&id_token_hint=")
    r = s.get(r.headers["Location"], allow_redirects=False, timeout=10)
    assert r.status_code == 302 and r.headers["Location"] == f"{G}/login" and sid not in {x["id"] for x in kc.get_sessions(platform["users"]["bob"])}  # 이 세션만 끝난다
    assert s.get(f"{G}/api/user", timeout=10).status_code == 401


def test_refresh_via_other_host_fails_in_dev_mode(platform):
    """Grafana 를 처음 keycloak:8080(내부 주소) 으로 token/userinfo 를 부르게 했더니 refresh 가 "Invalid token issuer" 로 실패했다.
    dev 모드(hostname 미고정) 에서는 토큰의 iss 가 브라우저가 본 주소(127.0.0.1:18190) 로 박히고, 다른 Host 로 refresh 하면 거부된다."""
    tok = requests.post(token_url(REALM), data={"grant_type": "password", "client_id": "grafana", "client_secret": SECRET, "username": "bob", "password": "pw"}, timeout=10).json()
    assert dec(tok["refresh_token"])["iss"] == f"{BASE}/realms/{REALM}"
    other = token_url(REALM).replace("127.0.0.1", "localhost")  # 같은 서버, 다른 Host
    r = requests.post(other, data={"grant_type": "refresh_token", "client_id": "grafana", "client_secret": SECRET, "refresh_token": tok["refresh_token"]}, timeout=10)
    assert r.status_code == 400 and r.json() == {"error": "invalid_grant", "error_description": f"Invalid token issuer. Expected 'http://localhost:18190/realms/{REALM}'"}
    r = requests.post(token_url(REALM), data={"grant_type": "refresh_token", "client_id": "grafana", "client_secret": SECRET, "refresh_token": tok["refresh_token"]}, timeout=10)
    assert r.status_code == 200 and "access_token" in r.json()


# ---------------------------------------------------------------- Kafka

@pytest.fixture(scope="module")
def kafka(platform):
    """브로커 기동 또는 (이미 떠 있으면) 새 realm 의 JWKS 를 다시 받아 인증이 될 때까지 대기(refresh 10초). 남은 ACL 은 지운다."""
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import AdminClient
    if subprocess.run(["docker", "compose", "--profile", "kafka", "up", "-d", "--wait", "kafka"], cwd=os.path.join(os.path.dirname(__file__), ".."), capture_output=True).returncode != 0:
        pytest.skip("kafka 프로필을 못 띄운다")

    def authenticated():
        try:
            AdminClient(oidc_conf()).list_topics(timeout=5)
            return True
        except KafkaException:
            return False
    wait_for(authenticated, timeout=60, what="broker accepts tokens of the new realm")
    for kind in ("--topic", "--group"):
        subprocess.run(["docker", "exec", KAFKA_CONTAINER, "/opt/kafka/bin/kafka-acls.sh", "--bootstrap-server", "localhost:9092", "--remove", "--force", kind, "learn-13-", "--resource-pattern-type", "prefixed"], capture_output=True)
    return KAFKA


def acl(*args):
    return subprocess.run(["docker", "exec", KAFKA_CONTAINER, "/opt/kafka/bin/kafka-acls.sh", "--bootstrap-server", "localhost:9092", *args], capture_output=True, text=True, check=True).stdout


def oidc_conf(**extra):
    return {"bootstrap.servers": KAFKA, "security.protocol": "SASL_PLAINTEXT", "sasl.mechanism": "OAUTHBEARER", "sasl.oauthbearer.method": "oidc",
            "sasl.oauthbearer.client.id": "pipeline", "sasl.oauthbearer.client.secret": SECRET, "sasl.oauthbearer.token.endpoint.url": token_url(REALM), "log_level": 0} | extra


def static_conf(access_token, errs):
    return {"bootstrap.servers": KAFKA, "security.protocol": "SASL_PLAINTEXT", "sasl.mechanism": "OAUTHBEARER", "oauth_cb": lambda cfg: (access_token, time.time() + 300), "error_cb": errs.append, "log_level": 0}


def test_kafka_oauthbearer_client_credentials_and_acl(kafka, platform):
    from confluent_kafka import Consumer, KafkaException, Producer
    from confluent_kafka.admin import AdminClient, NewTopic
    topic = f"learn-13-{uuid.uuid4().hex[:8]}"
    a = AdminClient(oidc_conf())  # 변수에 안 담으면 GC 되면서 결과 이벤트가 버려져 future 가 영원히 안 끝난다
    with pytest.raises(KafkaException, match="TOPIC_AUTHORIZATION_FAILED"):  # 인증은 됐지만(토큰 OK) ACL 이 없다
        a.create_topics([NewTopic(topic, 1, 1)])[topic].result(timeout=15)
    out = acl("--add", "--allow-principal", "User:service-account-pipeline", "--operation", "All", "--topic", "learn-13-", "--resource-pattern-type", "prefixed")
    assert "principal=User:service-account-pipeline" in out  # principal = preferred_username 클레임
    acl("--add", "--allow-principal", "User:service-account-pipeline", "--operation", "All", "--group", "learn-13-", "--resource-pattern-type", "prefixed")
    a.create_topics([NewTopic(topic, 1, 1)])[topic].result(timeout=15)
    p = Producer(oidc_conf())
    dr = []
    p.produce(topic, b"hello", on_delivery=lambda err, msg: dr.append(err))
    assert p.flush(10) == 0 and dr == [None]
    c = Consumer(oidc_conf(**{"group.id": f"learn-13-{uuid.uuid4().hex[:6]}", "auto.offset.reset": "earliest"}))
    c.subscribe([topic])
    msg = c.poll(20)
    c.close()
    assert msg is not None and msg.value() == b"hello"
    pytest.topic = topic


def test_kafka_user_token_and_audience(kafka, platform):
    from confluent_kafka import Producer
    topic = pytest.topic
    # 사용자 토큰(kafka-cli, aud kafka) 을 oauth_cb 로: principal User:alice
    at = requests.post(token_url(REALM), data={"grant_type": "password", "client_id": "kafka-cli", "username": "alice", "password": "pw"}, timeout=10).json()["access_token"]
    assert "kafka" in dec(at)["aud"] and dec(at)["preferred_username"] == "alice"  # aud = [kafka, account]
    errs, dr = [], []
    p = Producer(static_conf(at, errs))
    p.produce(topic, b"alice", on_delivery=lambda err, msg: dr.append(err))
    assert p.flush(10) == 0 and errs == [] and "TOPIC_AUTHORIZATION_FAILED" in str(dr[0])  # 인증 OK, alice 에겐 ACL 없음 (flush 는 실패 전달도 0 으로 센다 → delivery report 로)
    acl("--add", "--allow-principal", "User:alice", "--operation", "Write", "--topic", "learn-13-", "--resource-pattern-type", "prefixed")
    dr = []
    p = Producer(static_conf(at, errs))
    p.produce(topic, b"alice", on_delivery=lambda err, msg: dr.append(err))
    assert p.flush(10) == 0 and dr == [None]
    # aud 에 kafka 가 없는 토큰(grafana 클라이언트) → SASL 단계에서 invalid_token
    at2 = requests.post(token_url(REALM), data={"grant_type": "password", "client_id": "grafana", "client_secret": SECRET, "username": "alice", "password": "pw"}, timeout=10).json()["access_token"]
    assert dec(at2)["aud"] == "account"
    errs = []
    p = Producer(static_conf(at2, errs))
    p.produce(topic, b"x")
    assert p.flush(5) == 1
    assert errs[0].code() == -169 and '{"status":"invalid_token"}' in str(errs[0])  # _AUTHENTICATION
    log = subprocess.run(["docker", "logs", "--since", "20s", KAFKA_CONTAINER], capture_output=True, text=True).stdout
    assert re.search(r'Failed authentication with .*\{"status":"invalid_token"\}', log) and "Could not validate the access token" in log


def test_kafka_validates_while_keycloak_paused(kafka, platform):
    """브로커는 JWKS 를 캐시하므로 Keycloak 이 멈춰도 이미 발급된 토큰은 검증된다. 새 토큰 발급(OIDC 클라이언트) 만 막힌다."""
    from confluent_kafka import Producer
    topic = pytest.topic
    at = requests.post(token_url(REALM), data={"grant_type": "client_credentials", "client_id": "pipeline", "client_secret": SECRET}, timeout=10).json()["access_token"]
    subprocess.run(["docker", "pause", "learn-keycloak"], check=True)
    try:
        errs, dr = [], []
        p = Producer(static_conf(at, errs))
        p.produce(topic, b"while-paused", on_delivery=lambda err, msg: dr.append(err))
        assert p.flush(10) == 0 and errs == [] and dr == [None]
        errs = []
        p = Producer(oidc_conf(error_cb=errs.append))  # 토큰 엔드포인트가 응답하지 않으니 인증 자체를 못 한다
        p.produce(topic, b"oidc-while-paused")
        assert p.flush(5) == 1
    finally:
        subprocess.run(["docker", "unpause", "learn-keycloak"], check=True)
    wait_for(lambda: requests.get(f"{BASE}/realms/{REALM}", timeout=5).status_code == 200, timeout=30, what="keycloak back")
    p = Producer(oidc_conf())
    p.produce(topic, b"after")
    assert p.flush(10) == 0


def test_claims_for_other_platforms(platform):
    """MinIO(policy 클레임)·Argo CD/Superset(groups/email_verified)·Trino(preferred_username) 가 보는 클레임을 매퍼로 만든다."""
    kc = platform["kc"]
    up = kc.connection.raw_get(f"admin/realms/{REALM}/users/profile").json()
    up["unmanagedAttributePolicy"] = "ENABLED"  # 선언적 user profile 에 없는 속성(policy) 은 기본으로 버려진다
    kc.connection.raw_put(f"admin/realms/{REALM}/users/profile", data=json.dumps(up))
    _, iid, secret = create_client(kc, "minio", secret=SECRET)
    kc.add_mapper_to_client(iid, {"name": "policy", "protocol": "openid-connect", "protocolMapper": "oidc-usermodel-attribute-mapper", "config": {"user.attribute": "policy", "claim.name": "policy", "jsonType.label": "String", "multivalued": "true", "access.token.claim": "true", "id.token.claim": "true", "userinfo.token.claim": "true"}})
    kc.add_mapper_to_client(iid, {"name": "groups", "protocol": "openid-connect", "protocolMapper": "oidc-group-membership-mapper", "config": {"claim.name": "groups", "full.path": "false", "access.token.claim": "true", "id.token.claim": "true"}})
    alice = kc.get_user(platform["users"]["alice"])  # 부분 PUT 은 빠진 email/firstName/lastName 을 지워 "Account is not fully set up" 이 된다 → 전체 표현으로
    kc.update_user(alice["id"], alice | {"attributes": {"policy": ["readwrite", "diagnostics"]}, "emailVerified": True})
    tok = requests.post(token_url(REALM), data={"grant_type": "password", "client_id": "minio", "client_secret": secret, "username": "alice", "password": "pw", "scope": "openid"}, timeout=10).json()
    at, idt = dec(tok["access_token"]), dec(tok["id_token"])
    assert at["policy"] == ["readwrite", "diagnostics"] and at["groups"] == ["analytics"] and at["preferred_username"] == "alice" and idt["email_verified"] is True
    assert "policy" not in dec(requests.post(token_url(REALM), data={"grant_type": "password", "client_id": "grafana", "client_secret": SECRET, "username": "alice", "password": "pw"}, timeout=10).json()["access_token"])  # 매퍼는 클라이언트별
