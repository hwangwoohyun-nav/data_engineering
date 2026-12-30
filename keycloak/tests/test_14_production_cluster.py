"""14. 운영: 프로덕션 모드, 프록시, 클러스터 (`--profile cluster`).

kc1/kc2 = `start`(prod) + hostname 고정(http://127.0.0.1:18195) + http-enabled + proxy-headers=xforwarded + 캐시 ispn/jdbc-ping, 전용 DB postgres-cluster,
nginx(:18195) 가 라운드로빈. 노드 직접 접근은 18191/18192, 관리 포트 18196/18197.
"""
import json
import os
import socket
import subprocess
import time
import uuid

import pytest
import requests
from keycloak import KeycloakAdmin

from conftest import ADMIN_PASSWORD, ADMIN_USER, browser_session, create_client, create_user, exchange_code, form_action, hidden_fields, wait_for

C = "http://127.0.0.1:18195"
NODES = {"kc1": "http://127.0.0.1:18191", "kc2": "http://127.0.0.1:18192"}
MGMT = {"kc1": "http://127.0.0.1:18196", "kc2": "http://127.0.0.1:18197"}
PG = "learn-keycloak-pg-cluster"
R = "http://127.0.0.1:9/cb"
HERE = os.path.dirname(os.path.abspath(__file__))


def port_open(port):
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex(("127.0.0.1", port)) == 0


def ready(node):
    try:
        return requests.get(f"{MGMT[node]}/health/ready", timeout=3).json()["status"] == "UP"
    except Exception:
        return False


def psql(sql):
    return subprocess.run(["docker", "exec", PG, "psql", "-U", "keycloak", "-d", "keycloak", "-Atc", sql], capture_output=True, text=True, check=True).stdout.strip()


def docker(*args, check=True):
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=check)


def served_by(url, n=10):
    out = []
    for _ in range(n):
        out.append(requests.get(url, timeout=10).headers.get("X-Served-By"))
    return out


def metrics(node):
    return requests.get(f"{MGMT[node]}/metrics", timeout=10).text


def metric(node, name, **labels):
    for line in metrics(node).splitlines():
        if line.startswith(name + "{") or line.startswith(name + " "):
            if all(f'{k}="{v}"' in line for k, v in labels.items()):
                return float(line.rsplit(" ", 1)[1])
    return None


@pytest.fixture(scope="module")
def cluster():
    if not (port_open(18195) and ready("kc1") and ready("kc2")):
        pytest.skip("cluster 프로필이 없다 (docker compose --profile cluster up -d --wait)")
    yield C


@pytest.fixture(scope="module")
def cadmin(cluster):
    return KeycloakAdmin(server_url=C, username=ADMIN_USER, password=ADMIN_PASSWORD, realm_name="master", user_realm_name="master")


@pytest.fixture(scope="module")
def crealm(cadmin):
    name = f"learn-14-{uuid.uuid4().hex[:8]}"
    cadmin.create_realm({"realm": name, "enabled": True, "eventsEnabled": True, "enabledEventTypes": ["LOGIN", "LOGOUT", "CODE_TO_TOKEN", "REFRESH_TOKEN"]})
    kc = KeycloakAdmin(server_url=C, username=ADMIN_USER, password=ADMIN_PASSWORD, realm_name=name, user_realm_name="master")
    cid, iid, secret = create_client(kc, "app", redirect=R + "/*")
    kc.add_mapper_to_client(iid, {"name": "aud", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper", "config": {"included.client.audience": "app", "access.token.claim": "true"}})  # introspection 은 aud 에 자기 클라이언트가 있어야 active (04장)
    alice = create_user(kc, "alice", password="pw")
    yield {"name": name, "kc": kc, "cid": cid, "secret": secret, "alice": alice}
    cadmin.delete_realm(name)


def browser_login(realm, cid, username="alice", password="pw", base=C, s=None):
    """base 를 통해 code flow. 반환 (세션, code, 폼 응답의 session_state 등 쿼리)."""
    from urllib.parse import parse_qs, urlparse
    s = s or browser_session()
    r = s.get(f"{base}/realms/{realm}/protocol/openid-connect/auth", params={"client_id": cid, "redirect_uri": R, "response_type": "code", "scope": "openid", "state": "s"}, allow_redirects=False, timeout=10)
    if r.status_code == 200:  # 로그인 폼 (SSO 쿠키가 있으면 바로 302)
        assert form_action(r.text).startswith(f"{C}/"), form_action(r.text)  # 폼 action 은 노드 직접 접근이어도 고정 hostname
        r = s.post(form_action(r.text), data=hidden_fields(r.text) | {"username": username, "password": password}, allow_redirects=False, timeout=10)
    assert r.status_code == 302 and r.headers["Location"].startswith(R), r.text[:300]
    q = parse_qs(urlparse(r.headers["Location"]).query)
    return s, q["code"][0], q


def tokens(realm, cid, secret, code, base=C):
    r = requests.post(f"{base}/realms/{realm}/protocol/openid-connect/token", data={"grant_type": "authorization_code", "client_id": cid, "client_secret": secret, "code": code, "redirect_uri": R}, timeout=10)
    assert r.status_code == 200, r.text
    return r.json()


def introspect(realm, cid, secret, token, base):
    return requests.post(f"{base}/realms/{realm}/protocol/openid-connect/token/introspect", data={"token": token}, auth=(cid, secret), timeout=10).json()


def test_production_mode_and_fixed_hostname(cluster):
    cfg = docker("exec", "learn-keycloak-kc1", "/opt/keycloak/bin/kc.sh", "show-config").stdout
    for k, v in (("kc.hostname", "http://127.0.0.1:18195"), ("kc.http-enabled", "true"), ("kc.proxy-headers", "xforwarded"), ("kc.cache-stack", "jdbc-ping"), ("kc.db", "postgres")):
        assert f"{k} =  {v} (ENV)" in cfg, k
    log = docker("logs", "learn-keycloak-kc1").stdout + docker("logs", "learn-keycloak-kc1").stderr
    assert "Profile prod activated" in log and "JGroups JDBC_PING discovery enabled" in log
    # iss/endpoint 는 어느 경로로 물어도 고정 hostname. 노드 직접 접근의 admin 콘솔은 hostname 으로 리다이렉트
    for base in (C, *NODES.values()):
        d = requests.get(f"{base}/realms/master/.well-known/openid-configuration", timeout=10).json()
        assert d["issuer"] == f"{C}/realms/master" and d["token_endpoint"].startswith(f"{C}/realms/master/")
        r = requests.get(f"{base}/admin/", allow_redirects=False, timeout=10)
        assert r.status_code == 302 and r.headers["Location"] == f"{C}/admin/master/console/"
    assert requests.get(f"{MGMT['kc1']}/health/ready", timeout=5).json()["status"] == "UP" and requests.get(f"{C}/health/ready", timeout=5).status_code == 404  # health 는 관리 포트에만


def test_cluster_view_and_proxy_round_robin(cluster, crealm):
    rows = psql("select address, cluster_name, ip, coord from jgroups_ping").splitlines()
    assert len(rows) >= 2 and all("|ISPN|" in r for r in rows) and sum(r.endswith("|t") for r in rows) >= 1  # jdbc-ping: 멤버가 DB 테이블에 자기 주소를 적는다 (kill 된 노드의 행은 남는다)
    assert metric("kc1", "vendor_cluster_size") == 2.0 and metric("kc2", "vendor_cluster_size") == 2.0
    nodes = {docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", f"learn-keycloak-{n}").stdout.strip() + ":8080" for n in NODES}
    assert set(served_by(f"{C}/realms/master", 10)) == nodes  # nginx 라운드로빈 (zone 없으면 워커마다 kc1 부터)
    # X-Forwarded-For 를 믿으므로 이벤트의 ipAddress 는 nginx 가 아니라 클라이언트
    realm, kc = crealm["name"], crealm["kc"]
    r = requests.post(f"{C}/realms/{realm}/protocol/openid-connect/token", data={"grant_type": "password", "client_id": crealm["cid"], "client_secret": crealm["secret"], "username": "alice", "password": "pw"}, timeout=10)
    assert r.status_code == 200
    nginx_ip = docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", "learn-keycloak-nginx").stdout.strip()
    ev = wait_for(lambda: kc.get_events({"type": "LOGIN"}), what="login event")[0]
    assert ev["ipAddress"] != nginx_ip and ev["ipAddress"] == "172.26.0.1"  # docker 브리지 게이트웨이 = 호스트


def test_session_is_shared_between_nodes(cluster, crealm):
    realm, cid, secret = crealm["name"], crealm["cid"], crealm["secret"]
    s, code, q = browser_login(realm, cid, base=NODES["kc1"])  # kc1 에서 로그인
    tok = tokens(realm, cid, secret, code, base=NODES["kc2"])  # code 교환은 kc2 에서 (auth session 이 공유된다)
    for node, base in NODES.items():
        assert introspect(realm, cid, secret, tok["access_token"], base)["active"] is True, node
    sess = crealm["kc"].get_sessions(crealm["alice"])
    assert q["session_state"][0] in {x["id"] for x in sess}
    # DB 에 지속 세션(persistent-user-sessions 기본) 이 있다
    assert psql(f"select count(*) from offline_user_session where user_session_id = '{q['session_state'][0]}'") == "1"
    pytest.shared = (s, tok, q["session_state"][0])


def test_node_kill_keeps_sessions(cluster, crealm):
    """kc1 을 죽여도 kc1 이 만든 세션은 DB(+kc2 캐시) 에 있어 refresh/introspect 가 된다. 질문: 노드가 죽으면 그 노드가 만든 세션은? → 안 잃는다."""
    realm, cid, secret, kc = crealm["name"], crealm["cid"], crealm["secret"], crealm["kc"]
    s, tok, sid = pytest.shared
    docker("kill", "learn-keycloak-kc1")
    try:
        wait_for(lambda: not ready("kc1"), what="kc1 down")
        r = requests.post(f"{C}/realms/{realm}/protocol/openid-connect/token", data={"grant_type": "refresh_token", "client_id": cid, "client_secret": secret, "refresh_token": tok["refresh_token"]}, timeout=10)
        assert r.status_code == 200 and introspect(realm, cid, secret, r.json()["access_token"], NODES["kc2"])["active"] is True
        kc2_addr = docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", "learn-keycloak-kc2").stdout.strip() + ":8080"
        served = served_by(f"{C}/realms/master", 6)
        assert all(v.split(", ")[-1] == kc2_addr for v in served)  # kc1 을 먼저 골랐다가 실패하면 kc2 로 넘긴다 (X-Served-By "kc1, kc2"), fail_timeout 동안은 kc2 만
        assert sid in {x["id"] for x in kc.get_sessions(crealm["alice"])}
        assert metric("kc2", "vendor_cluster_size") == 1.0  # jgroups_ping 의 kc1 행은 바로 안 지워진다
        # 브라우저 SSO 쿠키도 kc2 에서 통한다 (로그인 폼 없이 code)
        s2, code, q2 = browser_login(realm, cid, base=NODES["kc2"], s=s)
        assert q2["session_state"][0] == sid
    finally:
        docker("start", "learn-keycloak-kc1")
        wait_for(lambda: ready("kc1"), timeout=120, what="kc1 ready")
    wait_for(lambda: metric("kc1", "vendor_cluster_size") == 2.0, timeout=60, what="cluster rejoined")
    assert introspect(realm, cid, secret, tok["access_token"], NODES["kc1"])["active"] is True  # 되살아난 kc1 도 DB 의 세션을 본다


def test_metrics_and_event_metrics(cluster, crealm):
    realm, cid, secret = crealm["name"], crealm["cid"], crealm["secret"]
    before = {n: metric(n, "keycloak_user_events_total", event="login", error="", realm=realm) or 0 for n in NODES}
    codes = [requests.post(f"{C}/realms/{realm}/protocol/openid-connect/token", data={"grant_type": "password", "client_id": cid, "client_secret": secret, "username": "alice", "password": "pw"}, timeout=10).status_code for _ in range(4)]
    assert codes == [200] * 4, codes
    requests.post(f"{NODES['kc2']}/realms/{realm}/protocol/openid-connect/token", data={"grant_type": "password", "client_id": cid, "client_secret": secret, "username": "alice", "password": "wrong"}, timeout=10)  # kc2 로 직접 (로깅 테스트가 kc2 의 WARN 을 본다)
    def read():
        a = {n: metric(n, "keycloak_user_events_total", event="login", error="", realm=realm) or 0 for n in NODES}
        return a if sum(a.values()) - sum(before.values()) >= 4 else None
    after = wait_for(read, what="event metrics")  # 이벤트 메트릭은 비동기로 잠깐 늦다
    assert sum(after.values()) - sum(before.values()) == 4 and all(after[n] > before[n] for n in NODES)  # 노드별 카운터 (프록시가 나눈다)
    assert metric("kc2", "keycloak_user_events_total", event="login", error="invalid_user_credentials", realm=realm) >= 1  # LOGIN_ERROR 는 event="login" + error 라벨 (login_error 가 아니다)
    m = metrics("kc1")
    assert "http_server_requests_seconds_count{" in m and 'uri="/realms/{realm}/protocol/{protocol}/token"' in m and "jvm_memory_used_bytes" in m and "agroal_active_count" in m  # HTTP/JVM/DB 풀


def test_logging_json_and_event_debug(cluster, crealm):
    realm = crealm["name"]
    log2 = docker("logs", "--tail", "400", "learn-keycloak-kc2").stdout.strip().splitlines()
    recs = [json.loads(l) for l in log2 if l.startswith("{")]
    assert recs and {"timestamp", "level", "loggerName", "message"} <= set(recs[-1])  # KC_LOG_CONSOLE_OUTPUT=json
    ev = [r for r in recs if r["loggerName"] == "org.keycloak.events" and f'realmName="{realm}"' in r["message"]]
    assert any(e["level"] == "DEBUG" and 'type="LOGIN"' in e["message"] for e in ev) and any(e["level"] == "WARN" and 'type="LOGIN_ERROR"' in e["message"] for e in ev)  # org.keycloak.events:debug 로 성공 이벤트도 로그에 (오류는 원래 WARN)
    log1 = docker("logs", "--tail", "400", "learn-keycloak-kc1").stdout + docker("logs", "--tail", "400", "learn-keycloak-kc1").stderr
    assert "DEBUG [org.keycloak.events]" in log1 and not any(l.startswith("{") for l in log1.splitlines())  # kc1 은 기본(텍스트)


def test_db_migration_and_backup(cluster, crealm):
    n = int(psql("select count(*) from databasechangelog"))
    assert n > 200 and psql("select id from databasechangeloglock order by id") == "1\n1000"  # Liquibase 기본 lock(1) + Keycloak 커스텀 lock(1000); 두 노드가 동시에 마이그레이션하지 않도록
    assert psql("select count(*) from realm where name = '" + crealm["name"] + "'") == "1"
    dump = docker("exec", PG, "pg_dump", "-U", "keycloak", "-d", "keycloak", "-Fc", "-f", "/tmp/kc.dump").returncode == 0
    assert dump
    docker("exec", PG, "psql", "-U", "keycloak", "-d", "keycloak", "-c", "drop database if exists keycloak_restore", "-c", "create database keycloak_restore")
    docker("exec", PG, "pg_restore", "-U", "keycloak", "-d", "keycloak_restore", "/tmp/kc.dump")
    restored = subprocess.run(["docker", "exec", PG, "psql", "-U", "keycloak", "-d", "keycloak_restore", "-Atc", "select count(*) from realm"], capture_output=True, text=True).stdout.strip()
    assert restored == psql("select count(*) from realm")
    docker("exec", PG, "psql", "-U", "keycloak", "-d", "keycloak", "-c", "drop database keycloak_restore")


def test_rolling_restart_without_errors(cluster, crealm):
    """노드를 하나씩 재시작하는 동안 프록시 경유 GET 은 실패하지 않는다 (proxy_next_upstream). POST 는 nginx 가 재시도하지 않아(non_idempotent) 503 이 샐 수 있다."""
    realm, cid, secret = crealm["name"], crealm["cid"], crealm["secret"]
    s, tok, sid = pytest.shared
    gets, posts = [], []
    proc = subprocess.Popen(["docker", "restart", "learn-keycloak-kc2"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    t0 = time.time()
    while proc.poll() is None or time.time() - t0 < 8:
        gets.append(requests.get(f"{C}/realms/{realm}/.well-known/openid-configuration", timeout=10).status_code)
        posts.append(requests.post(f"{C}/realms/{realm}/protocol/openid-connect/token/introspect", data={"token": tok["access_token"]}, auth=(cid, secret), timeout=10).status_code)
        time.sleep(0.3)
    wait_for(lambda: ready("kc2"), timeout=120, what="kc2 ready")
    assert len(gets) > 10 and set(gets) == {200}, gets
    assert set(posts) <= {200, 503} and posts.count(200) > len(posts) // 2, posts  # 기동 중인 노드가 503 을 주면 POST 는 그대로 전달된다
    wait_for(lambda: metric("kc2", "vendor_cluster_size") == 2.0, timeout=60, what="cluster size 2")
    assert sid in {x["id"] for x in crealm["kc"].get_sessions(crealm["alice"])}
