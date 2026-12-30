"""00. 환경과 구성 요소: dev 모드 Keycloak + PostgreSQL, discovery 문서, Admin API, 관리 포트, DB 스키마, 기동 조건.

- `start-dev` 는 HTTP 허용 + hostname-strict=false 라 discovery 의 `iss` 가 요청 Host 를 따른다.
- 관리 포트(9000) 에만 /health, /metrics 가 있다. 이벤트 메트릭은 첫 이벤트가 나야 시리즈가 생긴다.
- bootstrap admin 은 `is_temporary_admin` 속성이 붙은 임시 계정이다.
- 온라인 세션도 DB(`offline_user_session`, offline_flag='0') 에 저장된다 (PERSISTENT_USER_SESSIONS 기본 on).
- 운영 모드(`start`) 는 HTTPS 키 자료 또는 http-enabled, 그리고 hostname(또는 hostname-strict=false) 이 없으면 기동을 거부한다.
"""
import subprocess
import time
from urllib.parse import urlparse

import requests

from conftest import ADMIN_PASSWORD, BASE, MGMT, create_user, kcadm, make_admin, psql, token_url, wait_for, well_known

IMAGE = "quay.io/keycloak/keycloak:26.8.4"


def test_discovery_issuer_follows_request_host(server):
    w = well_known("master")
    assert w["issuer"] == f"{BASE}/realms/master"
    host = urlparse(BASE).hostname
    if host == "127.0.0.1":  # 같은 서버를 다른 Host 로 부르면 iss 가 바뀐다 (dev 모드: hostname 미고정)
        w2 = requests.get(f"http://localhost:{urlparse(BASE).port}/realms/master/.well-known/openid-configuration", timeout=10).json()
        assert w2["issuer"] == f"http://localhost:{urlparse(BASE).port}/realms/master"
        assert w2["issuer"] != w["issuer"]
    for ep in ["authorization_endpoint", "token_endpoint", "introspection_endpoint", "userinfo_endpoint", "end_session_endpoint",
               "jwks_uri", "registration_endpoint", "revocation_endpoint", "device_authorization_endpoint",
               "backchannel_authentication_endpoint", "pushed_authorization_request_endpoint"]:
        assert w[ep].startswith(w["issuer"]), ep
    assert {"authorization_code", "client_credentials", "refresh_token", "password",
            "urn:ietf:params:oauth:grant-type:device_code"} <= set(w["grant_types_supported"])
    assert "S256" in w["code_challenge_methods_supported"]
    assert "RS256" in w["id_token_signing_alg_values_supported"]
    assert w["backchannel_logout_supported"] is True


def test_management_port_health_and_metrics(server):
    assert requests.get(f"{BASE}/health/ready", timeout=10).status_code == 404  # 8080 엔 없다
    ready = requests.get(f"{MGMT}/health/ready", timeout=10).json()
    assert ready["status"] == "UP"
    assert {c["name"] for c in ready["checks"]} >= {"Keycloak Initialized", "Keycloak database connections async health check"}
    assert requests.get(f"{MGMT}/health/live", timeout=10).json()["status"] == "UP"
    m = requests.get(f"{MGMT}/metrics", timeout=10).text
    assert "jvm_memory_used_bytes" in m and "keycloak_session_expiration_task_seconds" in m

    def login_counter():
        for line in requests.get(f"{MGMT}/metrics", timeout=10).text.splitlines():
            if line.startswith('keycloak_user_events_total{error="",event="login",realm="master"}'):
                return float(line.rsplit(" ", 1)[1])
        return 0.0

    before = login_counter()
    r = requests.post(token_url("master"), data={"grant_type": "password", "client_id": "admin-cli", "username": "admin",
                                                 "password": ADMIN_PASSWORD}, timeout=10)
    assert r.status_code == 200 and "access_token" in r.json()
    wait_for(lambda: login_counter() >= before + 1, what="login 이벤트 메트릭 증가")


def test_server_info_version_and_features(admin):
    si = admin.get_server_info()
    assert si["systemInfo"]["version"] == "26.8.4"
    assert si["systemInfo"]["javaVersion"].startswith("21.")
    feats = {f["name"]: f for f in si["features"]}
    assert feats["PERSISTENT_USER_SESSIONS"]["type"] == "DEFAULT" and feats["PERSISTENT_USER_SESSIONS"]["enabled"]
    assert feats["HOSTNAME_V2"]["enabled"] and feats["ADMIN_FINE_GRAINED_AUTHZ_V2"]["enabled"]
    assert feats["USER_EVENT_METRICS"]["enabled"] and feats["DEVICE_FLOW"]["enabled"] and feats["DPOP"]["enabled"]
    assert feats["TOKEN_EXCHANGE"]["type"] == "PREVIEW" and not feats["TOKEN_EXCHANGE"]["enabled"]  # 15장: 표준 token exchange 는 별도
    assert feats["OPENAPI"]["type"] == "EXPERIMENTAL" and not feats["OPENAPI"]["enabled"]
    assert feats["ADMIN_FINE_GRAINED_AUTHZ"]["type"] == "DEPRECATED"
    assert set(si["providers"]["login-protocol"]["providers"]) == {"openid-connect", "saml"}  # docker-v2 는 DOCKER feature 를 켜야
    assert "TOKEN_EXCHANGE" in si["profileInfo"]["previewFeatures"] and "DOCKER" in si["profileInfo"]["disabledFeatures"]
    assert "oidc-usermodel-attribute-mapper" in {m["id"] for m in si["protocolMapperTypes"]["openid-connect"]}


def test_master_realm_bootstrap_admin(admin):
    assert "master" in {r["realm"] for r in admin.get_realms()}
    master = admin.get_realm("master")
    assert (master["accessTokenLifespan"], master["ssoSessionIdleTimeout"], master["ssoSessionMaxLifespan"]) == (60, 1800, 36000)
    assert master["sslRequired"] == "external" and master["eventsEnabled"] is False and master["adminEventsEnabled"] is False
    assert {"account", "account-console", "admin-cli", "broker", "master-realm", "security-admin-console"} <= {c["clientId"] for c in admin.get_clients()}
    (u,) = admin.get_users({"username": "admin", "exact": True})
    assert u["attributes"] == {"is_temporary_admin": ["true"]}
    assert {"admin", "default-roles-master"} <= {r["name"] for r in admin.get_realm_roles_of_user(u["id"])}


def test_new_realm_has_own_issuer_keys_and_clients(admin, realm, kc):
    rep = kc.get_realm(realm)
    assert rep["enabled"] and rep["realm"] == realm
    w = well_known(realm)
    assert w["issuer"] == f"{BASE}/realms/{realm}"
    kids = lambda r: {k["kid"] for k in requests.get(well_known(r)["jwks_uri"], timeout=10).json()["keys"]}  # noqa: E731
    assert kids(realm) and kids(realm).isdisjoint(kids("master"))  # realm 마다 자기 키 쌍
    clients = {c["clientId"] for c in kc.get_clients()}
    assert {"account", "account-console", "admin-cli", "broker", "realm-management", "security-admin-console"} <= clients
    assert "master-realm" not in clients  # 다른 realm 을 관리하는 `<realm>-realm` 클라이언트는 master 에만 생긴다
    assert f"{realm}-realm" in {c["clientId"] for c in admin.get_clients()}
    assert [r[0] for r in psql(f"select name from realm where name = '{realm}'")] == [realm]


def test_kcadm_cli_sees_realm(server, realm):
    out = kcadm("get", "realms", "--fields", "realm", "--format", "csv", "--noquotes").stdout
    assert realm in out.splitlines()


def test_online_sessions_are_persisted_in_db(realm, kc):
    create_user(kc, "alice", password="pw")
    r = requests.post(token_url(realm), data={"grant_type": "password", "client_id": "admin-cli", "username": "alice", "password": "pw"}, timeout=10)
    assert r.status_code == 200, r.text
    assert r.json()["session_state"]
    (realm_id,) = psql(f"select id from realm where name = '{realm}'")[0]
    rows = psql(f"select offline_flag, user_session_id from offline_user_session where realm_id = '{realm_id}'")
    assert [f for f, _ in rows] == ["0"]  # 온라인 세션인데 offline_* 테이블에 offline_flag='0' 으로 저장된다
    assert rows[0][1] == r.json()["session_state"]
    assert psql("select count(*) from information_schema.tables where table_schema = 'public' and table_name = 'user_session'") == [["0"]]
    (n,) = psql("select count(*) from information_schema.tables where table_schema = 'public'")[0]
    assert int(n) >= 100
    assert int(psql("select count(*) from databasechangelog")[0][0]) > 200  # 스키마는 Liquibase 가 관리


def _run_image(args, pattern, timeout=120):
    """`docker run --rm <IMAGE> <args>` 를 돌려 pattern 이 보이거나 종료될 때까지의 로그. 뜬 채로면 죽인다."""
    name = f"learn-kc-00-{int(time.time() * 1000)}"
    p = subprocess.Popen(["docker", "run", "--rm", "--name", name, IMAGE, *args], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    lines, deadline = [], time.monotonic() + timeout
    try:
        for line in p.stdout:
            lines.append(line.rstrip())
            if pattern in line or time.monotonic() > deadline:
                break
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)
        p.wait(timeout=30)
    return "\n".join(lines)


def test_production_mode_requires_https_or_http_enabled_and_hostname(server):
    log = _run_image(["start"], "ERROR")
    assert "Key material not provided to setup HTTPS" in log and "http-enabled" in log
    log = _run_image(["start", "--http-enabled=true"], "hostname is not configured")
    assert "hostname is not configured; either configure hostname, or set hostname-strict to false" in log
    log = _run_image(["start", "--http-enabled=true", "--hostname=localhost", "--db=dev-file"], "Profile prod activated", timeout=180)
    assert "Listening on: http://0.0.0.0:8080" in log and "Initializing master realm" in log


def test_dev_mode_effective_config(server):
    out = subprocess.run(["docker", "exec", "learn-keycloak", "/opt/keycloak/bin/kc.sh", "show-config"], capture_output=True, text=True, timeout=120).stdout
    cfg = {}
    for line in out.splitlines():
        line = line.strip()
        if line.startswith("kc.") and "=" in line:
            k, v = line.split("=", 1)
            cfg[k.strip()] = v.strip()
    assert cfg["kc.http-enabled"].startswith("true") and cfg["kc.hostname-strict"].startswith("false")
    assert cfg["kc.db"].startswith("postgres") and "(ENV)" in cfg["kc.db"]
    assert cfg["kc.db-password"].startswith("*******")
    assert make_admin().get_server_info()["profileInfo"]["name"] == "default"  # feature 프로필 이름 (preview 를 켜면 "preview")
