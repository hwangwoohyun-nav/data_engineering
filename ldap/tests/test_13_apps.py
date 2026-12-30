"""notes/13-apps.md 의 증거: Grafana(ldap.toml: search → bind → 그룹→역할, sync) 와 PostgreSQL(pg_hba ldap: simple bind / search+bind) 의 LDAP 로그인 순서를 서버 로그로 추적."""
import re
import subprocess
import time

import pytest
import requests
from ldap3 import MODIFY_ADD, MODIFY_DELETE, MODIFY_REPLACE

from conftest import ADMIN_PW, ENV, GROUPS, PEOPLE, USER_PW, docker_logs, search, unique, user_dn, wait_for

GRAFANA = "http://127.0.0.1:13900"
GF_ADMIN = ("admin", ENV.get("LEARN_GRAFANA_PASSWORD", "learn-grafana-pw0"))
PG = "learn-ldap-postgres"


@pytest.fixture(scope="module")
def apps(ldap_server):
    try:
        assert requests.get(f"{GRAFANA}/api/health", timeout=3).ok
        subprocess.run(["docker", "exec", PG, "pg_isready", "-U", "postgres"], check=True, capture_output=True, timeout=10)
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"apps 프로필(grafana/postgres-ldap) 없음 (docker compose --profile apps up -d): {e}")


def gf_login(user, password):
    s = requests.Session()
    r = s.post(f"{GRAFANA}/login", json={"user": user, "password": password}, timeout=10)
    return r.status_code, s


def gf_admin(path, method="get", **kw):
    r = getattr(requests, method)(f"{GRAFANA}{path}", auth=GF_ADMIN, timeout=10, **kw)
    return r.status_code, (r.json() if r.content else None)


def psql(user, password, db, sql="select current_user"):
    r = subprocess.run(["docker", "exec", "-e", f"PGPASSWORD={password}", PG, "psql", "-h", "127.0.0.1", "-U", user, "-d", db, "-tAc", sql],
                       capture_output=True, text=True, timeout=30)
    return r.returncode, (r.stdout.strip() or r.stderr.strip())


def ldap_ops(marker_time):
    return [l for l in docker_logs("30s").splitlines() if ("BIND dn=" in l or "SRCH base=" in l or "filter=" in l)]


def test_grafana_login_is_search_then_bind_then_group_lookup(apps):
    before = time.time()
    status, s = gf_login("alice", USER_PW)
    assert status == 200  # 예측 1 맞음
    me = s.get(f"{GRAFANA}/api/user", timeout=10).json()
    assert me["login"] == "alice" and me["email"] == "alice@learn.local" and me["name"] == "Alice Kim"
    assert me["isExternal"] and me["authLabels"] == ["LDAP"] and me["isGrafanaAdmin"] is True  # cn=admins → grafana_admin
    orgs = s.get(f"{GRAFANA}/api/user/orgs", timeout=10).json()
    assert orgs[0]["role"] == "Admin"
    log = wait_for(lambda: docker_logs("20s") if f'BIND dn="{user_dn("alice")}"' in docker_logs("20s") else None, what="bind 로그")
    log = log[log.rindex('BIND dn="cn=svc-grafana,ou=services,dc=learn,dc=local"'):]  # 마지막 로그인부터
    user_search = log.index('filter="(|(uid=alice))"')  # Grafana 는 search_filter 를 (|…) 로 감싼다
    group_search = log.index('filter="(&(objectClass=groupOfNames)(member=uid=alice,ou=people,dc=learn,dc=local))"')
    user_bind = log.index(f'BIND dn="{user_dn("alice")}"')
    assert user_search < group_search < user_bind  # 예측 2 맞음: 서비스 계정 bind → 사용자 검색 → 그룹 검색 → 사용자 DN 으로 bind
    assert gf_login("alice", "nope")[0] == 401 and gf_login("nobody", USER_PW)[0] == 401
    log = docker_logs("10s")
    assert 'filter="(|(uid=nobody))"' in log and f'BIND dn="{user_dn("nobody")}"' not in log  # 없는 사용자는 bind 까지 안 간다


def test_grafana_group_mapping_and_sync(apps, admin):
    status, info = gf_admin("/api/admin/ldap/carol")
    assert status == 200 and [r["orgRole"] for r in info["roles"] if r["orgRole"]] == ["Viewer"]  # analysts 는 매핑 없음 → "*" Viewer
    status, _ = gf_login("carol", USER_PW)
    assert status == 200
    assert admin.modify(f"cn=data-eng,{GROUPS}", {"member": [(MODIFY_ADD, [user_dn("carol")])]}), admin.result
    try:
        status, info = gf_admin("/api/admin/ldap/carol")
        assert [r["orgRole"] for r in info["roles"] if r["orgRole"]] == ["Editor"]  # LDAP 조회는 즉시 반영
        uid = gf_admin("/api/users/lookup", params={"loginOrEmail": "carol"})[1]["id"]
        assert gf_admin(f"/api/users/{uid}/orgs")[1][0]["role"] == "Viewer"  # 예측 3 맞음: Grafana 의 역할은 다음 로그인/sync 까지 옛 값
        assert gf_admin(f"/api/admin/ldap/sync/{uid}", "post")[0] == 200
        assert gf_admin(f"/api/users/{uid}/orgs")[1][0]["role"] == "Editor"
    finally:
        assert admin.modify(f"cn=data-eng,{GROUPS}", {"member": [(MODIFY_DELETE, [user_dn("carol")])]}), admin.result
    assert gf_admin(f"/api/admin/ldap/sync/{uid}", "post")[0] == 200
    assert gf_admin(f"/api/users/{uid}/orgs")[1][0]["role"] == "Viewer"
    assert gf_admin("/api/admin/ldap/status")[1][0]["available"] is True


def test_grafana_disabled_user_locked_and_removed(apps, admin, ou):
    uid = unique("gf")
    dn = f"uid={uid},{PEOPLE}"
    assert admin.add(dn, ["inetOrgPerson"], {"cn": "G F", "sn": "F", "givenName": "G", "mail": f"{uid}@learn.local", "userPassword": USER_PW}), admin.result
    try:
        assert gf_login(uid, USER_PW)[0] == 200
        gid = gf_admin("/api/users/lookup", params={"loginOrEmail": uid})[1]["id"]
        assert admin.delete(dn)
        assert gf_login(uid, USER_PW)[0] == 401  # 예측 4 맞음: 매 로그인마다 LDAP 를 본다
        status, body = gf_admin(f"/api/admin/ldap/sync/{gid}", "post")
        assert status == 400 and body["message"].startswith("User not found in LDAP. Disabled the user")
        assert gf_admin(f"/api/users/{gid}")[1]["isDisabled"] is True  # sync 가 LDAP 에 없는 사용자를 비활성화
    finally:
        search(admin, PEOPLE, f"(uid={uid})", attributes=[]) and admin.delete(dn)
        gf_admin(f"/api/admin/users/{gid}", "delete")


def test_postgres_simple_bind_builds_dn_from_prefix_suffix(apps):
    subprocess.run(["docker", "exec", PG, "psql", "-U", "postgres", "-c", "CREATE DATABASE simplebind", "-c", "CREATE ROLE alice LOGIN"], capture_output=True)
    rc, out = psql("alice", USER_PW, "simplebind")
    assert rc == 0 and out == "alice"  # 예측 5 맞음
    log = docker_logs("10s")
    line = [l for l in log.splitlines() if f'BIND dn="{user_dn("alice")}"' in l][-1]
    conn_id = re.search(r"conn=\d+", line).group()
    assert not [l for l in log.splitlines() if f"{conn_id} op=" in l and "SRCH" in l]  # 그 연결엔 검색이 없다: DN 조립 → bind (같은 시간대 다른 테스트의 검색과 섞이지 않게 conn 으로 본다)
    rc, out = psql("alice", "wrong", "simplebind")
    assert rc != 0 and 'LDAP authentication failed for user "alice"' in out  # 예측 틀림: 메서드 이름이 메시지에 드러난다
    rc, out = psql("bob", USER_PW, "simplebind")
    assert rc != 0 and 'role "bob" does not exist' in out  # LDAP 에선 맞아도 PostgreSQL 에 역할이 없으면 실패 (PG19: 없는 역할도 LDAP bind 뒤에 알려준다)
    assert f'BIND dn="{user_dn("bob")}"' in docker_logs("10s")  # 예측 틀림: 역할 유무와 상관없이 LDAP bind 를 먼저 한다


def test_postgres_search_bind_uses_service_account_and_filter(apps):
    subprocess.run(["docker", "exec", PG, "psql", "-U", "postgres", "-c", "CREATE DATABASE searchbind", "-c", 'CREATE ROLE "alice@learn.local" LOGIN'], capture_output=True)
    rc, out = psql("alice@learn.local", USER_PW, "searchbind")
    assert rc == 0 and out == "alice@learn.local"  # 예측 6 맞음: 로그인 이름이 uid 가 아니어도 필터로 찾는다
    log = docker_logs("10s")
    log = log[log.rindex('BIND dn="cn=svc-etl,ou=services,dc=learn,dc=local"'):]
    assert log.index('filter="(mail=alice@learn.local)"') < log.index(f'BIND dn="{user_dn("alice")}"')
    rc, out = psql("alice@learn.local", "wrong", "searchbind")
    assert rc != 0 and "LDAP authentication failed" in out
    pg_log = subprocess.run(["docker", "logs", "--since", "10s", PG], capture_output=True, text=True).stderr + ""
    assert "LDAP login failed for user" in pg_log  # 서버 로그엔 LDAP 단계가 남는다
