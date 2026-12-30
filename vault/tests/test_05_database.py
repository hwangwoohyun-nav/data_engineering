"""05 database secrets engine + PostgreSQL: 동적 role → 실제 PG 역할, lease revoke/만료 → DROP, rotate-root, static role, username_template, allowed_roles."""
import time

import hvac
import psycopg
import pytest

from conftest import PG, client, raw, unique, wait_for

MGR_PW = "learn-mgr-pw0"


def pg_admin():
    return psycopg.connect(**PG, autocommit=True, connect_timeout=5)


def pg_connect(user, password):
    return psycopg.connect(host=PG["host"], port=PG["port"], dbname=PG["dbname"], user=user, password=password, autocommit=True, connect_timeout=5)


def pg_role(name):
    with pg_admin() as a:
        return a.execute("select rolname, rolvaliduntil from pg_roles where rolname = %s", (name,)).fetchone()


@pytest.fixture(scope="module")
def mgr(reg):
    """Vault 가 쓸 PG 관리자 역할. rotate-root 가 비밀번호를 바꾸므로 compose 의 vaultadmin 대신 전용 역할을 만든다."""
    name = unique("mgr").replace("-", "_")
    with pg_admin() as a:
        a.execute(f"create role {name} with login createrole password '{MGR_PW}'")      # DDL 은 바인딩 불가
        a.execute(f"grant select on all tables in schema public to {name} with grant option")

    def cleanup():
        with pg_admin() as a:
            # 남은 동적 역할(v-…) 도 같이 치운다. reg 에 먼저 등록했으므로 마운트 해제(lease 폐기) 뒤에 돈다
            for (r,) in a.execute("select rolname from pg_roles where rolname like 'v-%%' or rolname like 'learn_%%'").fetchall():
                a.execute(f'revoke all privileges on all tables in schema public from "{r}" cascade')   # 관리자 역할이 재부여한 권한까지
                a.execute(f'drop owned by "{r}"'), a.execute(f'drop role if exists "{r}"')
    reg.add(cleanup)
    return name


@pytest.fixture(scope="module")
def db(reg, mgr, vault):
    mount = reg.mount("database", prefix="05db")
    vault.secrets.database.configure(
        name="pg", plugin_name="postgresql-database-plugin", mount_point=mount, allowed_roles=["reader", "tpl", "static-*"],
        connection_url="postgresql://{{username}}:{{password}}@postgres:5432/appdb?sslmode=disable",
        username=mgr, password=MGR_PW, password_authentication="scram-sha-256",
    )
    return mount


CREATE = [
    "CREATE ROLE \"{{name}}\" WITH LOGIN PASSWORD '{{password}}' VALID UNTIL '{{expiration}}';",
    "GRANT SELECT ON ALL TABLES IN SCHEMA public TO \"{{name}}\";",
]
# 플러그인 기본 revocation 은 시퀀스 권한까지 REVOKE 하려다 소유자가 아닌 관리자 역할에서 실패한다 → 명시한다
REVOKE = [
    "REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM \"{{name}}\";",
    "DROP ROLE IF EXISTS \"{{name}}\";",
]


# ---------------------------------------------------------------- 연결 설정

def test_connection_config_hides_password_and_verifies(vault, db, mgr):
    cfg = vault.secrets.database.read_connection("pg", mount_point=db)["data"]
    assert cfg["plugin_name"] == "postgresql-database-plugin" and cfg["allowed_roles"] == ["reader", "tpl", "static-*"]
    assert cfg["connection_details"]["username"] == mgr and "password" not in cfg["connection_details"]
    assert "{{username}}" in cfg["connection_details"]["connection_url"]          # 템플릿은 그대로 저장, 값은 안 보인다
    # verify_connection(기본 true): 틀린 비밀번호면 설정 자체가 거부된다
    with pytest.raises(hvac.exceptions.InvalidRequest, match="error creating database object|password authentication failed|failed to verify"):
        vault.secrets.database.configure(name="bad", plugin_name="postgresql-database-plugin", mount_point=db,
                                         connection_url="postgresql://{{username}}:{{password}}@postgres:5432/appdb?sslmode=disable",
                                         username=mgr, password="wrong")
    assert "bad" not in (vault.secrets.database.list_connections(mount_point=db)["data"]["keys"])


# ---------------------------------------------------------------- 동적 role

def test_dynamic_creds_create_real_pg_role_with_lease(vault, reg, db):
    vault.secrets.database.create_role("reader", db_name="pg", creation_statements=CREATE, default_ttl="1m", max_ttl="3m", mount_point=db)
    r = vault.secrets.database.generate_credentials("reader", mount_point=db)
    user, pw = r["data"]["username"], r["data"]["password"]
    assert user.startswith("v-root-reader-") and len(pw) >= 20            # v-<토큰 display_name>-<role>-<난수>-<unix time>
    assert r["lease_id"].startswith(f"{db}/creds/reader/") and r["lease_duration"] == 60 and r["renewable"] is True
    # PG 에 진짜 역할이 생겼고 VALID UNTIL 이 lease 만료쯤이다
    row = pg_role(user)
    assert row and row[1] is not None
    with pg_connect(user, pw) as c:
        assert c.execute("select current_user").fetchone()[0] == user
        assert c.execute("select count(*) from public.events").fetchone()[0] >= 1
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            c.execute("insert into public.events(v) values ('no')")
    # 두 번 부르면 다른 계정. 호출마다 하나씩 (누가 썼는지 추적되는 이유)
    r2 = vault.secrets.database.generate_credentials("reader", mount_point=db)
    assert r2["data"]["username"] != user
    # lease 조회: sys/leases/lookup
    lease = vault.sys.read_lease(lease_id=r["lease_id"])["data"]
    assert lease["renewable"] and 0 < lease["ttl"] <= 60 and lease["expire_time"]
    # 토큰 lookup 과 달리 lease 는 토큰 트리의 "비밀" 이다 → 03장 KV 와 달리 폐기 대상
    keys = vault.sys.list_leases(prefix=f"{db}/creds/reader", mount_point="")["data"]["keys"] if False else raw("LIST", f"sys/leases/lookup/{db}/creds/reader/").json()["data"]["keys"]
    assert len(keys) >= 2


def test_default_revocation_needs_privileges_and_role_is_read_at_revoke_time(vault, db):
    r = vault.secrets.database.generate_credentials("reader", mount_point=db)
    user = r["data"]["username"]
    # revocation_statements 를 안 줬으므로 플러그인 기본(REVOKE … ON ALL SEQUENCES … 포함) 이 돈다 → 관리자 역할이 시퀀스 소유자가 아니라 실패
    with pytest.raises(hvac.exceptions.InvalidRequest, match="could not perform all revocation statements: ERROR: permission denied for sequence"):
        vault.sys.revoke_lease(lease_id=r["lease_id"])
    assert pg_role(user) and vault.sys.read_lease(lease_id=r["lease_id"])["data"]["id"] == r["lease_id"]    # lease 도 역할도 남아 있다
    # role 에 revocation_statements 를 넣으면 **이미 발급된 lease** 의 폐기에도 적용된다 (폐기 때 role 을 읽는다)
    vault.secrets.database.create_role("reader", db_name="pg", creation_statements=CREATE, revocation_statements=REVOKE,
                                       default_ttl="1m", max_ttl="3m", mount_point=db)
    vault.sys.revoke_lease(lease_id=r["lease_id"])
    assert pg_role(user) is None


def test_renew_lease_is_capped_by_max_ttl(vault, db):
    r = vault.secrets.database.generate_credentials("reader", mount_point=db)
    out = vault.sys.renew_lease(lease_id=r["lease_id"], increment="2m")
    assert 115 <= out["lease_duration"] <= 120
    out = vault.sys.renew_lease(lease_id=r["lease_id"], increment="1h")
    assert out["lease_duration"] <= 180 and any("max_ttl" in w for w in out["warnings"])          # max_ttl 3m 에서 잘린다
    # PG 의 VALID UNTIL 은 renew 때 갱신되지 않는다 (renew_statements 가 없으면) → 실제 만료는 Vault 가 DROP 할 때
    vault.sys.revoke_lease(lease_id=r["lease_id"])


def test_revoke_lease_drops_role_and_breaks_open_connection(vault, db):
    r = vault.secrets.database.generate_credentials("reader", mount_point=db)
    user, pw = r["data"]["username"], r["data"]["password"]
    conn = pg_connect(user, pw)
    assert conn.execute("select 1").fetchone()[0] == 1
    vault.sys.revoke_lease(lease_id=r["lease_id"])
    # 기본 revocation statements 가 REVOKE … + DROP ROLE 을 한다. 세션이 열려 있어도 DROP 은 성공한다
    assert pg_role(user) is None
    with pytest.raises(hvac.exceptions.InvalidRequest, match="invalid lease"):
        vault.sys.read_lease(lease_id=r["lease_id"])
    # 열려 있던 연결은 끊기진 않지만 쓸모가 없어진다: 권한은 REVOKE 됐고(permission denied) 역할 조회는 invalid role OID
    with pytest.raises(psycopg.errors.Error, match="permission denied for table events|invalid role OID"):
        conn.execute("select count(*) from public.events").fetchone()
    with pytest.raises(psycopg.errors.Error, match="invalid role OID"):
        conn.execute("select current_user").fetchone()
    conn.close()
    with pytest.raises(psycopg.OperationalError, match="password authentication failed"):
        pg_connect(user, pw)


def test_lease_expiry_drops_role_automatically(vault, reg, db):
    vault.secrets.database.create_role("reader", db_name="pg", creation_statements=CREATE, revocation_statements=REVOKE, default_ttl="3s", max_ttl="3m", mount_point=db)
    r = vault.secrets.database.generate_credentials("reader", mount_point=db)
    user = r["data"]["username"]
    assert r["lease_duration"] == 3 and pg_role(user)
    wait_for(lambda: pg_role(user) is None, timeout=60, what="lease 만료 → DROP ROLE")
    vault.secrets.database.create_role("reader", db_name="pg", creation_statements=CREATE, revocation_statements=REVOKE, default_ttl="1m", max_ttl="3m", mount_point=db)


def test_revoking_token_revokes_its_leases(vault, reg, db):
    pol = reg.policy(f'path "{db}/creds/reader" {{ capabilities = ["read"] }}', prefix="05creds")
    tok = reg.token(policies=[pol], ttl="10m")
    c = client(token=tok["client_token"])
    r = c.secrets.database.generate_credentials("reader", mount_point=db)
    user = r["data"]["username"]
    assert pg_role(user)
    vault.auth.token.revoke(tok["client_token"])
    # 토큰이 죽으면 그 토큰으로 받은 lease 도 연쇄 폐기 → PG 역할 삭제 (01장의 "자식이 만든 비밀" 의 답: lease 가 있는 비밀은 사라진다)
    wait_for(lambda: pg_role(user) is None, timeout=30, what="토큰 폐기 → lease 폐기 → DROP")


def test_allowed_roles_and_ttl_validation(vault, db):
    vault.secrets.database.create_role("not-allowed", db_name="pg", creation_statements=CREATE, mount_point=db)
    with pytest.raises(hvac.exceptions.InternalServerError, match='"not-allowed" is not an allowed role'):    # 500 으로 온다
        vault.secrets.database.generate_credentials("not-allowed", mount_point=db)
    vault.secrets.database.delete_role("not-allowed", mount_point=db)
    # default_ttl > max_ttl 은 생성이 거부되지 않고, 발급 때 max_ttl 로 잘린다 (경고)
    vault.secrets.database.create_role("reader", db_name="pg", creation_statements=CREATE, revocation_statements=REVOKE, default_ttl="10m", max_ttl="1m", mount_point=db)
    r = vault.secrets.database.generate_credentials("reader", mount_point=db)
    assert r["lease_duration"] == 60 and any("max_ttl" in w for w in (r.get("warnings") or [])), r.get("warnings")
    vault.sys.revoke_lease(lease_id=r["lease_id"])
    vault.secrets.database.create_role("reader", db_name="pg", creation_statements=CREATE, revocation_statements=REVOKE, default_ttl="1m", max_ttl="3m", mount_point=db)
    # 없는 role
    with pytest.raises(hvac.exceptions.InvalidRequest, match="unknown role"):
        vault.secrets.database.generate_credentials("nope", mount_point=db)


def test_username_template_is_a_connection_setting(vault, db, mgr):
    # role 에 username_template 을 줘도 (모르는 파라미터라) 무시된다. 연결(config/<name>) 설정이다
    r = raw("POST", f"{db}/roles/tpl", json={"db_name": "pg", "creation_statements": CREATE, "revocation_statements": REVOKE,
                                             "default_ttl": "1m", "max_ttl": "2m", "username_template": "etl_{{.RoleName}}_{{random 6}}"})
    assert r.status_code == 204 and r.text == ""                 # 204 라 경고조차 전달되지 않는다. 조용히 무시
    assert vault.secrets.database.generate_credentials("tpl", mount_point=db)["data"]["username"].startswith("v-root-tpl-")
    # 연결 설정 갱신: password 를 안 보내면 저장된 값을 유지한다
    raw("POST", f"{db}/config/pg", json={"plugin_name": "postgresql-database-plugin", "allowed_roles": ["reader", "tpl", "static-*"],
                                        "connection_url": "postgresql://{{username}}:{{password}}@postgres:5432/appdb?sslmode=disable", "username": mgr,
                                        "username_template": "etl_{{.RoleName}}_{{random 6}}_{{unix_time}}"}).raise_for_status()
    r = vault.secrets.database.generate_credentials("tpl", mount_point=db)
    user = r["data"]["username"]
    assert user.startswith("etl_tpl_") and len(user.split("_")) == 4 and user.split("_")[3].isdigit()
    assert pg_role(user)
    vault.sys.revoke_lease(lease_id=r["lease_id"])
    assert vault.secrets.database.read_connection("pg", mount_point=db)["data"]["connection_details"]["username_template"].startswith("etl_")


# ---------------------------------------------------------------- rotate-root

def test_rotate_root_changes_manager_password_and_hides_it(vault, db, mgr):
    assert pg_connect(mgr, MGR_PW).execute("select 1").fetchone()[0] == 1
    vault.secrets.database.rotate_root_credentials("pg", mount_point=db)
    # 설정에 넣었던 비밀번호는 더 이상 안 통하고, 새 비밀번호는 Vault 만 안다 (read 에도 없다)
    with pytest.raises(psycopg.OperationalError, match="password authentication failed"):
        pg_connect(mgr, MGR_PW)
    assert "password" not in vault.secrets.database.read_connection("pg", mount_point=db)["data"]["connection_details"]
    # Vault 는 새 비밀번호로 계속 일한다
    r = vault.secrets.database.generate_credentials("reader", mount_point=db)
    assert pg_role(r["data"]["username"])
    vault.sys.revoke_lease(lease_id=r["lease_id"])


# ---------------------------------------------------------------- static role

def test_static_role_rotates_password_of_existing_user(vault, db, mgr):
    user = unique("static").replace("-", "_")
    with pg_admin() as a:
        a.execute(f"create role {user} with login password 'initial'")
        a.execute(f"grant {user} to {mgr} with admin option")        # PG16+: CREATEROLE 만으론 남이 만든 역할을 ALTER 못 한다
    vault.secrets.database.create_static_role("static-etl", db_name="pg", username=user, rotation_period="5s", mount_point=db,
                                              rotation_statements=["ALTER ROLE \"{{name}}\" WITH PASSWORD '{{password}}';"])
    role = vault.secrets.database.read_static_role("static-etl", mount_point=db)["data"]
    assert role["username"] == user and role["rotation_period"] == 5
    # 등록 즉시 한 번 회전된다: 'initial' 은 더 이상 안 통한다
    s1 = vault.secrets.database.get_static_credentials("static-etl", mount_point=db)["data"]
    assert s1["username"] == user and s1["password"] != "initial" and 0 < s1["ttl"] <= 5
    with pytest.raises(psycopg.OperationalError):
        pg_connect(user, "initial")
    assert pg_connect(user, s1["password"]).execute("select current_user").fetchone()[0] == user
    # static creds 는 lease 가 없다 (같은 사용자, 비밀번호만 바뀜). 누가 읽든 같은 값
    assert vault.secrets.database.get_static_credentials("static-etl", mount_point=db)["lease_id"] == ""
    # rotation_period 가 지나면 자동 회전
    s2 = wait_for(lambda: (lambda d: d if d["password"] != s1["password"] else None)(vault.secrets.database.get_static_credentials("static-etl", mount_point=db)["data"]),
                  timeout=30, what="자동 회전")
    assert s2["username"] == user and s2["last_vault_rotation"] > s1["last_vault_rotation"]
    # 수동 회전
    vault.secrets.database.rotate_static_role_credentials("static-etl", mount_point=db)
    s3 = vault.secrets.database.get_static_credentials("static-etl", mount_point=db)["data"]
    assert s3["password"] != s2["password"]
    # 같은 PG 사용자를 두 static role 이 가질 수 있다 (!) → 두 번째 role 이 등록 즉시 회전해 첫 role 의 비밀번호가 무효가 된다
    vault.secrets.database.create_static_role("static-dup", db_name="pg", username=user, rotation_period="1h", mount_point=db,
                                              rotation_statements=["ALTER ROLE \"{{name}}\" WITH PASSWORD '{{password}}';"])
    dup = vault.secrets.database.get_static_credentials("static-dup", mount_point=db)["data"]
    assert dup["password"] != s3["password"]
    with pytest.raises(psycopg.OperationalError):
        pg_connect(user, s3["password"])
    assert pg_connect(user, dup["password"]).execute("select 1").fetchone()[0] == 1
    vault.secrets.database.delete_static_role("static-dup", mount_point=db)
    vault.secrets.database.delete_static_role("static-etl", mount_point=db)
    with pg_admin() as a:
        a.execute(f"drop role {user}")        # static role 삭제는 PG 사용자를 지우지 않는다 (우리가 만든 것)


# ---------------------------------------------------------------- reset, 마운트 삭제 시 정리

def test_reset_connection_and_unmount_revokes_all_leases(vault, reg, db):
    vault.secrets.database.reset_connection("pg", mount_point=db)          # 플러그인 연결 재시작. 설정은 유지
    r = vault.secrets.database.generate_credentials("reader", mount_point=db)
    user = r["data"]["username"]
    assert pg_role(user)
    # 마운트를 내리면 그 마운트의 lease 가 전부 폐기된다 → PG 역할도 DROP
    vault.sys.disable_secrets_engine(path=db)
    reg._cleanups = [fn for fn in reg._cleanups if "disable_secrets_engine" not in repr(fn.__code__.co_names)]
    wait_for(lambda: pg_role(user) is None, timeout=30, what="unmount → lease 폐기 → DROP")
