"""06 lease, cubbyhole, response wrapping: lookup/renew/revoke/revoke-prefix/revoke-force/tidy, 토큰 폐기 → lease 연쇄, cubbyhole 격리, wrap/unwrap/lookup/rewrap, creation_path 변조 탐지."""
import time

import hvac
import psycopg
import pytest

from conftest import ROOT_TOKEN, client, raw, wait_for
from test_05_database import CREATE, REVOKE, db, mgr, pg_role  # noqa: F401  (db/mgr 픽스처 재사용)


@pytest.fixture(scope="module")
def kv(reg):
    return reg.mount("kv", prefix="06", options={"version": "2"})


@pytest.fixture(scope="module")
def reader(vault, db):
    vault.secrets.database.create_role("reader", db_name="pg", creation_statements=CREATE, revocation_statements=REVOKE,
                                       default_ttl="2m", max_ttl="4m", mount_point=db)
    return "reader"


def creds(vault, db, role="reader"):
    return vault.secrets.database.generate_credentials(role, mount_point=db)


# ---------------------------------------------------------------- lease 기본

def test_lease_fields_and_lookup_list(vault, db, reader):
    r = creds(vault, db)
    assert r["lease_id"].startswith(f"{db}/creds/reader/") and r["lease_duration"] == 120 and r["renewable"] is True
    info = vault.sys.read_lease(lease_id=r["lease_id"])["data"]
    assert info["id"] == r["lease_id"] and info["renewable"] is True and 0 < info["ttl"] <= 120
    assert info["issue_time"] and info["expire_time"] and info["last_renewal"] is None
    # LIST sys/leases/lookup/<prefix> 로 lease id 목록 (값은 안 보인다)
    keys = raw("LIST", f"sys/leases/lookup/{db}/creds/reader/").json()["data"]["keys"]
    assert r["lease_id"].rsplit("/", 1)[1] in keys
    # KV 읽기엔 lease 가 없다 (lease_id "", lease_duration 0) → 폐기 대상이 아니다
    vault.secrets.kv.v2.create_or_update_secret(path="a", secret={"v": "1"}, mount_point="learn-06-x") if False else None
    vault.sys.revoke_lease(lease_id=r["lease_id"])


def test_renew_updates_last_renewal_and_caps_at_max_ttl(vault, db, reader):
    r = creds(vault, db)
    out = vault.sys.renew_lease(lease_id=r["lease_id"], increment="3m")
    assert 175 <= out["lease_duration"] <= 180 and out["lease_id"] == r["lease_id"]
    info = vault.sys.read_lease(lease_id=r["lease_id"])["data"]
    assert info["last_renewal"] is not None
    out = vault.sys.renew_lease(lease_id=r["lease_id"], increment="1h")
    assert out["lease_duration"] <= 240 and any("max_ttl" in w for w in out["warnings"])     # issue_time 기준 max_ttl 4m
    vault.sys.revoke_lease(lease_id=r["lease_id"])
    with pytest.raises(hvac.exceptions.InvalidRequest, match="lease not found"):
        vault.sys.renew_lease(lease_id=r["lease_id"])
    with pytest.raises(hvac.exceptions.InvalidRequest, match="invalid lease"):
        vault.sys.read_lease(lease_id=r["lease_id"])


def test_revoke_prefix_revokes_everything_under_a_path(vault, db, reader):
    users = [creds(vault, db)["data"]["username"] for _ in range(3)]
    assert all(pg_role(u) for u in users)
    vault.sys.revoke_prefix(prefix=f"{db}/creds/reader")          # 마운트/role 단위로 한꺼번에 (sudo)
    wait_for(lambda: all(pg_role(u) is None for u in users), timeout=30, what="revoke-prefix → DROP")
    assert raw("LIST", f"sys/leases/lookup/{db}/creds/reader/").status_code == 404      # 남은 lease 없음


def test_revoke_force_drops_lease_even_if_backend_fails(vault, db, mgr):
    # revocation 이 항상 실패하는 role
    vault.secrets.database.create_role("broken", db_name="pg", creation_statements=CREATE, revocation_statements=["SELECT 1/0;"],
                                       default_ttl="5m", max_ttl="10m", mount_point=db)
    raw("POST", f"{db}/config/pg", json={"plugin_name": "postgresql-database-plugin", "allowed_roles": ["reader", "broken"],
                                        "connection_url": "postgresql://{{username}}:{{password}}@postgres:5432/appdb?sslmode=disable", "username": mgr}).raise_for_status()
    r = creds(vault, db, "broken")
    user = r["data"]["username"]
    with pytest.raises(hvac.exceptions.InvalidRequest, match="division by zero"):
        vault.sys.revoke_lease(lease_id=r["lease_id"])
    assert pg_role(user) and vault.sys.read_lease(lease_id=r["lease_id"])["data"]["id"]
    # revoke-force: 백엔드 오류를 무시하고 Vault 쪽 lease 만 지운다 → PG 역할이 고아로 남는다 (수동 정리 필요)
    vault.sys.revoke_force(prefix=f"{db}/creds/broken")
    with pytest.raises(hvac.exceptions.InvalidRequest):
        vault.sys.read_lease(lease_id=r["lease_id"])
    assert pg_role(user) is not None
    # 고아 역할 수동 정리: 권한을 준 쪽(관리자 역할) 이 거둬야 한다. superuser 의 REVOKE 는 소유자 명의라 남이 준 권한엔 효과가 없다
    from test_05_database import MGR_PW, pg_connect
    with pg_connect(mgr, MGR_PW) as a:
        a.execute(f'revoke all privileges on all tables in schema public from "{user}"'); a.execute(f'drop role "{user}"')
    assert pg_role(user) is None
    # tidy: 만료됐는데 남은 lease 항목 정리 (비동기, 202)
    assert raw("POST", "sys/leases/tidy").status_code == 202


def test_lease_count_and_irrevocable_listing(vault, db, reader):
    r = creds(vault, db)
    assert raw("GET", "sys/leases/count").status_code == 404                  # type=irrevocable 이 필수
    # 실패한 이전 실행이 마운트를 지운 뒤 남긴 lease 가 irrevocable 로 남을 수 있다(예: learn-05db-…/creds/…) → `lease revoke -force -prefix` 로 치운다
    counts = raw("GET", "sys/leases/count?type=irrevocable").json()["data"]
    irrevocable = raw("GET", "sys/leases?type=irrevocable").json()["data"]
    assert counts["lease_count"] == irrevocable["lease_count"] == len(irrevocable["leases"])
    assert not [l for l in irrevocable["leases"] if l["lease_id"].startswith(f"{db}/")]   # 재시도 한도를 넘긴 lease 만 여기 온다; 이 모듈의 것은 없다
    vault.sys.revoke_lease(lease_id=r["lease_id"])


def test_token_revocation_cascades_to_leases(vault, reg, db, reader):
    pol = reg.policy(f'path "{db}/creds/reader" {{ capabilities = ["read"] }}\npath "sys/leases/lookup" {{ capabilities = ["update"] }}', prefix="06creds")
    tok = reg.token(policies=[pol], ttl="10m")
    c = client(token=tok["client_token"])
    r = c.secrets.database.generate_credentials("reader", mount_point=db)
    # 토큰은 자기 lease 를 lookup/renew 할 수 있다 (default 정책: sys/leases/lookup, sys/leases/renew)
    assert c.sys.read_lease(lease_id=r["lease_id"])["data"]["id"] == r["lease_id"]
    assert c.sys.renew_lease(lease_id=r["lease_id"], increment="2m")["lease_duration"] >= 115
    # 하지만 revoke 는 default 에 없다
    with pytest.raises(hvac.exceptions.Forbidden):
        c.sys.revoke_lease(lease_id=r["lease_id"])
    vault.auth.token.revoke(tok["client_token"])
    wait_for(lambda: pg_role(r["data"]["username"]) is None, timeout=30, what="토큰 폐기 → lease")


# ---------------------------------------------------------------- cubbyhole

def test_cubbyhole_is_private_even_from_root_and_dies_with_token(vault, reg):
    tok = reg.token(policies=["default"], ttl="10m")
    c = client(token=tok["client_token"])
    c.write("cubbyhole/secret", v="only-mine")
    assert c.read("cubbyhole/secret")["data"] == {"v": "only-mine"}
    assert c.list("cubbyhole")["data"]["keys"] == ["secret"]
    # 루트도 남의 cubbyhole 을 못 본다: 경로가 토큰 기준이라 루트의 cubbyhole 이 보일 뿐이다
    assert vault.read("cubbyhole/secret") is None
    # cubbyhole 은 토큰마다 따로. lease 없음, 버전 없음
    other = client(token=reg.token(policies=["default"], ttl="10m")["client_token"])
    assert other.read("cubbyhole/secret") is None
    vault.auth.token.revoke(tok["client_token"])
    with pytest.raises(hvac.exceptions.Forbidden):
        c.read("cubbyhole/secret")
    # 토큰이 죽으면 그 cubbyhole 데이터는 복구 불가 (저장소에서 삭제)


# ---------------------------------------------------------------- response wrapping

def test_wrap_any_response_and_unwrap_once(vault, reg, kv):
    vault.secrets.kv.v2.create_or_update_secret(path="db", secret={"password": "s3cret"}, mount_point=kv)
    r = raw("GET", f"{kv}/data/db", headers={"X-Vault-Wrap-TTL": "120"}).json()
    assert r["data"] is None and r["auth"] is None                    # 진짜 응답은 안 온다
    w = r["wrap_info"]
    assert w["token"].startswith("hvs.") and w["ttl"] == 120 and w["creation_path"] == f"{kv}/data/db" and w["accessor"]
    assert "wrapped_accessor" not in w                                 # auth 응답을 감쌌을 때만 들어온다
    # wrapping 토큰은 정책 response-wrapping, 1회용(num_uses 1), 고아
    d = vault.auth.token.lookup(w["token"])["data"]
    assert d["policies"] == ["response-wrapping"] and d["num_uses"] == 1 and d["orphan"] is True and 0 < d["ttl"] <= 120
    # lookup 은 소비하지 않는다 (토큰 없이, body 에 토큰)
    lk = raw("POST", "sys/wrapping/lookup", token=None, json={"token": w["token"]}).json()["data"]
    assert lk["creation_path"] == f"{kv}/data/db" and lk["creation_ttl"] == 120 and lk["creation_time"]
    # unwrap: wrapping 토큰 자신으로
    got = client(token=w["token"]).sys.unwrap()
    assert got["data"]["data"] == {"password": "s3cret"} and got["data"]["metadata"]["version"] == 1
    # 두 번째는 400. 토큰도 사라졌다
    with pytest.raises(hvac.exceptions.InvalidRequest, match="wrapping token is not valid or does not exist"):
        client(token=w["token"]).sys.unwrap()
    wait_for(lambda: raw("POST", "auth/token/lookup", json={"token": w["token"]}).status_code == 403, timeout=5, what="wrapping 토큰 폐기")
    # 권한 있는 토큰이 body 로 unwrap 해도 된다 (예: 운영자가 대신)
    w2 = raw("GET", f"{kv}/data/db", headers={"X-Vault-Wrap-TTL": "60"}).json()["wrap_info"]
    assert vault.sys.unwrap(token=w2["token"])["data"]["data"]["password"] == "s3cret"


def test_wrapping_token_expires_and_cannot_do_anything_else(vault, kv):
    w = raw("GET", f"{kv}/data/db", headers={"X-Vault-Wrap-TTL": "2"}).json()["wrap_info"]
    # wrapping 토큰으로 다른 걸 하려 하면 403 (response-wrapping 정책은 unwrap 류만 허용)
    assert raw("GET", f"{kv}/data/db", token=w["token"]).status_code == 403
    time.sleep(3)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="wrapping token is not valid or does not exist"):
        client(token=w["token"]).sys.unwrap()


def test_rewrap_rotates_token_and_keeps_creation_path(vault, kv):
    w = raw("GET", f"{kv}/data/db", headers={"X-Vault-Wrap-TTL": "300"}).json()["wrap_info"]
    # 전달 지연으로 TTL 을 늘려야 할 때: 내용은 그대로, 새 토큰. 옛 토큰은 즉시 무효
    # rewrap 은 default 정책에 없고(wrap/lookup/unwrap 만) wrapping 토큰 자신도 못 한다 → 권한 있는 중개자가 한다
    assert raw("POST", "sys/wrapping/rewrap", token=None, json={"token": w["token"]}).status_code == 403
    assert raw("POST", "sys/wrapping/rewrap", token=w["token"]).status_code == 403
    # 그리고 wrapping 토큰을 다른 요청의 인증에 쓰면 (거부되더라도) 1회 사용이 소진돼 토큰이 사라진다 (!)
    wait_for(lambda: raw("POST", "sys/wrapping/lookup", token=None, json={"token": w["token"]}).status_code == 400, timeout=5, what="소진")
    w = raw("GET", f"{kv}/data/db", headers={"X-Vault-Wrap-TTL": "300"}).json()["wrap_info"]
    nw = raw("POST", "sys/wrapping/rewrap", json={"token": w["token"]}).json()["wrap_info"]
    assert nw["token"] != w["token"] and nw["creation_path"] == f"{kv}/data/db"
    with pytest.raises(hvac.exceptions.InvalidRequest):
        client(token=w["token"]).sys.unwrap()
    assert client(token=nw["token"]).sys.unwrap()["data"]["data"]["password"] == "s3cret"


def test_wrap_arbitrary_data_and_detect_tampering_via_creation_path(vault, reg, kv):
    # 아무 데이터나 감싸기: sys/wrapping/wrap
    w = raw("POST", "sys/wrapping/wrap", headers={"X-Vault-Wrap-TTL": "60"}, json={"api_key": "abc"}).json()["wrap_info"]
    assert w["creation_path"] == "sys/wrapping/wrap"
    assert client(token=w["token"]).sys.unwrap()["data"] == {"api_key": "abc"}
    # 시나리오: 중간자가 wrapped secret_id 를 가로채 unwrap 해서 본 뒤, 들키지 않으려고 같은 내용을 다시 wrap 해 전달한다
    orig = raw("GET", f"{kv}/data/db", headers={"X-Vault-Wrap-TTL": "60"}).json()["wrap_info"]
    stolen = client(token=orig["token"]).sys.unwrap()                          # 중간자가 열었다
    forged = raw("POST", "sys/wrapping/wrap", headers={"X-Vault-Wrap-TTL": "60"}, json=stolen["data"]).json()["wrap_info"]
    # 수신자: 열기 전에 lookup 으로 creation_path 를 검사한다 → 기대한 경로가 아니다
    lk = raw("POST", "sys/wrapping/lookup", token=None, json={"token": forged["token"]}).json()["data"]
    assert lk["creation_path"] == "sys/wrapping/wrap" != f"{kv}/data/db"
    # 혹은 원래 토큰을 그대로 전달받았다면 unwrap 이 실패해서 들킨다
    with pytest.raises(hvac.exceptions.InvalidRequest):
        client(token=orig["token"]).sys.unwrap()


def test_wrapped_auth_response_carries_wrapped_accessor(vault, reg):
    # 토큰 생성 응답을 감싸면 wrapped_accessor 로 (unwrap 하지 않고도) 그 토큰을 폐기할 수 있다
    r = raw("POST", "auth/token/create", headers={"X-Vault-Wrap-TTL": "60"}, json={"policies": ["default"], "ttl": "5m"}).json()
    w = r["wrap_info"]
    assert w["wrapped_accessor"] and w["creation_path"] == "auth/token/create"
    inner = vault.auth.token.lookup_accessor(w["wrapped_accessor"])["data"]
    assert inner["policies"] == ["default"]
    vault.auth.token.revoke_accessor(w["wrapped_accessor"])
    # 감싼 토큰이 이미 폐기됐으니 unwrap 해도 쓸모없는 토큰이 나온다
    got = client(token=w["token"]).sys.unwrap()
    assert raw("GET", "auth/token/lookup-self", token=got["auth"]["client_token"]).status_code == 403


def test_cli_wrap_and_unwrap(vault_cli, kv):
    import json
    out = json.loads(vault_cli("kv", "get", "-wrap-ttl=60s", "-format=json", f"-mount={kv}", "db"))
    tok = out["wrap_info"]["token"]
    assert out["wrap_info"]["creation_path"] == f"{kv}/data/db"
    assert json.loads(vault_cli("unwrap", "-format=json", tok))["data"]["data"]["password"] == "s3cret"
    p = vault_cli("unwrap", tok, check=False)
    assert p.returncode == 2 and "wrapping token is not valid" in p.stderr
