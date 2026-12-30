"""14 데이터 엔지니어링 연계: hvac 클라이언트 패턴(타임아웃/재시도/토큰 갱신), 파이프라인의 동적 DB 계정 빌리기·반납(psycopg), KV → env(CLI kv get -field),
Terraform vault 프로바이더(state 에 남는 비밀 vs write-only/ephemeral). Airflow Vault secrets backend 는 airflow 주제(tests/test_17_vault_secrets.py)."""
import json
import os
import shutil
import subprocess
import threading
import time

import hvac
import psycopg
import pytest
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from conftest import ADDR, CLI, ROOT, ROOT_TOKEN, client, raw, unique, wait_for
from test_05_database import CREATE, MGR_PW, REVOKE, PG, db, mgr, pg_connect, pg_role   # noqa: F401

TERRAFORM = os.environ.get("LEARN_TERRAFORM") or shutil.which("terraform") or os.path.expanduser("~/.local/bin/terraform")
TF_CONFIG = ROOT / "manifests" / "14-terraform"
PLUGIN_CACHE = ROOT.parent / "terraform" / ".terraform.d" / "plugin-cache"


@pytest.fixture(scope="module")
def kv(reg):
    return reg.mount("kv", prefix="14", options={"version": "2"})


# ---------------------------------------------------------------- hvac 클라이언트 패턴

def test_hvac_client_timeout_retry_and_token_renewal(vault, reg, kv):
    # 1) hvac 는 기본 타임아웃이 없다(무한 대기). 운영 코드는 timeout 을 준다. 응답 없는 주소로 확인
    c = hvac.Client(url="http://10.255.255.1:8200", token="x", timeout=1)
    t0 = time.monotonic()
    with pytest.raises(requests.exceptions.ConnectionError):
        c.sys.is_initialized()
    assert time.monotonic() - t0 < 5
    # 2) 재시도도 기본 없음. requests 세션에 Retry 어댑터를 붙여 503(봉인/standby 전환) 을 재시도한다
    calls = []
    class Flaky(HTTPAdapter):
        def send(self, request, **kw):
            calls.append(request.url)
            if len(calls) == 1:
                r = requests.Response(); r.status_code = 503; r._content = b'{"errors":["Vault is sealed"]}'; r.headers["Content-Type"] = "application/json"; r.request = request; r.url = request.url
                return r
            return super().send(request, **kw)
    s = requests.Session()
    s.mount("http://", Flaky(max_retries=Retry(total=0)))
    c = hvac.Client(url=ADDR, token=ROOT_TOKEN, session=s, timeout=5)
    with pytest.raises(hvac.exceptions.VaultDown):                              # 첫 503 → VaultDown (재시도 없음; 호출자가 재시도해야 한다)
        c.sys.list_mounted_secrets_engines()
    assert c.sys.is_sealed() is False and len(calls) == 2
    # Retry(status_forcelist=[503]) 를 주면 어댑터 수준에서 투명하게 재시도된다
    calls.clear()
    s2 = requests.Session(); s2.mount("http://", Flaky(max_retries=Retry(total=2, status_forcelist=[503], backoff_factor=0.1, allowed_methods=None, raise_on_status=False)))
    # Flaky.send 가 직접 503 을 돌려주므로 urllib3 재시도는 안 걸린다 → 재시도는 호출 쪽 루프로 보여 준다
    def with_retry(fn, tries=3):
        for i in range(tries):
            try:
                return fn()
            except hvac.exceptions.VaultDown:
                time.sleep(0.1)
        raise
    assert "sys/" in with_retry(lambda: hvac.Client(url=ADDR, token=ROOT_TOKEN, session=s2, timeout=5).sys.list_mounted_secrets_engines()["data"]) and len(calls) == 2
    # 3) 토큰 갱신: 짧은 TTL 토큰을 갱신 스레드가 renew_self 로 살려 둔다. 안 하면 만료
    tok = reg.token(policies=["default"], ttl="4s", renewable=True)
    short = client(token=tok["client_token"])
    stop = threading.Event()
    def renewer():
        while not stop.wait(1.5):
            short.auth.token.renew_self(increment="4s")
    th = threading.Thread(target=renewer, daemon=True); th.start()
    time.sleep(7)
    assert short.auth.token.lookup_self()["data"]["ttl"] > 0                       # 7초 뒤에도 살아 있다
    stop.set(); th.join()
    tok2 = reg.token(policies=["default"], ttl="3s")
    time.sleep(4)
    with pytest.raises(hvac.exceptions.Forbidden):                                 # 갱신 안 한 쪽은 만료
        client(token=tok2["client_token"]).auth.token.lookup_self()


# ---------------------------------------------------------------- 동적 DB 계정 빌리기/반납

def test_pipeline_borrows_dynamic_db_creds_and_returns_them(vault, reg, db, mgr):
    vault.secrets.database.create_role("etl", db_name="pg", creation_statements=CREATE, revocation_statements=REVOKE, default_ttl="10m", max_ttl="1h", mount_point=db)
    # allowed_roles 에 etl 을 추가 (05장 fixture 는 reader/tpl/static-* 만)
    vault.secrets.database.configure(name="pg", plugin_name="postgresql-database-plugin", mount_point=db, allowed_roles=["reader", "tpl", "static-*", "etl"],
                                     connection_url="postgresql://{{username}}:{{password}}@postgres:5432/appdb?sslmode=disable", username=mgr, password=MGR_PW, password_authentication="scram-sha-256")
    pol = reg.policy(f'path "{db}/creds/etl" {{ capabilities = ["read"] }}\npath "sys/leases/revoke" {{ capabilities = ["update"] }}', prefix="etl")
    job = client(token=reg.token(policies=[pol], ttl="30m")["client_token"])

    def run_pipeline():
        """파이프라인 패턴: 시작 때 빌리고(creds), 일하고, finally 에서 반납(revoke). lease TTL 은 '반납을 잊었을 때' 의 안전망."""
        cred = job.secrets.database.generate_credentials("etl", mount_point=db)
        user, pw, lease = cred["data"]["username"], cred["data"]["password"], cred["lease_id"]
        try:
            with pg_connect(user, pw) as conn:
                n = conn.execute("select count(*) from events").fetchone()[0]
                with pytest.raises(psycopg.errors.InsufficientPrivilege):            # SELECT 만 허용된 계정
                    conn.execute("insert into events(v) values ('x')")
            return user, lease, n
        finally:
            job.sys.revoke_lease(lease_id=lease)
    user, lease, n = run_pipeline()
    assert n >= 0 and pg_role(user) is None                                        # 반납 즉시 PG 역할 삭제
    with pytest.raises(hvac.exceptions.InvalidRequest, match="invalid lease"):
        vault.sys.read_lease(lease_id=lease)
    # 반납을 잊으면 lease TTL 까지 계정이 살아 있다 → 짧은 TTL + 명시적 revoke 가 정석. 동시 실행 둘은 서로 다른 계정
    a = job.secrets.database.generate_credentials("etl", mount_point=db)["data"]["username"]
    b = job.secrets.database.generate_credentials("etl", mount_point=db)["data"]["username"]
    assert a != b and pg_role(a) and pg_role(b)
    vault.sys.revoke_prefix(f"{db}/creds/etl")                                     # 잡이 죽어 남은 계정 일괄 정리
    assert pg_role(a) is None and pg_role(b) is None


# ---------------------------------------------------------------- KV → env (dbt/CLI 패턴)

def test_kv_get_field_feeds_env_for_cli_tools(vault, reg, kv, tmp_path):
    vault.secrets.kv.v2.create_or_update_secret(path="dbt/prod", secret={"host": "warehouse.internal", "password": "dbt-pw-1", "threads": "8"}, mount_point=kv)
    pol = reg.policy(f'path "{kv}/data/dbt/*" {{ capabilities = ["read"] }}', prefix="dbt")
    tok = reg.token(policies=[pol], ttl="10m")["client_token"]
    env = {"PATH": "/usr/bin:/bin", "HOME": str(tmp_path), "VAULT_ADDR": ADDR, "VAULT_TOKEN": tok}
    # -field 는 값만 출력(개행 없음) → $(…) 로 env 에 넣기 좋다. -format=json 은 전체 응답
    out = subprocess.run([CLI, "kv", "get", f"-mount={kv}", "-field=password", "dbt/prod"], capture_output=True, text=True, env=env)
    assert out.returncode == 0 and out.stdout == "dbt-pw-1"
    j = json.loads(subprocess.run([CLI, "kv", "get", f"-mount={kv}", "-format=json", "dbt/prod"], capture_output=True, text=True, env=env).stdout)
    assert j["data"]["data"]["threads"] == "8" and j["data"]["metadata"]["version"] == 1
    # 없는 field / 없는 비밀 / 권한 밖: 종료코드 비0 + stderr (stdout 은 비어 있다 → 빈 env 로 조용히 넘어가지 않게 set -e 또는 검사)
    r = subprocess.run([CLI, "kv", "get", f"-mount={kv}", "-field=nope", "dbt/prod"], capture_output=True, text=True, env=env)
    assert r.returncode != 0 and r.stdout == "" and "not present in secret" in r.stderr
    r = subprocess.run([CLI, "kv", "get", f"-mount={kv}", "-field=password", "other/prod"], capture_output=True, text=True, env=env)
    assert r.returncode != 0 and ("permission denied" in r.stderr or "No value found" in r.stderr)
    # 셸 패턴: 값을 파일에 안 남기고 자식 프로세스 환경으로만 전달
    sh_env = {**env, "PATH": f"{os.path.dirname(CLI)}:/usr/bin:/bin"}
    bad = tmp_path / "run_dbt_bad.sh"
    bad.write_text(f'''#!/bin/sh
set -eu
export DBT_PASSWORD="$(vault kv get -mount={kv} -field=password dbt/prod)"
export DBT_HOST="$(vault kv get -mount={kv} -field=host dbt/prod)"
sh -c 'echo "host=$DBT_HOST pwlen=${{#DBT_PASSWORD}}"'
''')
    good = tmp_path / "run_dbt.sh"
    good.write_text(f'''#!/bin/sh
set -eu
DBT_PASSWORD="$(vault kv get -mount={kv} -field=password dbt/prod)"
DBT_HOST="$(vault kv get -mount={kv} -field=host dbt/prod)"
export DBT_PASSWORD DBT_HOST
sh -c 'echo "host=$DBT_HOST pwlen=${{#DBT_PASSWORD}}"'
''')
    for f in (bad, good):
        f.chmod(0o755)
        r = subprocess.run([str(f)], capture_output=True, text=True, env=sh_env)
        assert r.returncode == 0 and r.stdout.strip() == "host=warehouse.internal pwlen=8", r.stderr
    # 토큰이 틀리면: `export X="$(cmd)"` 는 export 의 종료코드(0) 라 set -e 가 못 잡고 빈 값으로 계속 돈다 (함정)
    r = subprocess.run([str(bad)], capture_output=True, text=True, env={**sh_env, "VAULT_TOKEN": "hvs.bogus"})
    assert r.returncode == 0 and r.stdout.strip() == "host= pwlen=0" and "permission denied" in r.stderr
    # 대입과 export 를 나누면 대입의 종료코드가 살아 set -e 가 멈춘다
    r = subprocess.run([str(good)], capture_output=True, text=True, env={**sh_env, "VAULT_TOKEN": "hvs.bogus"})
    assert r.returncode != 0 and r.stdout == "" and "permission denied" in r.stderr


# ---------------------------------------------------------------- Terraform vault 프로바이더

SEED = {}


@pytest.fixture(scope="module")
def tf_dir(vault, kv, tmp_path_factory):
    vault.secrets.kv.v2.create_or_update_secret(path="tf-seed", secret={"api_key": "seeded-456"}, mount_point=kv)
    SEED.update(mount=kv, name="tf-seed")
    if not os.path.exists(TERRAFORM):
        pytest.skip("terraform 바이너리가 없다")
    if not PLUGIN_CACHE.exists():
        PLUGIN_CACHE.mkdir(parents=True)
    d = tmp_path_factory.mktemp("tf14")
    for f in ("main.tf", ".terraform.lock.hcl"):
        shutil.copy(TF_CONFIG / f, d / f)
    prefix = unique("tf14")
    yield d, prefix
    tf(d, "destroy", "-auto-approve", "-var", f"prefix={prefix}", "-var", "db_password=x", check=False)


def tf(d, *args, check=True, env=None):
    args = [*args, "-var", f"seed_mount={SEED['mount']}", "-var", f"seed_name={SEED['name']}"] if args[0] in ("plan", "apply", "destroy") else args
    e = {"PATH": "/usr/bin:/bin", "HOME": str(d), "TF_PLUGIN_CACHE_DIR": str(PLUGIN_CACHE), "TF_INPUT": "0", "VAULT_ADDR": ADDR, "VAULT_TOKEN": ROOT_TOKEN, **(env or {})}
    r = subprocess.run([TERRAFORM, f"-chdir={d}", *args, "-no-color"] if args[0] not in ("output", "show", "state") else [TERRAFORM, f"-chdir={d}", *args], capture_output=True, text=True, env=e, timeout=600)
    if check:
        assert r.returncode == 0, f"terraform {' '.join(args)}\n{r.stdout}\n{r.stderr}"
    return r


def test_terraform_manages_vault_config_and_only_data_json_lands_in_state(vault, tf_dir):
    d, prefix = tf_dir
    tf(d, "init", "-backend=false")
    plan = tf(d, "plan", "-var", f"prefix={prefix}", "-var", "db_password=tf-secret-pw").stdout
    assert "7 to add" in plan and "data_json           = (sensitive value)" in plan and "data_json_wo        = (write-only attribute)" in plan
    assert "in-state-123" not in plan and "tf-secret-pw" not in plan and "seeded-456" not in plan   # sensitive 는 plan 출력에선 가려진다 (state 엔 남는다)
    assert "ephemeral.vault_kv_secret_v2.seed: Opening..." in plan                # ephemeral 은 plan 때 열린다
    apply = tf(d, "apply", "-auto-approve", "-var", f"prefix={prefix}", "-var", "db_password=tf-secret-pw").stdout
    assert "Apply complete! Resources: 7 added" in apply
    # Vault 에 실제로 생겼다
    assert f"{prefix}-kv/" in vault.sys.list_mounted_secrets_engines()["data"] and f"{prefix}-approle/" in vault.sys.list_auth_methods()["data"]
    assert vault.secrets.kv.v2.read_secret_version(path="plain", mount_point=f"{prefix}-kv", raise_on_deleted_version=True)["data"]["data"] == {"api_key": "in-state-123"}
    assert vault.secrets.kv.v2.read_secret_version(path="wo", mount_point=f"{prefix}-kv", raise_on_deleted_version=True)["data"]["data"] == {"password": "tf-secret-pw"}
    assert "capabilities" in vault.sys.read_policy(f"{prefix}-pipeline")["data"]["rules"]
    role_id = json.loads(tf(d, "output", "-json").stdout)["role_id"]["value"]
    assert vault.auth.approle.read_role_id("pipeline", mount_point=f"{prefix}-approle")["data"]["role_id"] == role_id
    # state: data_json 비밀은 평문으로 남고, write-only 값과 ephemeral 결과는 없다
    state = (d / "terraform.tfstate").read_text()
    assert "in-state-123" in state and "tf-secret-pw" not in state
    assert '"data_json_wo": null' in state and '"data_json_wo_version": 1' in state
    st = json.loads(state)
    assert "seeded-456" not in state and not [r for r in st["resources"] if r["mode"] == "ephemeral"]   # ephemeral 은 state 에 인스턴스가 없다
    copy = [r for r in st["resources"] if r["name"] == "copy"][0]["instances"][0]
    assert "ephemeral.vault_kv_secret_v2.seed" in copy["dependencies"] and copy["attributes"]["data_json_wo"] is None   # 의존 관계 이름만 남는다
    # ephemeral 로 읽어 write-only 로 쓴 복사본: Vault 엔 값이 있고 state 엔 없다
    assert vault.secrets.kv.v2.read_secret_version(path="copy", mount_point=f"{prefix}-kv", raise_on_deleted_version=True)["data"]["data"] == {"api_key": "seeded-456"}
    # write-only 는 drift 를 감지하지 않는다: Vault 쪽에서 바꿔도 plan 은 No changes. *_wo_version 을 올려야 다시 쓴다
    vault.secrets.kv.v2.create_or_update_secret(path="wo", secret={"password": "changed-outside"}, mount_point=f"{prefix}-kv")
    assert "No changes" in tf(d, "plan", "-var", f"prefix={prefix}", "-var", "db_password=tf-secret-pw").stdout
    main = (d / "main.tf").read_text().replace("jsonencode({ password = var.db_password })\n  data_json_wo_version = 1", "jsonencode({ password = var.db_password })\n  data_json_wo_version = 2")
    assert main.count("data_json_wo_version = 2") == 1                           # wo 만 올린다 (copy 는 그대로)
    (d / "main.tf").write_text(main)
    out = tf(d, "apply", "-auto-approve", "-var", f"prefix={prefix}", "-var", "db_password=tf-secret-pw-2").stdout
    assert "1 changed" in out
    assert vault.secrets.kv.v2.read_secret_version(path="wo", mount_point=f"{prefix}-kv", raise_on_deleted_version=True)["data"]["data"]["password"] == "tf-secret-pw-2"
    # data_json 도 (v5.14) drift 를 감지하지 않는다: refresh 는 metadata(version) 만 갱신하고 비밀 값은 다시 읽지 않는다(`data` 는 빈 map)
    vault.secrets.kv.v2.create_or_update_secret(path="plain", secret={"api_key": "drifted"}, mount_point=f"{prefix}-kv")
    assert "No changes" in tf(d, "plan", "-var", f"prefix={prefix}", "-var", "db_password=x").stdout
    tf(d, "apply", "-refresh-only", "-auto-approve", "-var", f"prefix={prefix}", "-var", "db_password=x")
    plain = [r for r in json.loads((d / "terraform.tfstate").read_text())["resources"] if r["name"] == "plain"][0]["instances"][0]["attributes"]
    assert plain["metadata"]["version"] == "2" and plain["data"] == {} and json.loads(plain["data_json"]) == {"api_key": "in-state-123"}
    assert vault.secrets.kv.v2.read_secret_version(path="plain", mount_point=f"{prefix}-kv", raise_on_deleted_version=True)["data"]["data"]["api_key"] == "drifted"
    # destroy 로 마운트/정책/auth 가 함께 사라진다
    tf(d, "destroy", "-auto-approve", "-var", f"prefix={prefix}", "-var", "db_password=x")
    assert f"{prefix}-kv/" not in vault.sys.list_mounted_secrets_engines()["data"] and f"{prefix}-approle/" not in vault.sys.list_auth_methods()["data"]
