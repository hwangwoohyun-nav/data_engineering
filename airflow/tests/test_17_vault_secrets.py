"""vault 주제 14장의 Airflow 부분: Vault KV 를 Airflow secrets backend 로 쓴다. vault 주제 서버(127.0.0.1:18200) 가 없으면 skip.
설정은 프로세스 시작 때 읽히므로 백엔드 실험은 subprocess + 환경 변수로 한다."""
import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

from conftest import DAGS

VAULT_ADDR = os.environ.get("LEARN_VAULT_ADDR", "http://127.0.0.1:18200")
INIT = Path(__file__).resolve().parents[2] / "vault" / ".vault" / "init.json"


@pytest.fixture(scope="module")
def vault():
    """루트 토큰으로 모듈 전용 KV 마운트 + 읽기 전용 토큰을 만들고 끝나면 지운다."""
    hvac = pytest.importorskip("hvac")
    import requests
    try:
        if requests.get(f"{VAULT_ADDR}/v1/sys/health", timeout=2).status_code != 200 or not INIT.exists():
            pytest.skip("vault 주제 서버가 없다")
    except requests.ConnectionError:
        pytest.skip("vault 주제 서버가 없다")
    root = hvac.Client(url=VAULT_ADDR, token=json.loads(INIT.read_text())["root_token"])
    mount = f"learn-af17-{uuid.uuid4().hex[:8]}"
    root.sys.enable_secrets_engine("kv", path=mount, options={"version": "2"})
    root.secrets.kv.v2.create_or_update_secret(path="connections/learn_vault_pg", mount_point=mount,
        secret={"conn_type": "postgres", "host": "pg.internal", "login": "etl", "password": "vault-pw-1", "port": "5432", "schema": "appdb", "extra": json.dumps({"sslmode": "require"})})
    root.secrets.kv.v2.create_or_update_secret(path="variables/learn_vault_batch", mount_point=mount, secret={"value": "500"})
    root.secrets.kv.v2.create_or_update_secret(path="config/sql_alchemy_conn", mount_point=mount, secret={"value": "sqlite:///from-vault.db"})
    pol = f"{mount}-ro"
    root.sys.create_or_update_policy(pol, f'path "{mount}/data/*" {{ capabilities = ["read"] }}\npath "{mount}/metadata/*" {{ capabilities = ["read", "list"] }}')
    tok = root.auth.token.create(policies=[pol], ttl="30m", no_parent=True)["auth"]["client_token"]
    yield {"root": root, "mount": mount, "token": tok}
    root.sys.disable_secrets_engine(mount); root.sys.delete_policy(pol)


def backend_env(vault, **extra):
    kwargs = {"url": VAULT_ADDR, "token": vault["token"], "mount_point": vault["mount"], "kv_engine_version": 2,
              "connections_path": "connections", "variables_path": "variables", "config_path": "config", **extra}
    return {**os.environ, "AIRFLOW__SECRETS__BACKEND": "airflow.providers.hashicorp.secrets.vault.VaultBackend",
            "AIRFLOW__SECRETS__BACKEND_KWARGS": json.dumps(kwargs)}


def run_py(code, env):
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env, timeout=300)
    assert r.returncode == 0, r.stderr[-2500:]
    return [l for l in r.stdout.strip().splitlines() if l.startswith(("{", "from-env"))][-1]   # dag.test() 로그가 stdout 에 섞인다


def test_vault_backend_resolves_connection_variable_and_config(vault):
    out = json.loads(run_py("""
import json
from airflow.providers.hashicorp.secrets.vault import VaultBackend
from airflow.configuration import conf
b = VaultBackend(**json.loads(conf.get("secrets", "backend_kwargs")))
c = b.get_connection("learn_vault_pg")
print(json.dumps({"uri": c.get_uri(), "type": c.conn_type, "pw": c.password, "extra": c.extra_dejson,
                  "var": b.get_variable("learn_vault_batch"), "missing": b.get_variable("nope"),
                  "cfg": b.get_config("sql_alchemy_conn"), "missing_conn": b.get_connection("nope") is None}))
""", backend_env(vault)))
    assert out["type"] == "postgres" and out["pw"] == "vault-pw-1" and out["extra"] == {"sslmode": "require"}
    assert out["uri"].startswith("postgres://etl:vault-pw-1@pg.internal:5432/appdb")
    assert out["var"] == "500" and out["missing"] is None and out["missing_conn"] is True
    assert out["cfg"] == "sqlite:///from-vault.db"                   # config_path: airflow.cfg 의 *_secret 키도 Vault 에서


def test_secrets_backend_is_searched_before_env_and_metadata_db(vault):
    # 검색 순서: secrets backend → 환경 변수 → 메타데이터 DB. 같은 key 가 env 에도 있으면 Vault 가 이긴다
    env = backend_env(vault)
    env["AIRFLOW_VAR_LEARN_VAULT_BATCH"] = "from-env"
    env["AIRFLOW_CONN_LEARN_VAULT_PG"] = "mysql://env:env@env-host/db"
    out = json.loads(run_py("""
import json
from airflow.models import Variable, Connection
print(json.dumps({"var": Variable.get("learn_vault_batch"), "host": Connection.get_connection_from_secrets("learn_vault_pg").host,
                  "env_only": Variable.get("learn_only_env", default_var=None)}))
""", {**env, "AIRFLOW_VAR_LEARN_ONLY_ENV": "env-wins-when-vault-has-none"}))
    assert out == {"var": "500", "host": "pg.internal", "env_only": "env-wins-when-vault-has-none"}
    # 권한 없는 토큰(403) 이면 Variable.get 은 error 로그만 남기고 **다음 소스(env/DB) 로 넘어간다** → 없으면 KeyError, env 에 있으면 그 값
    r = subprocess.run([sys.executable, "-c", "from airflow.models import Variable; print(Variable.get('learn_vault_batch'))"],
                       capture_output=True, text=True, env=backend_env(vault, token="hvs.bogus"), timeout=300)
    assert r.returncode != 0 and "KeyError: 'Variable learn_vault_batch does not exist.'" in r.stderr
    assert "Unable to retrieve variable from secrets backend (VaultBackend). Checking subsequent secrets backend." in r.stdout
    assert run_py("from airflow.models import Variable; print(Variable.get('learn_vault_batch'))",
                  {**backend_env(vault, token="hvs.bogus"), "AIRFLOW_VAR_LEARN_VAULT_BATCH": "from-env"}) == "from-env"


def test_dag_task_reads_vault_secrets_like_any_connection(vault):
    out = run_py(f"""
import json
from airflow.models import DagBag
dag = DagBag(dag_folder={str(DAGS / "17_vault_secrets.py")!r}).get_dag("vault_secrets_demo")
run = dag.test()
ti = [t for t in run.get_task_instances() if t.task_id == "read_from_vault"][0]
print(json.dumps({{"state": str(run.state), "ti": str(ti.state), "xcom": ti.xcom_pull(task_ids="read_from_vault")}}))
""", backend_env(vault))
    out = json.loads(out)
    assert out["state"] == "success" and out["ti"] == "success"
    assert out["xcom"] == {"conn_type": "postgres", "host": "pg.internal", "login": "etl", "has_password": True, "batch": "500", "missing": "fallback"}
    # 태스크 로그에 비밀번호가 안 찍힌다 (xcom 도 has_password 만 돌려줬다). Vault 쪽: 읽기만 한 토큰
    acc = vault["root"].auth.token.lookup(vault["token"])["data"]
    assert acc["policies"] == ["default", f"{vault['mount']}-ro"]
