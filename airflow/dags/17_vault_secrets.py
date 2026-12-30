"""17. 비밀은 Vault 에 두고 Airflow 는 secrets backend 로 읽는다. 태스크 코드는 07장과 똑같이 conn_id / Variable key 만 안다.
(vault 주제 14장과 짝: AIRFLOW__SECRETS__BACKEND=airflow.providers.hashicorp.secrets.vault.VaultBackend)"""
import pendulum

from airflow.sdk import DAG, Connection, Variable, task

START = pendulum.datetime(2026, 1, 1, tz="UTC")

with DAG(dag_id="vault_secrets_demo", start_date=START, schedule=None, catchup=False, tags=["learn", "vault"]):

    @task
    def read_from_vault() -> dict:
        c = Connection.get("learn_vault_pg")              # Vault KV <mount>/connections/learn_vault_pg
        return {
            "conn_type": c.conn_type, "host": c.host, "login": c.login, "has_password": bool(c.password),
            "batch": Variable.get("learn_vault_batch"),   # Vault KV <mount>/variables/learn_vault_batch
            "missing": Variable.get("learn_vault_missing", default="fallback"),
        }

    read_from_vault()
