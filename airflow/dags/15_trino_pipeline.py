"""15. Trino 와 연결 (trino 14장): SQLExecuteQueryOperator 로 Iceberg 테이블에 배치를 멱등 적재하고, common-sql 의 check 연산자로
품질을 검사하고, TrinoHook 으로 읽는다. 연결 `learn_trino` 은 테스트가 AIRFLOW_CONN_LEARN_TRINO 로 준다 (catalog/source/impersonation 은 extra)."""
import pendulum

from airflow.providers.common.sql.operators.sql import SQLColumnCheckOperator, SQLExecuteQueryOperator, SQLTableCheckOperator
from airflow.providers.trino.hooks.trino import TrinoHook
from airflow.sdk import DAG, task

START = pendulum.datetime(2026, 1, 1, tz="UTC")
CONN = "learn_trino"
TABLE = "{{ dag_run.conf['schema'] }}.orders"          # catalog 는 연결 extra 의 catalog


with DAG(dag_id="trino_pipeline", schedule=None, start_date=START, catchup=False, tags=["learn", "trino"],
         default_args={"owner": "data-team"}):            # impersonate_as_owner 가 이 이름으로 Trino 에 간다

    create = SQLExecuteQueryOperator(
        task_id="create_table", conn_id=CONN,
        sql=f"CREATE TABLE IF NOT EXISTS {TABLE} (id bigint, cust varchar, amt double, batch integer)")

    load = SQLExecuteQueryOperator(                      # 같은 batch 를 다시 돌려도 결과가 같다 (지우고 다시 넣는다)
        task_id="load_batch", conn_id=CONN,
        sql=[f"DELETE FROM {TABLE} WHERE batch = {{{{ dag_run.conf['batch'] }}}}",
             f"INSERT INTO {TABLE} SELECT orderkey, CAST(custkey AS varchar), totalprice * {{{{ dag_run.conf.get('amt_sign', 1) }}}}, {{{{ dag_run.conf['batch'] }}}} "
             f"FROM tpch.tiny.orders WHERE orderkey % 100 = {{{{ dag_run.conf['batch'] }}}}"])

    column_checks = SQLColumnCheckOperator(
        task_id="column_checks", conn_id=CONN, table=TABLE,
        column_mapping={"id": {"null_check": {"equal_to": 0}, "unique_check": {"equal_to": 0}},
                        "amt": {"min": {"greater_than": 0}}})

    table_checks = SQLTableCheckOperator(
        task_id="table_checks", conn_id=CONN, table=TABLE,
        checks={"has_rows": {"check_statement": "COUNT(*) >= 100"},
                "batches_positive": {"check_statement": "MIN(batch) >= 0"}})

    @task
    def summarize(**context) -> dict:
        hook = TrinoHook(trino_conn_id=CONN)
        schema = context["dag_run"].conf["schema"]
        rows, batches = hook.get_first(f"SELECT count(*), count(DISTINCT batch) FROM {schema}.orders")
        last_query = hook.get_first("SELECT query_id FROM system.runtime.queries WHERE query LIKE '%count(DISTINCT batch)%' "
                                    "AND query NOT LIKE '%system.runtime.queries%' ORDER BY created DESC")[0]
        return {"rows": rows, "batches": batches, "query_id": last_query}

    create >> load >> [column_checks, table_checks] >> summarize()
