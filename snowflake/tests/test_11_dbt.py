"""notes/11-dbt.md 의 증거. dbt-snowflake 가 진짜 커넥터로 fakesnow 서버에 붙는다. 프로젝트는 dbt_project/."""
import re
from pathlib import Path

import pytest
from dbt.cli.main import dbtRunner

PROJECT = Path(__file__).resolve().parent.parent / "dbt_project"


@pytest.fixture(scope="module")
def dbt(fakesnow_server, server_cur, tmp_path_factory):
    server_cur.execute("create table orders (id int, cust varchar, amt number(10,2), updated_at timestamp_ntz)")
    server_cur.execute("insert into orders values (1, 'ann', 10, '2024-01-01'), (2, 'bob', 20, '2024-01-02')")
    work = tmp_path_factory.mktemp("dbt")
    (work / "profiles.yml").write_text(f"""learn_snowflake:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: fakesnow
      host: {fakesnow_server['host']}
      port: {fakesnow_server['port']}
      protocol: http
      user: fake
      password: snow
      database: LEARN_11
      schema: PUBLIC
      warehouse: WH
      threads: 1
""")
    target = work / "target"

    def run(*args):
        res = dbtRunner().invoke([*args, "--project-dir", str(PROJECT), "--profiles-dir", str(work),
                                  "--target-path", str(target), "--log-path", str(work / "logs")])
        return res
    run.target = target
    return run


def compiled_run_sql(dbt, model):
    return (dbt.target / "run" / "learn_snowflake" / "models" / "marts" / f"{model}.sql").read_text().lower()


def test_run_builds_view_then_tables(dbt, server_cur):
    res = dbt("run")
    assert res.success and {r.node.name: r.status for r in res.result} == {
        "stg_orders": "success", "fct_orders": "success", "perm_orders": "success", "inc_orders": "success"}
    assert server_cur.execute("select cust, total, n from fct_orders order by cust").fetchall() == [("ann", 10, 1), ("bob", 20, 1)]
    assert "STG_ORDERS" in [r[1] for r in server_cur.execute("show views").fetchall()]
    assert "FCT_ORDERS" in [r[1] for r in server_cur.execute("show tables").fetchall()]


def test_table_models_are_transient_unless_told_otherwise(dbt):
    assert "create or replace transient table" in compiled_run_sql(dbt, "fct_orders")
    assert "create or replace table" in compiled_run_sql(dbt, "perm_orders") and "transient" not in compiled_run_sql(dbt, "perm_orders")
    assert re.search(r"alter table .*fct_orders.* cluster by \(cust\)", compiled_run_sql(dbt, "fct_orders"))


def test_incremental_first_run_is_ctas_then_merge(dbt, server_cur):
    first = compiled_run_sql(dbt, "inc_orders")
    assert "create transient table" in first and "or replace" not in first and "merge into" not in first   # 첫 실행은 그냥 CREATE (REPLACE 아님)
    server_cur.execute("insert into orders values (3, 'cat', 30, '2024-01-03')")
    server_cur.execute("update orders set amt = 99, updated_at = '2024-01-04' where id = 1")
    res = dbt("run", "--select", "inc_orders")
    assert res.success
    second = compiled_run_sql(dbt, "inc_orders")
    assert "merge into" in second and "when matched then update" in second and "when not matched then insert" in second
    assert "using learn_11.public.inc_orders__dbt_tmp" in second and "begin;" in second and "commit;" in second   # 임시 테이블 + 트랜잭션
    compiled = (dbt.target / "compiled" / "learn_snowflake" / "models" / "marts" / "inc_orders.sql").read_text().lower()
    assert "updated_at > (select max(updated_at) from learn_11.public.inc_orders" in compiled   # is_incremental() 분기는 컴파일된 SELECT 에
    assert server_cur.execute("select id, amt from inc_orders order by id").fetchall() == [(1, 99), (2, 20), (3, 30)]


def test_unique_test_catches_what_the_pk_does_not(dbt, server_cur):
    assert dbt("test").success
    server_cur.execute("insert into inc_orders values (3, 'dup', 1, '2024-01-05')")    # PK 가 없으니 그냥 들어간다 (07장)
    res = dbt("test")
    assert not res.success
    assert {r.node.name: r.status for r in res.result} == {"unique_inc_orders_id": "fail", "not_null_inc_orders_id": "pass"}
    assert res.result[0].failures == 1 or any(r.failures == 1 for r in res.result)


def test_full_refresh_rebuilds_incremental(dbt, server_cur):
    res = dbt("run", "--select", "inc_orders", "--full-refresh")
    assert res.success and "create or replace transient table" in compiled_run_sql(dbt, "inc_orders")
    assert server_cur.execute("select count(*) from inc_orders").fetchone() == (3,)
