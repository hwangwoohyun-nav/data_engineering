"""notes/06-jinja.md 의 증거. Jinja 가 언제 평가되는지, 매크로/패키지가 compiled SQL 에서 어떻게 보이는지."""
import json
import os

import pytest
from conftest import PROJECT

C = "compiled/learn_dbt/models/06_jinja"


@pytest.fixture(scope="module", autouse=True)
def built(dbt):
    dbt.run("seed")
    dbt.run("run", "--select", "orders")


def test_deps_installs_packages_and_writes_a_lock_file(dbt):
    assert (PROJECT / "dbt_packages/dbt_utils/dbt_project.yml").exists()
    lock = (PROJECT / "package-lock.yml").read_text()
    assert "dbt-labs/dbt_utils" in lock and "version:" in lock                    # 정확한 버전이 고정된다 (커밋)


def test_macros_and_package_macros_expand_into_the_compiled_sql(dbt):
    dbt.run("run", "--select", "jinja_context")
    sql = (dbt.target / C / "jinja_context.sql").read_text()
    assert "cast(round(amount * 100) as integer) as amount_cents" in sql          # 직접 만든 매크로
    assert "strftime(now(), '%Y-%m-%d %H:%M:%S') as compiled_at" in sql           # adapter.dispatch → duckdb__ 구현
    assert "md5(" in sql and "coalesce(cast(customer_id" in sql                   # dbt_utils.generate_surrogate_key
    assert dbt.query("select amount_cents from jinja_context where order_id = 2") == [(25050,)]


def test_execute_is_false_at_parse_time_and_true_at_run_time(dbt):
    manifest = json.loads((dbt.target / "manifest.json").read_text())
    node = manifest["nodes"]["model.learn_dbt.jinja_context"]
    assert node["tags"] == ["parse_time"]                                         # config() 는 parse 때 평가 → run_query 불가
    sql = (dbt.target / C / "jinja_context.sql").read_text()
    assert "'True' as execute_flag" in sql                                         # SQL 본문은 run 때 다시 렌더링
    pivot = (dbt.target / C / "order_status_pivot.sql").read_text() if (dbt.target / C / "order_status_pivot.sql").exists() else ""
    dbt.run("run", "--select", "order_status_pivot")
    pivot = (dbt.target / C / "order_status_pivot.sql").read_text()
    assert "as amount_paid" in pivot and "as amount_pending" in pivot and "as amount_refunded" in pivot
    assert "parse_time" not in pivot
    assert dbt.query("select amount_paid, amount_refunded from order_status_pivot where customer_id = 2") == [(0.0, 80.0)]


def test_vars_precedence_cli_over_project_over_default(dbt):
    sql = (dbt.target / C / "jinja_context.sql").read_text()
    assert "'2024-03-02' as since" in sql                                          # dbt_project.yml vars
    dbt.run("compile", "--select", "jinja_context", "--vars", "{since: '2024-03-05'}")
    sql = (dbt.target / C / "jinja_context.sql").read_text()
    assert "'2024-03-05' as since" in sql and "ordered_at >= '2024-03-05'" in sql  # --vars 가 이긴다


def test_env_var_is_read_at_render_time_with_a_default(dbt):
    sql = (dbt.target / C / "jinja_context.sql").read_text()
    assert "'kr' as region" in sql
    os.environ["LEARN_DBT_REGION"] = "us"
    try:
        dbt.run("compile", "--select", "jinja_context")
        assert "'us' as region" in (dbt.target / C / "jinja_context.sql").read_text()
    finally:
        del os.environ["LEARN_DBT_REGION"]


def test_ref_hidden_in_a_macro_branch_needs_a_depends_on_hint(dbt):
    from dbt_common.exceptions import DbtRuntimeError
    with pytest.raises(DbtRuntimeError, match="unable to infer all dependencies"):   # parse 때 execute 분기를 안 타서 ref 를 못 봤다
        dbt.run("compile", "--inline", "select {{ statuses() | length }} as n")
    res = dbt.run("compile", "--inline", "-- depends_on: {{ ref('orders') }}\nselect {{ to_cents('1.5') }} as c, {{ statuses() | length }} as n")
    (r,) = res.result.results
    assert r.node.compiled_code.strip().splitlines()[-1] == "select cast(round(1.5 * 100) as integer) as c, 3 as n"
