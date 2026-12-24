"""notes/11-contracts.md 의 증거. contract/constraints, 모델 버전, group/access."""
import json
import re

import pytest
from dbt_common.exceptions import DbtRuntimeError, EventCompilationError


def by_name(res):
    return {r.node.name: r for r in res.result.results}


@pytest.fixture(scope="module", autouse=True)
def built(dbt):
    dbt.run("seed")
    dbt.run("run", "--select", "orders", "customers")


def test_enforced_contract_passes_when_columns_match_and_constraints_land_in_ddl(dbt):
    dbt.run("run", "--select", "contracted_orders")
    run_sql = (dbt.target / "run/learn_dbt/models/11_contracts/contracted_orders.sql").read_text().lower()
    assert re.search(r'"?order_id"?\s+integer\s+not null', run_sql)                 # 열 정의가 있는 create table (as select 가 아님)
    assert "primary key" in run_sql
    assert "insert into" in run_sql                                                 # 빈 테이블 만들고 insert


def test_contract_mismatch_fails_before_any_ddl(dbt):
    res = dbt.run("run", "--select", "contracted_orders", "--vars", "{break_contract: true}", ok=False)
    r = by_name(res)["contracted_orders"]
    assert r.status == "error"
    assert "contract" in r.message.lower() and "amount" in r.message and "DOUBLE" in r.message and "VARCHAR" in r.message
    assert dbt.query("select typeof(amount) from contracted_orders limit 1") == [("DOUBLE",)]   # 기존 테이블 그대로


def test_not_null_constraint_is_enforced_by_the_warehouse(dbt):
    res = dbt.run("run", "--select", "contracted_orders", "--vars", "{null_order_id: true}", ok=False)
    r = by_name(res)["contracted_orders"]
    assert r.status == "error" and "NOT NULL" in r.message
    assert dbt.query("select count(*) from contracted_orders") == [(5,)]           # 기존 테이블 그대로 (insert 가 실패해 교체 안 됨)


def test_versioned_model_ref_resolves_to_latest_unless_pinned(dbt):
    dbt.run("run", "--select", "+consumer_latest", "+consumer_v1")
    latest = (dbt.target / "compiled/learn_dbt/models/11_contracts/consumer_latest.sql").read_text()
    v1 = (dbt.target / "compiled/learn_dbt/models/11_contracts/consumer_v1.sql").read_text()
    assert '"learn"."main"."dim_customers_v2"' in latest                           # ref('dim_customers') → latest_version
    assert '"learn"."main"."dim_customers_v1"' in v1
    cols = lambda t: [r[0] for r in dbt.query(f"select column_name from information_schema.columns where table_name='{t}' order by ordinal_position")]
    assert cols("consumer_latest") == ["customer_id", "name", "country_code"]
    assert cols("consumer_v1") == ["customer_id", "name", "country"]
    m = json.loads((dbt.target / "manifest.json").read_text())["nodes"]
    assert set(k for k in m if k.startswith("model.learn_dbt.dim_customers")) == {"model.learn_dbt.dim_customers.v1", "model.learn_dbt.dim_customers.v2"}
    assert m["model.learn_dbt.dim_customers.v1"]["deprecation_date"].startswith("2026-01-01")
    assert m["model.learn_dbt.dim_customers.v2"]["latest_version"] == 2


def test_referencing_a_deprecated_version_warns_and_can_be_made_an_error(dbt):
    assert dbt.run("ls", "--select", "consumer_v1").success                        # 기본은 경고
    with pytest.raises((EventCompilationError, DbtRuntimeError), match="deprecat"):
        dbt.run("ls", "--select", "consumer_v1", "--warn-error-options", '{"error": ["DeprecatedModel", "DeprecatedReference"]}')


def test_private_model_cannot_be_referenced_from_another_group(dbt):
    assert dbt.run("run", "--select", "+fin_public", "ok_consumer").success          # public 은 다른 group 에서도 OK
    with pytest.raises(DbtRuntimeError, match="private"):
        dbt.run("parse", "--vars", "{enable_bad_consumer: true}")
