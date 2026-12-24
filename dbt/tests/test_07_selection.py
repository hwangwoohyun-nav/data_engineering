"""notes/07-selection.md 의 증거. 노드 선택 문법, state:modified, defer, 실행 순서."""
import json
import shutil

import pytest
from conftest import PROJECT

CUSTOMERS = PROJECT / "models/04_tests/customers.sql"


def ls(dbt, *args) -> list[str]:
    return sorted(dbt.run("ls", "--output", "name", *args).result)


@pytest.fixture(scope="module", autouse=True)
def prod(dbt):
    """'prod' 상태: 04장 모델을 main 스키마에 만들고 그 manifest 를 state 디렉터리에 보관."""
    dbt.run("seed")
    dbt.run("run", "--select", "04_tests")
    state = dbt.workdir / "prod_state"
    state.mkdir()
    shutil.copy(dbt.target / "manifest.json", state / "manifest.json")
    return state


def test_graph_operators_select_ancestors_descendants_and_degrees(dbt):
    assert ls(dbt, "--select", "+order_summary", "--resource-type", "model") == ["customers", "order_summary", "orders"]
    down = ls(dbt, "--select", "orders+", "--resource-type", "model")                                                 # 뒤 장에서 하류가 늘어나므로 부분집합으로
    assert {"customer_tier", "jinja_context", "order_status_pivot", "order_summary", "orders"} <= set(down) and "customers" not in down
    assert ls(dbt, "--select", "1+customer_tier", "--resource-type", "model") == ["customer_tier", "orders"]      # 한 단계만
    assert ls(dbt, "--select", "+orders", "--resource-type", "seed") == ["raw_orders"]
    assert "raw_orders" in ls(dbt, "--select", "@customer_tier", "--resource-type", "model", "seed")             # @: 상류와 그 상류의 하류까지


def test_method_selectors_and_set_operations(dbt):
    assert ls(dbt, "--select", "tag:core", "--resource-type", "model") == ["customers", "order_summary", "orders"]      # 04_tests 폴더 (customer_tier 는 05 폴더)
    assert ls(dbt, "--select", "config.materialized:incremental", "--resource-type", "model") == ["events_inc", "events_inc_append", "events_inc_merge", "events_microbatch", "spark_orders_merge"]   # 모델의 unit test 도 config 를 물려받아 걸린다
    assert ls(dbt, "--select", "path:models/02_sources", "--resource-type", "model") == ["stg_customers", "stg_events"]
    assert ls(dbt, "--select", "source:raw+", "--resource-type", "model") == ["events_inc", "events_inc_append", "events_inc_merge", "events_microbatch", "stg_events"]
    assert ls(dbt, "--select", "tag:core,config.materialized:view", "--resource-type", "model") == []                  # , = 교집합
    assert ls(dbt, "--select", "tag:core", "--exclude", "order_summary+", "--resource-type", "model") == ["customers", "orders"]
    assert ls(dbt, "--select", "orders+", "--exclude", "path:models/11_contracts", "path:models/12_docs", "--resource-type", "model") == [
        "customer_tier", "jinja_context", "order_status_pivot", "order_summary", "orders"]                       # 경로로 뒤 장을 빼면 07장 당시 그래프
    assert ls(dbt, "--select", "hello", "stg_events", "--resource-type", "model") == ["hello", "stg_events"]        # 공백 = 합집합
    assert ls(dbt, "--select", "test_type:unit") == ["incremental_run_only_takes_rows_newer_than_this", "tier_boundaries_and_refunds_are_excluded"]


def test_indirect_selection_decides_which_tests_come_along(dbt):
    eager = ls(dbt, "--select", "orders", "--resource-type", "test")
    assert "relationships_orders_customer_id__customer_id__ref_customers_" in eager                                  # 기본 eager: 한쪽만 선택돼도 포함
    cautious = ls(dbt, "--select", "orders", "--resource-type", "test", "--indirect-selection", "cautious")
    assert "relationships_orders_customer_id__customer_id__ref_customers_" not in cautious                           # cautious: customers 도 선택돼야
    assert "unique_orders_order_id" in cautious


def test_state_modified_compares_against_a_saved_manifest(dbt, prod):
    assert ls(dbt, "--select", "state:modified", "--state", str(prod)) == []
    original = CUSTOMERS.read_text()
    try:
        CUSTOMERS.write_text(original + "\n-- v2\n")
        assert ls(dbt, "--select", "state:modified", "--resource-type", "model", "--state", str(prod)) == ["customers"]
        assert ls(dbt, "--select", "state:modified", "--state", str(prod)) == [                                        # + 없이도 그 모델의 테스트는 딸려온다
            "customers", "not_null_customers_customer_id", "relationships_orders_customer_id__customer_id__ref_customers_", "unique_customers_customer_id"]
        assert {"customers", "order_summary"} <= set(ls(dbt, "--select", "state:modified+", "--state", str(prod), "--resource-type", "model"))
        assert "relationships_orders_customer_id__customer_id__ref_customers_" in ls(dbt, "--select", "state:modified+", "--state", str(prod))
    finally:
        CUSTOMERS.write_text(original)


def test_defer_points_unselected_upstream_refs_at_the_state_relations(dbt, prod):
    original = CUSTOMERS.read_text()
    try:
        CUSTOMERS.write_text(original + "\n-- v2\n")
        res = dbt.run("run", "--select", "state:modified+", "--exclude", "path:models/11_contracts", "path:models/12_docs",
                      "--state", str(prod), "--defer", "--target", "ci", "--favor-state")
        assert sorted(r.node.name for r in res.result.results) == ["customers", "order_summary"]
        sql = (dbt.target / "compiled/learn_dbt/models/04_tests/order_summary.sql").read_text()
        assert '"learn"."ci"."customers"' in sql                                 # 바뀐 모델은 ci 스키마에서
        assert '"learn"."main"."orders"' in sql                                  # 안 바뀐 상류는 prod(main) 것을 그대로 참조
        assert dbt.query("select count(*) from information_schema.tables where table_schema='ci'") == [(2,)]   # orders 는 ci 에 안 만들었다
    finally:
        CUSTOMERS.write_text(original)


def test_empty_flag_builds_schema_only(dbt, prod):
    res = dbt.run("run", "--select", "orders", "--target", "ci", "--empty", "--defer", "--state", str(prod))   # seed 는 ci 에 없으니 defer
    sql = (dbt.target / "compiled/learn_dbt/models/04_tests/orders.sql").read_text()
    assert "where false limit 0" in sql                                           # ref/source 를 빈 subquery 로 감싼다
    assert dbt.query("select count(*) from ci.orders") == [(0,)]


def test_dependents_wait_for_their_parents_even_with_threads(dbt):
    res = dbt.run("run", "--select", "+order_summary", "--threads", "4")
    t = {r.node.name: {x.name: x for x in r.timing} for r in res.result.results}
    assert t["order_summary"]["execute"].started_at >= t["orders"]["execute"].completed_at
    assert t["order_summary"]["execute"].started_at >= t["customers"]["execute"].completed_at
    run_results = json.loads((dbt.target / "run_results.json").read_text())
    assert run_results["args"]["threads"] == 4


def test_warn_error_turns_an_empty_selection_into_a_failure(dbt):
    from dbt_common.exceptions import EventCompilationError
    with pytest.raises(EventCompilationError, match="deprecation date"):                        # --warn-error 는 "첫 경고"(11장 deprecated 모델)에 걸린다
        dbt.run("run", "--select", "no_such_model", "--warn-error")
    with pytest.raises(EventCompilationError, match="does not match any enabled nodes"):      # 원하는 경고만 에러로
        dbt.run("run", "--select", "no_such_model", "--warn-error-options", '{"error": ["NoNodesForSelectionCriteria"]}')
