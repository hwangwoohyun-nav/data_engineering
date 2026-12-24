"""notes/04-tests.md 의 증거. 데이터 테스트는 실패 행을 돌려주는 SELECT 이고, 심각도가 build 의 전파를 정한다."""
import pytest


def by_name(res):
    return {r.node.name: r for r in res.result.results}


@pytest.fixture(scope="module", autouse=True)
def built(dbt):
    dbt.run("seed")
    dbt.run("run", "--select", "04_tests")


def test_a_test_is_a_select_that_returns_failing_rows(dbt):
    res = dbt.run("test", "--select", "orders", ok=False)
    r = by_name(res)
    assert {n: (x.status, x.failures) for n, x in r.items()} == {
        "unique_orders_order_id": ("pass", 0),
        "not_null_orders_order_id": ("pass", 0),
        "not_null_orders_customer_id": ("pass", 0),
        "relationships_orders_customer_id__customer_id__ref_customers_": ("pass", 0),
        "positive_orders_amount": ("pass", 0),
        "accepted_values_orders_status__paid__refunded": ("warn", 1),
        "assert_no_pending_orders": ("warn", 1),
    }
    assert res.success                                                            # warn 만 있으면 성공
    sql = (dbt.target / "compiled/learn_dbt/models/04_tests/_04_tests.yml/unique_orders_order_id.sql").read_text()
    assert "group by order_id" in sql and "having count(*) > 1" in sql            # unique = 중복 키를 돌려주는 SELECT
    run_sql = (dbt.target / "run/learn_dbt/models/04_tests/_04_tests.yml/unique_orders_order_id.sql").read_text()
    assert "count(*) as failures" in run_sql                                      # dbt 는 그 행 수를 센다


def test_store_failures_writes_the_failing_rows_to_an_audit_schema(dbt):
    rows = dbt.query("select * from main_dbt_test__audit.accepted_values_orders_status__paid__refunded")
    assert rows == [("pending", 1)]                                               # 열은 테스트 SQL 의 결과 그대로 (value_field, n_records)
    assert dbt.query("select count(*) from information_schema.tables where table_schema='main_dbt_test__audit'") == [(1,)]   # 켠 테스트만


def test_build_skips_downstream_when_an_error_test_fails_but_not_on_warn(dbt):
    res = dbt.run("build", "--select", "+order_summary", "--vars", "{pending_severity: error}", ok=False)
    r = by_name(res)
    assert res.success is False
    assert r["assert_no_pending_orders"].status == "fail"
    assert r["orders"].status == "success"                                        # 테스트는 모델 다음에 돈다
    assert r["order_summary"].status == "skipped"                                 # 상류 테스트 실패 → 하류 모델 skip
    assert r["unique_order_summary_customer_id"].status == "skipped"

    res = dbt.run("build", "--select", "+order_summary")                          # 기본 var: warn
    r = by_name(res)
    assert r["assert_no_pending_orders"].status == "warn" and r["order_summary"].status == "success"


def test_custom_generic_test_catches_bad_rows_when_they_appear(dbt):
    dbt.exec("insert into raw_orders values (6, 1, -5.0, 'paid', timestamp '2024-03-07 10:00:00')")   # seed 테이블을 직접 더럽힘
    dbt.run("run", "--select", "orders")
    res = dbt.run("test", "--select", "orders,test_name:positive", ok=False)
    (r,) = res.result.results
    assert (r.status, r.failures) == ("fail", 1) and res.success is False
    dbt.run("seed", "--select", "raw_orders")                                      # 원복
    dbt.run("run", "--select", "orders")
