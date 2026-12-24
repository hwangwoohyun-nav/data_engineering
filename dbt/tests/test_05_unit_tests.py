"""notes/05-unit-tests.md 의 증거. unit test 는 입력을 mock 해서 모델 로직만 검증한다."""
import re

import pytest

C = "compiled/learn_dbt/models/05_unit_tests/_05_unit_tests.yml/models/05_unit_tests"


def plain(msg: str) -> str:
    return re.sub(r"\x1b\[[0-9;]*m", "", msg)                                     # 메시지에 ANSI 색 코드가 섞여 있다


def by_name(res):
    return {r.node.name: r for r in res.result.results}


@pytest.fixture(scope="module", autouse=True)
def seeded(dbt):
    dbt.run("seed")
    dbt.exec("create schema if not exists raw")
    dbt.exec("create table raw.events (event_id integer, user_id integer, event_type varchar, loaded_at timestamp)")


def test_unit_test_needs_the_input_relations_to_exist_even_though_rows_are_mocked(dbt):
    res = dbt.run("test", "--select", "customer_tier,test_type:unit", ok=False)
    (r,) = res.result.results
    assert r.status == "error" and "orders" in r.message                         # ref('orders') 가 DB 에 없어 열 타입을 못 가져옴


def test_this_input_needs_the_model_itself_to_exist(dbt):
    dbt.run("run", "--select", "orders")                                          # customer_tier 의 상류
    res = dbt.run("test", "--select", "test_type:unit", ok=False)
    r = by_name(res)
    assert r["tier_boundaries_and_refunds_are_excluded"].status == "pass"        # 상류(orders)만 있으면 된다. customer_tier 자신은 없어도 됨
    assert r["incremental_run_only_takes_rows_newer_than_this"].status == "error"
    assert 'relation "learn"."main"."events_inc_merge" because the relation doesn\'t exist' in r["incremental_run_only_takes_rows_newer_than_this"].message


def test_unit_test_runs_the_model_sql_against_mocked_inputs(dbt):
    dbt.run("run", "--select", "events_inc_merge")                                # this 입력의 열 타입을 가져올 relation (빈 테이블이어도 됨)
    res = dbt.run("test", "--select", "test_type:unit")
    r = by_name(res)
    assert r["tier_boundaries_and_refunds_are_excluded"].status == "pass"
    assert r["incremental_run_only_takes_rows_newer_than_this"].status == "pass"
    assert dbt.query("select count(*) from information_schema.tables where table_name='customer_tier'") == [(0,)]
    sql = (dbt.target / C / "tier_boundaries_and_refunds_are_excluded.sql").read_text()
    assert "union all" in sql and "__dbt__cte__orders" in sql                     # 입력을 union all 로 만든 CTE 로 바꿔치기
    assert 'try_cast(300 as DOUBLE) as "amount"' in sql                           # 열 타입은 실제 relation 에서 가져와 cast
    assert 'try_cast(null as TIMESTAMP) as "ordered_at"' in sql                   # 안 준 열은 null


def test_incremental_override_compiles_the_is_incremental_branch(dbt):
    sql = (dbt.target / C / "incremental_run_only_takes_rows_newer_than_this.sql").read_text()
    assert "where loaded_at >" in sql                                             # overrides.macros.is_incremental: true
    assert "__dbt__cte__" in sql and "events_inc_merge" in sql                   # this 도 mock 입력으로 바꿔치기


def test_failing_unit_test_shows_a_diff_and_build_skips_the_model(dbt):
    res = dbt.run("build", "--select", "customer_tier", "--vars", "{enable_failing_unit_test: true}", ok=False)
    r = by_name(res)
    assert r["deliberately_wrong_expectation"].status == "fail"
    msg = plain(r["deliberately_wrong_expectation"].message)
    assert "actual differs from expected" in msg and "silver→gold" in msg       # 틀린 셀만 diff 로 보여준다
    assert r["customer_tier"].status == "skipped"                                 # unit test 는 모델보다 먼저 돌고, 실패하면 모델을 안 만든다
    assert r["tier_boundaries_and_refunds_are_excluded"].status in ("pass", "skipped")   # 같은 모델의 다른 unit test: 먼저 돌았으면 pass, 실패 뒤면 skipped (순서 비결정)

    res = dbt.run("build", "--select", "customer_tier")
    assert by_name(res)["customer_tier"].status == "success"
    assert dbt.query("select customer_id, tier from customer_tier order by 1") == [(1, "gold"), (3, "bronze")]
