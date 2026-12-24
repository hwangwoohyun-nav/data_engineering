"""notes/02-sources.md 의 증거. seed 는 dbt 가 적재하는 작은 CSV, source 는 dbt 바깥에서 적재된 테이블의 선언이다."""


def col_type(dbt, schema: str, table: str, col: str) -> str:
    return dbt.query(f"select data_type from information_schema.columns where table_schema='{schema}' and table_name='{table}' and column_name='{col}'")[0][0]


def test_seed_loads_csv_as_a_table_and_ref_works_on_it(dbt):
    res = dbt.run("seed")
    assert sorted(r.node.name for r in res.result.results) == ["raw_customers", "raw_orders", "raw_zip_inferred"]
    assert dbt.query("select count(*) from raw_orders") == [(5,)]
    dbt.run("run", "--select", "stg_customers")
    assert dbt.query("select customer_id, name from stg_customers order by 1") == [(1, "kim"), (2, "lee"), (3, "park")]


def test_seed_type_inference_drops_leading_zeros_unless_column_types_is_set(dbt):
    assert col_type(dbt, "main", "raw_zip_inferred", "postal_code") == "INTEGER"
    assert dbt.query("select postal_code from raw_zip_inferred where id=1") == [(1234,)]            # 0 이 사라짐
    assert col_type(dbt, "main", "raw_customers", "postal_code") == "VARCHAR"
    assert dbt.query("select postal_code from raw_customers where id=1") == [("01234",)]
    assert col_type(dbt, "main", "raw_orders", "ordered_at") == "TIMESTAMP"                        # 날짜 문자열은 추론됨


def test_running_seed_again_replaces_rows_instead_of_appending(dbt):
    dbt.run("seed", "--select", "raw_orders")
    assert dbt.query("select count(*) from raw_orders") == [(5,)]


def test_source_is_only_a_declaration_so_run_fails_until_someone_loads_it(dbt):
    res = dbt.run("run", "--select", "stg_events", ok=False)
    assert res.success is False
    (r,) = res.result.results
    assert r.status == "error" and "raw.events" in r.message                                        # Catalog Error
    compiled = (dbt.target / "compiled/learn_dbt/models/02_sources/stg_events.sql").read_text()
    assert 'from "learn"."raw"."events"' in compiled                                                # source() → schema 는 sources.yml 의 schema

    dbt.exec("create schema if not exists raw")
    dbt.exec("""create table raw.events as
                select * from (values (1, 1, 'login', now() - interval 1 hour), (2, 2, 'click', now() - interval 1 hour))
                t(event_id, user_id, event_type, loaded_at)""")
    res = dbt.run("run", "--select", "stg_events")
    assert dbt.query("select count(*) from stg_events") == [(2,)]


def test_source_freshness_compares_max_loaded_at_with_now(dbt):
    res = dbt.run("source", "freshness", "--select", "source:raw.events", ok=False)
    (r,) = res.result.results
    assert r.status == "warn"                                                                       # 1시간 전: warn_after 30m 넘고 error_after 2h 는 안 넘음
    assert 1700 < r.age < 3800

    dbt.exec("insert into raw.events values (3, 1, 'logout', now())")
    res = dbt.run("source", "freshness", "--select", "source:raw.events")
    assert res.result.results[0].status == "pass"

    dbt.exec("update raw.events set loaded_at = now() - interval 3 hour")
    res = dbt.run("source", "freshness", "--select", "source:raw.events", ok=False)
    assert res.success is False and res.result.results[0].status == "error"
    assert (dbt.target / "sources.json").exists()
