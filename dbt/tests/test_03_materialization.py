"""notes/03-materialization.md 의 증거. ephemeral/incremental 이 실제로 어떤 SQL 을 보내고 무엇을 남기는지 확인한다."""
import re

import pytest

D = "models/03_materialization"


def compiled(dbt, name):
    return (dbt.target / "compiled/learn_dbt" / D / f"{name}.sql").read_text()


def run_sql(dbt, name):
    return (dbt.target / "run/learn_dbt" / D / f"{name}.sql").read_text()


def relations(dbt):
    return {r[0]: r[1] for r in dbt.query("select table_name, table_type from information_schema.tables where table_schema='main'")}


@pytest.fixture(scope="module", autouse=True)
def raw_events(dbt):
    dbt.run("seed")
    dbt.exec("create schema if not exists raw")
    dbt.exec("""create table raw.events as select * from (values
        (1, 1, 'login',  timestamp '2024-06-01 10:00:00'),
        (2, 2, 'click',  timestamp '2025-06-01 10:00:00'),
        (3, 1, 'logout', timestamp '2026-06-01 10:00:00')) t(event_id, user_id, event_type, loaded_at)""")


def test_ephemeral_has_no_relation_and_is_inlined_as_a_cte(dbt):
    dbt.run("run", "--select", "paid_order_totals")
    assert "eph_paid_orders" not in relations(dbt)
    assert "__dbt__cte__eph_paid_orders" in compiled(dbt, "paid_order_totals")        # ref 가 CTE 이름으로 치환
    assert dbt.query("select customer_id, total_paid from paid_order_totals order by 1") == [(1, 350.5), (3, 40.0)]


def test_first_incremental_run_is_a_plain_create_table_without_the_filter(dbt):
    res = dbt.run("run", "--select", "events_inc", "events_inc_append", "events_inc_merge")
    assert all(r.status == "success" for r in res.result.results)
    assert "where loaded_at >" not in compiled(dbt, "events_inc")                        # is_incremental() 은 False
    assert re.search(r"create\s+table", run_sql(dbt, "events_inc"))
    assert dbt.query("select count(*) from events_inc") == [(3,)]


def test_second_run_filters_new_rows_and_strategy_decides_how_they_land(dbt):
    dbt.exec("insert into raw.events values (4, 3, 'click', timestamp '2026-12-01 09:00:00')")
    dbt.exec("update raw.events set event_type = 'login_fixed', loaded_at = timestamp '2026-12-02 09:00:00' where event_id = 1")
    res = dbt.run("run", "--select", "events_inc", "events_inc_append", "events_inc_merge")
    assert all(r.status == "success" for r in res.result.results)
    assert "where loaded_at >" in compiled(dbt, "events_inc")                            # is_incremental() 은 True
    assert re.search(r"create\s+temporary\s+table", run_sql(dbt, "events_inc")) or "__dbt_tmp" in run_sql(dbt, "events_inc")
    assert "delete from" in run_sql(dbt, "events_inc").lower() and "insert into" in run_sql(dbt, "events_inc").lower()
    # delete+insert: event 1 은 교체 → 4행, 그 중 event 1 은 새 값
    assert dbt.query("select count(*), count(distinct event_id) from events_inc") == [(4, 4)]
    assert dbt.query("select event_type from events_inc where event_id = 1") == [("login_fixed",)]
    # append: event 1 이 두 번 → 5행
    assert dbt.query("select count(*), count(distinct event_id) from events_inc_append") == [(5, 4)]
    # merge: delete+insert 와 결과 같고 SQL 은 MERGE INTO
    assert dbt.query("select count(*), count(distinct event_id) from events_inc_merge") == [(4, 4)]
    assert "merge into" in run_sql(dbt, "events_inc_merge").lower()


def test_on_schema_change_append_new_columns_vs_default_ignore(dbt):
    dbt.exec("alter table raw.events add column device varchar default 'web'")
    dbt.exec("insert into raw.events values (5, 2, 'click', timestamp '2026-12-03 09:00:00', 'ios')")
    dbt.run("run", "--select", "events_inc", "events_inc_append")
    cols = lambda t: [r[0] for r in dbt.query(f"select column_name from information_schema.columns where table_name='{t}' order by ordinal_position")]
    assert cols("events_inc") == ["event_id", "user_id", "event_type", "loaded_at", "device"]      # append_new_columns
    assert cols("events_inc_append") == ["event_id", "user_id", "event_type", "loaded_at"]        # ignore: 새 열은 조용히 버려짐
    assert dbt.query("select device from events_inc where event_id in (1, 5) order by event_id") == [(None,), ("ios",)]  # 옛 행은 backfill 안 됨


def test_full_refresh_rebuilds_from_scratch(dbt):
    res = dbt.run("run", "--select", "events_inc_append", "--full-refresh")
    assert re.search(r"create\s+table", run_sql(dbt, "events_inc_append"))
    assert "where loaded_at >" not in compiled(dbt, "events_inc_append")
    assert dbt.query("select count(*) from events_inc_append") == [(5,)]                  # 중복이 사라짐
    assert [r[0] for r in dbt.query("select column_name from information_schema.columns where table_name='events_inc_append'")][-1] == "device"


def test_microbatch_runs_one_batch_per_event_time_window(dbt):
    res = dbt.run("run", "--select", "events_microbatch")
    (r,) = res.result.results
    assert r.status == "success"
    assert len(r.batch_results.successful) == 3                                          # 2024, 2025, 2026 (begin ~ now, batch_size=year)
    assert dbt.query("select count(*) from events_microbatch") == [(5,)]
    # 특정 구간만 다시 돌리기 (backfill)
    dbt.exec("update raw.events set event_type = 'click_v2' where event_id = 2")        # 2025 구간
    res = dbt.run("run", "--select", "events_microbatch", "--event-time-start", "2025-01-01", "--event-time-end", "2026-01-01")
    assert len(res.result.results[0].batch_results.successful) == 1
    assert dbt.query("select event_type from events_microbatch where event_id = 2") == [("click_v2",)]
    assert dbt.query("select count(*) from events_microbatch") == [(5,)]
    batches = sorted((dbt.target / "compiled/learn_dbt" / D / "events_microbatch").glob("*.sql"))   # 배치마다 파일 하나
    assert [b.name for b in batches] == ["events_microbatch_2024.sql", "events_microbatch_2025.sql", "events_microbatch_2026.sql"]
    assert "where loaded_at >= '2025-01-01" in batches[1].read_text()                      # source 에 event_time 이 있어 자동 필터
    run_2025 = (dbt.target / "run/learn_dbt" / D / "events_microbatch/events_microbatch_2025.sql").read_text()
    assert "delete from" in run_2025 and "loaded_at < '2026-01-01" in run_2025            # 구간을 지우고 다시 넣는다
