"""notes/12-real-account.md 의 증거 (예정). 실 계정(.env) 이 있어야 돈다. fakesnow 가 못 하는 것만 모았다.
테스트가 만드는 객체는 전부 LEARN_12_<id> 접두어이고 끝나면 지운다. 운영 계정에 돌리지 말 것."""
import time
import uuid

import pytest
from snowflake.connector.errors import ProgrammingError

pytestmark = pytest.mark.usefixtures("real_conn")
RUN = uuid.uuid4().hex[:8].upper()
DB, WH, ROLE = f"LEARN_12_{RUN}", f"LEARN_12_WH_{RUN}", f"LEARN_12_ROLE_{RUN}"


@pytest.fixture(scope="module")
def cur(real_conn):
    c = real_conn.cursor()
    c.execute(f"create database {DB}")
    c.execute(f"use schema {DB}.public")
    yield c
    c.execute("use role " + (real_conn.role or "ACCOUNTADMIN"))
    for stmt in (f"drop database if exists {DB}", f"drop warehouse if exists {WH}", f"drop role if exists {ROLE}"):
        try:
            c.execute(stmt)
        except ProgrammingError:
            pass


def test_virtual_warehouse_lifecycle(cur):
    cur.execute(f"create warehouse {WH} warehouse_size = 'XSMALL' auto_suspend = 60 auto_resume = true initially_suspended = true")
    cur.execute(f"use warehouse {WH}")
    assert cur.execute("select current_warehouse()").fetchone() == (WH,)
    row = [r for r in cur.execute("show warehouses like %s", (WH,)).fetchall()][0]
    assert row[1] == WH and row[2] in ("SUSPENDED", "STARTED") and row[3] == "X-Small"
    cur.execute("select 1")                                                      # auto_resume: 쿼리가 깨운다
    state = [r[2] for r in cur.execute("show warehouses like %s", (WH,)).fetchall()][0]
    assert state in ("STARTED", "RESUMING")
    cur.execute(f"alter warehouse {WH} suspend")
    assert [r[2] for r in cur.execute("show warehouses like %s", (WH,)).fetchall()][0] in ("SUSPENDED", "SUSPENDING")
    cur.execute(f"alter warehouse {WH} set warehouse_size = 'SMALL'")
    assert [r[3] for r in cur.execute("show warehouses like %s", (WH,)).fetchall()][0] == "Small"


def test_time_travel_and_undrop(cur):
    cur.execute("create table tt (id int)")
    cur.execute("insert into tt values (1), (2), (3)")
    cur.execute("delete from tt where id = 3")
    delete_qid = cur.sfqid
    assert cur.execute("select count(*) from tt").fetchone() == (2,)
    assert cur.execute("select count(*) from tt before (statement => %s)", (delete_qid,)).fetchone() == (3,)   # 삭제 직전
    cur.execute("create table tt_restored clone tt before (statement => %s)", (delete_qid,))                 # 과거 시점 clone
    assert cur.execute("select count(*) from tt_restored").fetchone() == (3,)
    cur.execute("drop table tt")
    with pytest.raises(ProgrammingError):
        cur.execute("select count(*) from tt")
    cur.execute("undrop table tt")
    assert cur.execute("select count(*) from tt").fetchone() == (2,)
    cur.execute("create transient table tr (id int) data_retention_time_in_days = 0")
    cur.execute("insert into tr values (1)")
    cur.execute("delete from tr")
    with pytest.raises(ProgrammingError):                                          # 보존 0일이면 Time Travel 없음
        cur.execute("select count(*) from tr before (statement => %s)", (cur.sfqid,))


def test_zero_copy_clone_shares_storage_until_changed(cur):
    cur.execute("create table big as select seq4() as n from table(generator(rowcount => 100000))")
    cur.execute("create table big_clone clone big")
    time.sleep(2)
    rows = cur.execute("select table_name, bytes, active_bytes from %s.information_schema.table_storage_metrics "
                       "where table_name in ('BIG', 'BIG_CLONE') and table_dropped is null" % DB).fetchall()
    sizes = {r[0]: r[1] for r in rows}
    assert sizes["BIG_CLONE"] == 0 or sizes["BIG_CLONE"] < sizes["BIG"]            # clone 은 자기 스토리지가 (거의) 없다


def test_stream_captures_changes_and_is_consumed_by_dml(cur):
    cur.execute("create table src (id int, v varchar)")
    cur.execute("create stream src_stream on table src")
    cur.execute("insert into src values (1, 'a'), (2, 'b')")
    cur.execute("update src set v = 'B' where id = 2")
    changes = cur.execute("select id, metadata$action, metadata$isupdate from src_stream order by id, metadata$action").fetchall()
    assert (1, "INSERT", False) in changes and len([c for c in changes if c[0] == 2]) >= 1
    assert cur.execute("select system$stream_has_data('src_stream')").fetchone() == (True,)
    cur.execute("create table sink as select * from src where 1 = 0")
    cur.execute("insert into sink select id, v from src_stream where metadata$action = 'INSERT'")   # DML 이 스트림을 소비한다
    assert cur.execute("select system$stream_has_data('src_stream')").fetchone() == (False,)
    assert cur.execute("select count(*) from src_stream").fetchone() == (0,)


def test_task_runs_sql_on_a_schedule_or_on_demand(cur):
    cur.execute("create table task_log (ts timestamp_ntz)")
    cur.execute(f"create task t1 warehouse = {WH} schedule = '60 minute' as insert into task_log values (current_timestamp())")
    assert [r[10] for r in cur.execute("show tasks like 'T1'").fetchall()] == ["suspended"]      # 만들면 suspended
    cur.execute("execute task t1")
    for _ in range(30):
        if cur.execute("select count(*) from task_log").fetchone()[0] == 1:
            break
        time.sleep(2)
    assert cur.execute("select count(*) from task_log").fetchone() == (1,)
    cur.execute("alter task t1 resume")
    assert [r[10] for r in cur.execute("show tasks like 'T1'").fetchall()] == ["started"]
    cur.execute("alter task t1 suspend")


def test_dynamic_table_refreshes_from_its_query(cur):
    cur.execute("create table dt_src (id int)")
    cur.execute("insert into dt_src values (1), (2)")
    cur.execute(f"create dynamic table dt target_lag = '1 minute' warehouse = {WH} as select count(*) as n from dt_src")
    cur.execute("alter dynamic table dt refresh")
    assert cur.execute("select n from dt").fetchone() == (2,)
    cur.execute("insert into dt_src values (3)")
    cur.execute("alter dynamic table dt refresh")
    assert cur.execute("select n from dt").fetchone() == (3,)
    assert [r[1] for r in cur.execute("show dynamic tables like 'DT'").fetchall()] == ["DT"]


def test_rbac_grants_gate_access(cur, real_conn):
    current_role = cur.execute("select current_role()").fetchone()[0]
    cur.execute("create table secret (id int)")
    cur.execute("insert into secret values (1)")
    cur.execute(f"create role {ROLE}")
    cur.execute(f"grant role {ROLE} to user {real_conn.user}")
    cur.execute(f"grant usage on warehouse {WH} to role {ROLE}")
    cur.execute(f"use role {ROLE}")
    with pytest.raises(ProgrammingError, match="does not exist or not authorized"):   # DB usage 조차 없다
        cur.execute(f"select count(*) from {DB}.public.secret")
    cur.execute(f"use role {current_role}")
    cur.execute(f"grant usage on database {DB} to role {ROLE}")
    cur.execute(f"grant usage on schema {DB}.public to role {ROLE}")
    cur.execute(f"use role {ROLE}")
    with pytest.raises(ProgrammingError, match="does not exist or not authorized"):   # 테이블 SELECT 권한이 없다
        cur.execute(f"select count(*) from {DB}.public.secret")
    cur.execute(f"use role {current_role}")
    cur.execute(f"grant select on table {DB}.public.secret to role {ROLE}")
    cur.execute(f"use role {ROLE}")
    assert cur.execute(f"select count(*) from {DB}.public.secret").fetchone() == (1,)
    cur.execute(f"use role {current_role}")


def test_query_history_and_result_cache(cur):
    cur.execute("select count(*) from big")
    first = cur.sfqid
    cur.execute("select count(*) from big")
    second = cur.sfqid
    time.sleep(3)
    rows = cur.execute("select query_id, execution_status, warehouse_name from table(information_schema.query_history_by_session()) "
                       "where query_id in (%s, %s)", (first, second)).fetchall()
    assert {r[0] for r in rows} == {first, second} and {r[1] for r in rows} == {"SUCCESS"}
    assert cur.execute("select * from table(result_scan(%s))", (first,)).fetchone()[0] == 100000   # 결과를 query id 로 다시 꺼낸다
    assert cur.execute("select last_query_id()").fetchone()[0]
