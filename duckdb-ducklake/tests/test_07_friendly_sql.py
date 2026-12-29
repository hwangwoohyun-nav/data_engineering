"""notes/07-friendly-sql.md 의 증거. DuckDB 방언: FROM-first/EXCLUDE/GROUP BY ALL/QUALIFY/COLUMNS/람다, 중첩 타입, PIVOT, ASOF/POSITIONAL/NEAREST 조인, 매크로, 재귀 CTE, 변수, MERGE, 데이터 수정 CTE, 트리거."""
from __future__ import annotations

import datetime as dt

import duckdb
import pytest

from conftest import one, q


@pytest.fixture
def db(con):
    con.execute("""create table sales as select * from (values (1,'a',10,'2024-01-01'::date),(2,'b',20,'2024-01-02'::date),(3,'a',30,'2024-01-03'::date)) t(id, cat, amt, d)""")
    con.execute("""create table prices as select * from (values ('x','2024-01-01 00:00'::timestamp, 10),('x','2024-01-01 02:00'::timestamp, 12)) t(sym, ts, px)""")
    con.execute("""create table trades as select * from (values ('x','2024-01-01 01:30'::timestamp),('x','2024-01-01 03:00'::timestamp)) t(sym, ts)""")
    return con


def test_select_shortcuts(db):
    assert q(db, "from sales select cat, sum(amt) group by all order by all") == [("a", 40), ("b", 20)]
    assert q(db, "select * exclude (d) replace (amt * 2 as amt) from sales order by id limit 1") == [(1, "a", 20)]
    assert q(db, "select id from sales qualify row_number() over (partition by cat order by amt desc) = 1 order by id") == [(2,), (3,)]
    assert q(db, "select columns(lambda c: c like 'a%') from sales where id = 1") == [(10,)]        # amt 만
    assert q(db, "select max(columns('(c|a)..'))  from sales") == [("b", 30)]                        # cat, amt
    assert q(db, "select x: 1, y: 'a'") == [(1, "a")] and q(db, "select 1 a, 2 b,") == [(1, 2)]      # prefix alias, trailing comma
    assert q(db, "select 'abc'.upper(), [1, 2].len(), 'hello'[2:3], [1, 2, 3, 4][-2:]") == [("ABC", 2, "el", [3, 4])]
    assert q(db, "select try(cast('x' as int)), try_cast('x' as int), 7 // 2, 7 % 3, 3 ^ 2") == [(None, None, 3, 1, 9.0)]
    assert q(db, "select 'abc' ~ 'b', 'abc' similar to 'a.c'") == [(True, True)]
    assert q(db, "select column_name, min, max, approx_unique from (summarize sales) where column_name = 'amt'") == [("amt", "10", "30", 3)]


def test_nested_types_and_lambdas(db):
    assert q(db, "select [x * 2 for x in [1, 2, 3] if x > 1], list_transform([1, 2], lambda x: x + 1), list_filter([1, 2, 3], lambda x: x % 2 = 1), list_reduce([1, 2, 3], lambda a, b: a + b)") == [([4, 6], [2, 3], [1, 3], 6)]
    assert q(db, "select {'a': 1, 'b': 'x'}.a, map {'k': 1}['k'], union_tag(union_value(str := 'y')::union(num int, str varchar))") == [(1, 1, "str")]
    assert q(db, "select unnest([1, 2]) as u, unnest({'a': 1, 'b': 2})") == [(1, 1, 2), (2, 1, 2)]          # 리스트는 행으로, struct 는 열로
    assert q(db, "select unnest([{'a': [1, 2]}], recursive := true)") == [([1, 2],)]      # 리스트→struct 까지 펴고(열 a), 그 안의 리스트는 값으로 남긴다
    assert q(db, """select '{"a": {"b": [1, 2]}}'::json -> 'a' ->> 'b', json_extract('{"a": 1}', '$.a')""") == [("[1,2]", "1")]


def test_pivot_unpivot_and_window_frames(db):
    assert q(db, "pivot sales on cat using sum(amt) group by id order by id") == [(1, 10, None), (2, None, 20), (3, 30, None)]
    assert q(db, "unpivot (select 1 id, 10 a, 20 b) on a, b into name k value v") == [(1, "a", 10), (1, "b", 20)]
    assert q(db, "select id, sum(amt) over (order by id rows between 1 preceding and current row) from sales order by id") == [(1, 10), (2, 30), (3, 50)]
    assert q(db, "select id, sum(amt) over (order by id rows between 1 preceding and 1 following exclude current row) from sales order by id") == [(1, 20), (2, 40), (3, 20)]
    assert q(db, "select cat, sum(amt) from sales group by cube (cat) order by all") == [("a", 40), ("b", 20), (None, 60)]


def test_asof_positional_nearest_joins(db):
    """ASOF: 같은 키에서 ts 이하인 가장 최근 행 하나. POSITIONAL: 행 번호로 짝. NEAREST(2.0): ON 없이 거리/유사도 식으로 k 개."""
    assert q(db, "select t.ts, p.px from trades t asof join prices p on t.sym = p.sym and t.ts >= p.ts order by 1") == [
        (dt.datetime(2024, 1, 1, 1, 30), 10), (dt.datetime(2024, 1, 1, 3, 0), 12)]
    assert q(db, "select * from (select unnest([1, 2]) a) positional join (select unnest(['x', 'y']) b)") == [(1, "x"), (2, "y")]
    assert q(db, "select t.ts, p.ts from trades t join prices p nearest 1 by distance abs(epoch(t.ts - p.ts)) order by 1") == [
        (dt.datetime(2024, 1, 1, 1, 30), dt.datetime(2024, 1, 1, 2, 0)), (dt.datetime(2024, 1, 1, 3, 0), dt.datetime(2024, 1, 1, 2, 0))]
    assert len(q(db, "select * from trades t join prices p nearest 2 by distance abs(epoch(t.ts - p.ts))")) == 4


def test_macros_recursive_cte_variables(db):
    db.execute("create macro add1(x) as x + 1")
    db.execute("create macro top_cat(n) as table select cat, sum(amt) as s from sales group by cat order by s desc limit n")
    assert one(db, "select add1(1)") == 2 and q(db, "from top_cat(1)") == [("a", 40)]
    assert one(db, "with recursive r(n) as (select 1 union all select n + 1 from r where n < 5) select sum(n) from r") == 15
    assert q(db, "with recursive r(n, cnt) using key (n) as (select 1, 1 union all select n % 3, cnt + 1 from r where cnt < 10) select * from r order by n") == [(1, 10)]   # 키별 최신 행만 유지
    db.execute("set variable thr = 15")
    assert q(db, "select getvariable('thr'), $thr") == [(15, 15)]                 # 2.0: $var
    assert one(db, "select count(*) from sales where amt > $thr") == 2
    assert one(db, "select name from duckdb_variables()") == "thr"


def test_merge_returning_and_data_modifying_cte(db):
    db.execute("""merge into sales using (values (1,'a',99,'2024-01-01'::date), (9,'z',1,'2024-01-09'::date)) s(id, cat, amt, d) on sales.id = s.id
                  when matched then update set amt = s.amt when not matched then insert values (s.id, s.cat, s.amt, s.d)""")
    assert q(db, "select id, amt from sales order by id") == [(1, 99), (2, 20), (3, 30), (9, 1)]
    assert q(db, "merge into sales using (values (2, 5)) s(id, amt) on sales.id = s.id when matched then update set amt = s.amt returning merge_action, id") == [("UPDATE", 2)]
    assert q(db, "insert into sales by name select 60 as id, 'w' as cat, 2 as amt, '2024-02-01'::date as d returning id") == [(60,)]
    assert q(db, "update sales set amt = amt + 1 where id = 60 returning id, amt") == [(60, 3)]
    # 2.0 데이터 수정 CTE: 지운 행을 그대로 다른 곳에 넣는다
    db.execute("create table archive as from sales limit 0")
    assert one(db, "with del as (delete from sales where id = 9 returning *) insert into archive select * from del") == 1
    assert one(db, "select count(*) from sales") == 4 and q(db, "select id from archive") == [(9,)]


def test_triggers(db):
    """2.0 트리거: 본문은 SQL 문 하나. 행 단위는 AFTER 만, NEW.col 참조. 문 단위는 REFERENCING NEW TABLE 로 전이 테이블."""
    db.execute("create table log(msg varchar)")
    db.execute("create trigger t_ins after insert on sales for each row insert into log values ('ins ' || new.id)")
    db.execute("insert into sales values (50, 'q', 1, '2024-01-05'::date), (51, 'q', 1, '2024-01-05'::date)")
    assert q(db, "select msg from log order by 1") == [("ins 50",), ("ins 51",)]
    assert q(db, "select trigger_name, table_name, action_timing, event_manipulation, for_each from duckdb_triggers()") == [("t_ins", "sales", "AFTER", "INSERT", "ROW")]
    with pytest.raises(duckdb.Error):
        db.execute("create trigger t_bad before insert on sales for each row insert into log values ('x')")     # BEFORE ... FOR EACH ROW 미지원
    db.execute("create table cnt(n int)")
    db.execute("create trigger t_stmt after delete on sales referencing old table as o for each statement insert into cnt select count(*) from o")
    db.execute("delete from sales where cat = 'q'")
    assert q(db, "select n from cnt") == [(2,)]
    with pytest.raises(duckdb.Error, match="trigger"):
        db.execute("merge into sales using (values (1, 5)) s(id, amt) on sales.id = s.id when matched then update set amt = s.amt")   # 트리거 있는 테이블엔 MERGE 불가
    db.execute("drop trigger t_ins on sales")
    assert one(db, "select count(*) from duckdb_triggers()") == 1


def test_nested_schemas(db):
    db.execute("create schema finance")
    db.execute("create schema finance.reports")
    db.execute("create table finance.reports.q3 as select 1 as revenue")
    assert one(db, "select revenue from finance.reports.q3") == 1
    assert q(db, "select schema_name, parent_schema from duckdb_schemas() where not internal order by 1") == [("finance", None), ("reports", "finance")]
    assert q(db, "select schema_name, table_name from duckdb_tables() where table_name = 'q3'") == [("reports", "q3")]      # 카탈로그엔 부모 참조로만 중첩이 보인다
