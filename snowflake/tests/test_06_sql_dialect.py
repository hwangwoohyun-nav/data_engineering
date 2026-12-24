"""notes/06-sql-dialect.md 의 증거. (fakesnow 서버 + 진짜 커넥터)"""
import datetime as dt
from decimal import Decimal

import pytest


@pytest.fixture(scope="module", autouse=True)
def orders(server_cur):
    server_cur.execute("create table o (id int, cust varchar, region varchar, amt number(10,2), d date)")
    server_cur.execute("insert into o values (1,'ann','east',10,'2024-01-05'), (2,'bob','west',20,'2024-01-20'), "
                       "(3,'ann','east',30,'2024-02-01'), (4,'cat','west',null,'2024-02-15'), (5,'bob','east',50,'2024-03-01')")


def rows(cur, sql):
    return cur.execute(sql).fetchall()


def test_qualify_filters_on_window_results_without_a_subquery(server_cur):
    # 고객별 최고 금액 주문 한 건: 서브쿼리 없이 QUALIFY
    assert rows(server_cur, "select id, cust from o qualify row_number() over (partition by cust order by amt desc nulls last) = 1 order by id") \
        == [(3, "ann"), (4, "cat"), (5, "bob")]
    assert rows(server_cur, "select cust, r from (select cust, rank() over (order by amt desc nulls last) r from o) where r <= 2 order by r") \
        == rows(server_cur, "select cust, rank() over (order by amt desc nulls last) r from o qualify r <= 2 order by r")   # 같은 결과, 더 짧다


def test_select_star_exclude_rename_replace(server_cur):
    assert rows(server_cur, "select * exclude (d, region) from o where id = 1") == [(1, "ann", Decimal("10.00"))]
    server_cur.execute("select * rename (amt as amount) from o where id = 1")
    assert [d.name for d in server_cur.description] == ["ID", "CUST", "REGION", "AMOUNT", "D"]
    assert rows(server_cur, "select * replace (amt * 2 as amt) from o where id = 1")[0][3] == Decimal("20.00")
    assert rows(server_cur, "select * exclude d rename cust as c from o where id = 1") == [(1, "ann", "east", Decimal("10.00"))]


def test_group_by_all_and_positional(server_cur):
    assert rows(server_cur, "select cust, region, sum(amt) from o group by all order by 1, 2") \
        == [("ann", "east", Decimal("40.00")), ("bob", "east", Decimal("50.00")), ("bob", "west", Decimal("20.00")), ("cat", "west", None)]
    assert rows(server_cur, "select cust, sum(amt) from o group by 1 order by 1") == rows(server_cur, "select cust, sum(amt) from o group by cust order by 1")


def test_conditional_shorthands(server_cur):
    assert rows(server_cur, "select iff(amt > 15, 'big', 'small'), nvl(amt, 0), nvl2(amt, 'has', 'none'), zeroifnull(amt), "
                            "nullif(amt, 10), decode(region, 'east', 'E', 'west', 'W', '?'), ifnull(amt, -1) from o where id in (1, 4) order by id") \
        == [("small", Decimal("10.00"), "has", Decimal("10.00"), None, "E", Decimal("10.00")),
            ("small", Decimal("0.00"), "none", Decimal("0.00"), None, "W", Decimal("-1.00"))]   # NULL > 15 는 NULL → IFF 는 else 쪽


def test_date_arithmetic_has_three_spellings(server_cur):
    r = rows(server_cur, "select dateadd(day, 1, d)::date, (d + 1)::date, (d + interval '1 day')::date, dateadd(month, 1, d)::date, "
                         "datediff(day, d, '2024-12-31'), datediff(month, d, '2024-12-31'), date_trunc('month', d)::date, last_day(d), year(d), dayname(d) from o where id = 1")[0]
    assert r[:3] == (dt.date(2024, 1, 6),) * 3
    assert r[3:] == (dt.date(2024, 2, 5), 361, 11, dt.date(2024, 1, 1), dt.date(2024, 1, 31), 2024, "Fri")
    assert rows(server_cur, "select dateadd(month, 1, '2024-01-31'::date), add_months('2024-01-31', 1)::date, datediff(year, '2023-12-31', '2024-01-01')") \
        == [(dt.date(2024, 2, 29), dt.date(2024, 2, 29), 1)]          # 월말 보정, DATEDIFF 는 경계 넘김 횟수 (하루 차이도 1년)
    assert rows(server_cur, "select '2024-03-01'::date - '2024-01-01'::date, time_slice('2024-01-05 10:17:00'::timestamp, 15, 'minute')") \
        == [(60, dt.datetime(2024, 1, 5, 10, 15))]


def test_listagg_and_string_matching(server_cur):
    assert rows(server_cur, "select region, listagg(distinct cust, ',') within group (order by cust) from o group by region order by 1") \
        == [("east", "ann,bob"), ("west", "bob,cat")]
    assert rows(server_cur, "select distinct cust from o where cust ilike 'A%'") == [("ann",)]
    assert rows(server_cur, "select 'Ann' ilike 'ann', 'Ann' like 'ann'") == [(True, False)]
    assert rows(server_cur, "select distinct cust from o where cust like any ('a%', 'b%') order by 1") == [("ann",), ("bob",)]
    # 정규식은 문자열 전체에 걸린다 (암묵 anchoring)
    assert rows(server_cur, "select distinct cust from o where cust rlike 'a'") == []
    assert rows(server_cur, "select distinct cust from o where cust rlike 'a.*'") == [("ann",)]
    assert rows(server_cur, "select split_part('a-b-c', '-', 2), split_part('a-b-c', '-', -1), regexp_substr('abc123def', '[0-9]+'), "
                            "regexp_replace('a1b2', '[0-9]', ''), initcap('hello world'), concat_ws('-', 'a', 'b'), 'a' || 1, lpad('7', 3, '0')") \
        == [("b", "c", "123", "ab", "Hello World", "a-b", "a1", "007")]


def test_top_sample_values_minus(server_cur):
    assert rows(server_cur, "select top 2 id from o order by id") == [(1,), (2,)]
    assert rows(server_cur, "select count(*) from o sample (2 rows)") == [(2,)]
    assert rows(server_cur, "select * from values (1, 'a'), (2, 'b') as t(n, s)") == [(1, "a"), (2, "b")]
    assert rows(server_cur, "select column1, column2 from values (1, 'a')") == [(1, "a")]   # 별칭 없으면 COLUMN1, COLUMN2
    assert rows(server_cur, "select id from o minus select id from o where id > 2 order by 1") == [(1,), (2,)]   # MINUS = EXCEPT


def test_pivot_unpivot(server_cur):
    assert rows(server_cur, "select * from (select cust, region, amt from o) pivot (sum(amt) for region in ('east', 'west')) order by cust") \
        == [("ann", Decimal("40.00"), None), ("bob", Decimal("50.00"), Decimal("20.00")), ("cat", None, None)]
    wide = "select cust, sum(iff(region = 'east', amt, 0)) east, sum(iff(region = 'west', amt, 0)) west from o group by cust"
    assert rows(server_cur, f"select * from ({wide}) unpivot (amt for region in (east, west)) order by 1, 2")[:2] \
        == [("ann", "EAST", Decimal("40.00")), ("ann", "WEST", Decimal("0.00"))]                   # 열 이름이 값이 되므로 대문자


def test_window_and_aggregate_extras(server_cur):
    assert rows(server_cur, "select id, lag(amt) over (partition by cust order by id), sum(amt) over (order by id rows between unbounded preceding and current row) from o order by id") \
        == [(1, None, Decimal("10.00")), (2, None, Decimal("30.00")), (3, Decimal("10.00"), Decimal("60.00")), (4, None, Decimal("60.00")), (5, Decimal("20.00"), Decimal("110.00"))]
    assert rows(server_cur, "select count_if(amt > 15), median(amt), min_by(cust, amt), max_by(cust, amt), approx_count_distinct(cust) from o") \
        == [(3, Decimal("25.00"), "ann", "bob", 3)]
    assert rows(server_cur, "select seq4(), uniform(1, 10, random()) between 1 and 10 from table(generator(rowcount => 3))") == [(0, True), (1, True), (2, True)]


def test_recursive_cte_and_asof_join(server_cur):
    assert rows(server_cur, "with recursive r(n) as (select 1 union all select n + 1 from r where n < 3) select * from r order by 1") == [(1,), (2,), (3,)]
    server_cur.execute("create table rates (at date, rate number(5,2))")
    server_cur.execute("insert into rates values ('2024-01-01', 1.0), ('2024-02-01', 2.0)")
    # ASOF JOIN: 주문일 이전의 가장 최근 환율
    assert rows(server_cur, "select o.id, r.rate from o asof join rates r match_condition (o.d >= r.at) order by o.id") \
        == [(1, Decimal("1.00")), (2, Decimal("1.00")), (3, Decimal("2.00")), (4, Decimal("2.00")), (5, Decimal("2.00"))]


def test_object_construct_star_and_null_ordering(server_cur):
    assert rows(server_cur, "select object_construct(*) from o where id = 4") == [('{"ID":4,"CUST":"cat","REGION":"west","D":"2024-02-15"}',)]   # NULL 열은 빠진다
    assert rows(server_cur, "select id from o order by amt desc limit 1") == [(4,)]          # DESC 는 NULL 이 먼저 (NULLS FIRST 기본)
    assert rows(server_cur, "select id from o order by amt desc nulls last limit 1") == [(5,)]
    assert rows(server_cur, "select id from o order by amt limit 1") == [(1,)]               # ASC 는 NULL 이 마지막
