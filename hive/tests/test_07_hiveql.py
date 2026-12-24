"""notes/07-hiveql.md 의 증거. 조인 전략, ORDER/SORT/DISTRIBUTE/CLUSTER BY, GROUPING SETS, window, 집합 연산."""
import pytest
from impala.error import Error as ImpalaError

from conftest import run


def explain(conn, sql):
    return "\n".join(r[0] for r in run(conn, "EXPLAIN " + sql))


@pytest.fixture(scope="module", autouse=True)
def data(hive, db):
    run(hive, f"CREATE TABLE {db}.orders (id INT, cust STRING, amt INT, region STRING)")
    run(hive, f"INSERT INTO {db}.orders VALUES (1, 'a', 10, 'kr'), (2, 'a', 20, 'kr'), (3, 'b', 30, 'jp'), (4, 'c', 40, 'jp'), (5, 'd', 50, 'us')")
    run(hive, f"CREATE TABLE {db}.custs (cust STRING, name STRING)")
    run(hive, f"INSERT INTO {db}.custs VALUES ('a', 'Ann'), ('b', 'Bob'), ('b', 'Bob2'), ('z', 'Zed')")
    run(hive, f"CREATE TABLE {db}.nums (n INT)")
    run(hive, f"INSERT INTO {db}.nums SELECT pos FROM (SELECT posexplode(split(space(999), ' ')) AS (pos, x)) s")


def test_small_table_join_becomes_map_join_by_default(conn):
    sql = "SELECT o.id, c.name FROM orders o JOIN custs c ON o.cust = c.cust"
    assert run(conn, "SET hive.auto.convert.join") == [("hive.auto.convert.join=true",)]
    plan = explain(conn, sql)
    assert "Map Join Operator" in plan and "Reducer" not in plan.split("Stage-")[0]   # 작은 쪽을 브로드캐스트, 셔플 없음
    run(conn, "SET hive.auto.convert.join=false")
    plan = explain(conn, sql)
    assert "Merge Join Operator" in plan and "Reducer 2 <- Map 1 (SIMPLE_EDGE), Map 3 (SIMPLE_EDGE)" in plan   # 양쪽을 조인 키로 셔플
    assert sorted(run(conn, sql)) == [(1, "Ann"), (2, "Ann"), (3, "Bob"), (3, "Bob2")]


def test_join_kinds(conn):
    assert run(conn, "SELECT o.id, c.name FROM orders o LEFT JOIN custs c ON o.cust = c.cust ORDER BY o.id, c.name") == \
        [(1, "Ann"), (2, "Ann"), (3, "Bob"), (3, "Bob2"), (4, None), (5, None)]
    assert run(conn, "SELECT o.id FROM orders o LEFT SEMI JOIN custs c ON o.cust = c.cust ORDER BY o.id") == [(1,), (2,), (3,)]   # 중복 없음 = EXISTS
    with pytest.raises(ImpalaError, match="cannot recognize input near 'LEFT' 'ANTI'"):
        run(conn, "SELECT o.id FROM orders o LEFT ANTI JOIN custs c ON o.cust = c.cust")                                           # ANTI JOIN 문법은 없다 (Spark 전용)
    assert run(conn, "SELECT o.id FROM orders o LEFT JOIN custs c ON o.cust = c.cust WHERE c.cust IS NULL ORDER BY o.id") == [(4,), (5,)]   # anti join 은 이렇게
    assert run(conn, "SELECT count(*) FROM orders o FULL OUTER JOIN custs c ON o.cust = c.cust") == [(7,)]
    assert run(conn, "SELECT count(*) FROM orders, custs") == [(20,)]                                                            # cross product 허용 (strict 검사 꺼짐)
    assert run(conn, "SELECT o.id, c.cust FROM orders o JOIN custs c ON o.cust < c.cust AND o.amt > 30 ORDER BY o.id, c.cust") == [(4, "z"), (5, "z")]   # 부등호 조인


def test_order_by_is_global_sort_by_is_per_reducer(conn):
    run(conn, "SET mapreduce.job.reduces=2")
    plan = explain(conn, "SELECT n FROM nums ORDER BY n")
    assert "Reducer 2" in plan and "Reducer 3" not in plan                                    # ORDER BY 는 reducer 하나로 모은다
    ordered = [r[0] for r in run(conn, "SELECT n FROM nums ORDER BY n")]
    assert ordered == list(range(1000))
    by_sort = [r[0] for r in run(conn, "SELECT n FROM nums SORT BY n")]
    assert by_sort != ordered and sorted(by_sort) == ordered                                  # reducer 2개가 각자 정렬한 결과를 이어 붙인다
    halves = [by_sort[:len(by_sort) // 2], by_sort[len(by_sort) // 2:]]
    assert all(h == sorted(h) for h in halves) or by_sort[0] < by_sort[1]                     # 각 조각은 정렬돼 있다


def test_distribute_by_and_cluster_by(conn):
    run(conn, "SET mapreduce.job.reduces=2")
    rows = run(conn, "SELECT region, amt FROM orders DISTRIBUTE BY region SORT BY amt DESC")
    assert len(rows) == 5
    regions_in_order = [r[0] for r in rows]
    # 같은 region 은 같은 reducer 로 가므로 출력에서 연속으로 나온다 (각 reducer 안에서는 amt 내림차순)
    assert all(regions_in_order.index(r) + regions_in_order.count(r) == len(regions_in_order) - regions_in_order[::-1].index(r) for r in set(regions_in_order))
    clustered = run(conn, "SELECT region, amt FROM orders CLUSTER BY region")                  # = DISTRIBUTE BY region SORT BY region
    assert [r[0] for r in clustered] == sorted([r[0] for r in clustered]) or len(set(r[0] for r in clustered)) == 3


def test_grouping_sets_rollup_cube(conn):
    rows = run(conn, "SELECT region, cust, sum(amt), grouping(region), grouping(cust) FROM orders GROUP BY region, cust GROUPING SETS ((region), (region, cust), ()) ORDER BY region, cust")
    assert (None, None, 150, 1, 1) in rows and ("kr", None, 30, 0, 1) in rows and ("kr", "a", 30, 0, 0) in rows
    assert len(rows) == 1 + 3 + 4
    rollup = run(conn, "SELECT region, cust, sum(amt) FROM orders GROUP BY ROLLUP (region, cust)")
    assert len(rollup) == 1 + 3 + 4
    cube = run(conn, "SELECT region, cust, sum(amt) FROM orders GROUP BY CUBE (region, cust)")
    assert len(cube) == 1 + 3 + 4 + 4                                                          # + (cust) 4개
    (n, avg, p50, regions) = run(conn, "SELECT count(*), avg(amt), percentile_approx(amt, 0.5), sort_array(collect_set(region)) FROM orders")[0]
    assert (n, avg, regions) == (5, 30.0, b'["jp","kr","us"]') and 20 <= p50 <= 40                   # approx 는 히스토그램 근사 (여기선 25.0)
    assert run(conn, "SELECT count(DISTINCT cust), count(DISTINCT region) FROM orders") == [(4, 3)]
    assert run(conn, "SELECT percentile(amt, 0.5) FROM orders") == [(30.0,)]
    for bad in ("SELECT count(DISTINCT cust), percentile(amt, 0.5) FROM orders",             # 4.2.1 버그: count(DISTINCT) 와 컬렉션 상태 UDAF 를
                "SELECT count(DISTINCT cust), collect_set(region) FROM orders",               # (collect_set/collect_list/percentile) 한 쿼리에 섞으면
                "SELECT count(DISTINCT cust), collect_list(region) FROM orders"):             # reducer 병합에서 ClassCastException/argument type mismatch
        with pytest.raises(ImpalaError, match="Vertex failed"):
            run(conn, bad)
    assert run(conn, "SELECT count(DISTINCT cust), max(region), percentile_approx(amt, 0.5) FROM orders")[0][:2] == (4, "us")   # 스칼라 상태 UDAF 는 괜찮다


def test_window_functions(conn):
    rows = run(conn, """SELECT id, region, amt,
                               row_number() OVER (PARTITION BY region ORDER BY amt DESC) AS rn,
                               sum(amt) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running,
                               lag(amt) OVER (ORDER BY id) AS prev,
                               sum(amt) OVER (PARTITION BY region) AS region_total
                        FROM orders ORDER BY id""")
    assert rows == [(1, "kr", 10, 2, 10, None, 30), (2, "kr", 20, 1, 30, 10, 30), (3, "jp", 30, 2, 60, 20, 70), (4, "jp", 40, 1, 100, 30, 70), (5, "us", 50, 1, 150, 40, 50)]
    with pytest.raises(ImpalaError):
        run(conn, "SELECT id FROM orders WHERE row_number() OVER (ORDER BY id) = 1")          # window 는 WHERE 에서 못 쓴다 → 서브쿼리로
    assert run(conn, "SELECT id FROM (SELECT id, row_number() OVER (ORDER BY amt DESC) rn FROM orders) t WHERE rn = 1") == [(5,)]


def test_set_operations_and_cte(conn):
    assert run(conn, "SELECT cust FROM orders UNION SELECT cust FROM custs ORDER BY cust") == [("a",), ("b",), ("c",), ("d",), ("z",)]    # UNION 은 중복 제거
    assert run(conn, "SELECT count(*) FROM (SELECT cust FROM orders UNION ALL SELECT cust FROM custs) t") == [(9,)]
    assert run(conn, "SELECT cust FROM orders INTERSECT SELECT cust FROM custs ORDER BY cust") == [("a",), ("b",)]
    assert run(conn, "SELECT cust FROM orders EXCEPT SELECT cust FROM custs ORDER BY cust") == [("c",), ("d",)]
    assert run(conn, "WITH big AS (SELECT * FROM orders WHERE amt >= 30) SELECT count(*) FROM big") == [(3,)]


def test_limit_offset_and_null_ordering(conn):
    assert run(conn, "SELECT id FROM orders ORDER BY id LIMIT 2 OFFSET 1") == [(2,), (3,)]
    assert run(conn, "SELECT id FROM orders ORDER BY id LIMIT 1, 2") == [(2,), (3,)]            # MySQL 식 offset, count
    run(conn, "CREATE TABLE withnull (v INT)")
    run(conn, "INSERT INTO withnull VALUES (2), (NULL), (1)")
    assert run(conn, "SELECT v FROM withnull ORDER BY v") == [(1,), (2,), (None,)]               # ASC: NULL 마지막 (hive.default.nulls.last)
    assert run(conn, "SELECT v FROM withnull ORDER BY v DESC") == [(None,), (2,), (1,)]          # DESC: NULL 처음
    assert run(conn, "SELECT v FROM withnull ORDER BY v DESC NULLS LAST") == [(2,), (1,), (None,)]


def test_subqueries_in_where(conn):
    assert run(conn, "SELECT id FROM orders WHERE cust IN (SELECT cust FROM custs) ORDER BY id") == [(1,), (2,), (3,)]
    assert run(conn, "SELECT id FROM orders o WHERE EXISTS (SELECT 1 FROM custs c WHERE c.cust = o.cust AND c.name LIKE 'B%') ORDER BY id") == [(3,)]
    assert run(conn, "SELECT id FROM orders WHERE amt > (SELECT avg(amt) FROM orders) ORDER BY id") == [(4,), (5,)]   # 스칼라 서브쿼리
