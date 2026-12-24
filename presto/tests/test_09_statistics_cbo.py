"""09. 통계와 비용 기반 최적화 — 통계가 없으면 `?`, 있으면 숫자로 계획을 고른다.

Hive 테이블의 통계는 CTAS 직후 행 수뿐이고 ANALYZE(또는 쓰기 시 수집) 가 열 통계를 채운다.
EXPLAIN 의 Estimates, 조인 분산 방식(REPLICATED/PARTITIONED), 크로스 조인 제거, Iceberg/tpch 의 통계 출처를 확인한다.
"""

import re

import pytest

from conftest import connect, run, unique

pytestmark = pytest.mark.usefixtures("presto_conn")


@pytest.fixture(scope="module")
def schema(presto_conn):
    name = unique("cbo")
    run(presto_conn, f"CREATE SCHEMA hive.{name} WITH (location = 's3://learn-lake/{name}')")
    run(presto_conn, f"CREATE TABLE hive.{name}.orders AS SELECT * FROM tpch.tiny.orders")
    run(presto_conn, f"CREATE TABLE hive.{name}.customer AS SELECT * FROM tpch.tiny.customer")
    run(presto_conn, f"CREATE TABLE hive.{name}.nation AS SELECT * FROM tpch.tiny.nation")
    yield name
    for (t,) in run(presto_conn, f"SHOW TABLES FROM hive.{name}"):
        run(presto_conn, f"DROP TABLE hive.{name}.{t}")
    run(presto_conn, f"DROP SCHEMA hive.{name}")


def stats(conn, table):
    """SHOW STATS 를 {column: {stat: value}} 로. 요약 행은 키 None."""
    cur = conn.cursor()
    cur.execute(f"SHOW STATS FOR {table}")
    cols = [d[0] for d in cur.description]
    return {row[0]: dict(zip(cols[1:], row[1:])) for row in cur.fetchall()}


def explain(sql, **session):
    conn = connect(session_properties=session) if session else connect()
    (plan,) = run(conn, f"EXPLAIN {sql}")[0]
    return plan


def join_sql(schema):
    return (
        f"SELECT o.orderkey FROM hive.{schema}.orders o JOIN hive.{schema}.customer c "
        "ON o.custkey = c.custkey WHERE c.mktsegment = 'BUILDING'"
    )


def test_ctas_leaves_only_row_count_and_plan_estimates_are_unknown(presto_conn, schema):
    s = stats(presto_conn, f"hive.{schema}.orders")
    assert s[None]["row_count"] == 15000.0
    assert all(v is None for col, st in s.items() if col for v in st.values())

    plan = explain(join_sql(schema))
    scan_filter = next(l for l in plan.splitlines() if "ScanFilterProject" in l and "customer" in l)
    assert "mktsegment=[ [[\"BUILDING\"]] ]" in scan_filter
    assert "rows: ? (?)" in plan and "rows: 15,000" in plan


def test_analyze_fills_column_stats_and_estimates(presto_conn, schema):
    assert run(presto_conn, f"ANALYZE hive.{schema}.orders") == [[15000]]
    assert run(presto_conn, f"ANALYZE hive.{schema}.customer") == [[1500]]
    s = stats(presto_conn, f"hive.{schema}.orders")
    assert s["orderstatus"]["distinct_values_count"] == 3.0 and s["orderstatus"]["data_size"] == 15000.0
    assert s["orderstatus"]["low_value"] is None
    assert (s["orderkey"]["low_value"], s["orderkey"]["high_value"]) == ("1", "60000")
    assert s["custkey"]["distinct_values_count"] == pytest.approx(1000, rel=0.05)
    assert s["orderkey"]["nulls_fraction"] == 0.0
    c = stats(presto_conn, f"hive.{schema}.customer")
    assert c["mktsegment"]["distinct_values_count"] == 5.0

    plan = explain(join_sql(schema))
    assert "rows: ? (?)" not in plan
    estimates = re.findall(r"rows: ([\d,]+) \(", plan)
    assert "300" in estimates, estimates  # customer 1,500 / NDV 5
    assert "4,545" in estimates or any(4000 <= int(e.replace(",", "")) <= 5000 for e in estimates), estimates

    with pytest.raises(Exception, match="Only predicates that can be pushed down are supported"):
        run(presto_conn, f"SHOW STATS FOR (SELECT * FROM hive.{schema}.orders WHERE orderstatus = 'F')")


def test_join_distribution_follows_stats_and_session_properties(schema):
    sql = join_sql(schema)
    assert "Distribution: REPLICATED" in explain(sql)
    assert "Distribution: PARTITIONED" in explain(sql, join_distribution_type="PARTITIONED")
    assert "Distribution: REPLICATED" in explain(sql, join_distribution_type="BROADCAST")
    assert "Distribution: PARTITIONED" in explain(sql, join_max_broadcast_table_size="1kB")

    replicated = explain(sql).split("REPLICATE - COLUMNAR")[1]
    assert replicated.split("tableName=")[1].startswith("customer")  # 작은 쪽(customer 300행) 이 복제되는 build side


def test_cross_join_elimination_depends_on_reordering_strategy(presto_conn, schema):
    sql = (
        f"SELECT count(*) FROM hive.{schema}.nation n, hive.{schema}.orders o, hive.{schema}.customer c "
        "WHERE n.nationkey = c.nationkey AND c.custkey = o.custkey"
    )
    assert "CrossJoin" in explain(sql, join_reordering_strategy="NONE")
    assert "CrossJoin" not in explain(sql, join_reordering_strategy="ELIMINATE_CROSS_JOINS")
    assert "CrossJoin" not in explain(sql)
    assert run(presto_conn, sql) == [[15000]]


def test_collect_column_statistics_on_write(presto_conn, schema):
    conn = connect(session_properties={"hive.collect_column_statistics_on_write": "true"})
    assert run(conn, f"CREATE TABLE hive.{schema}.lineitem AS SELECT * FROM tpch.tiny.lineitem") == [[60175]]
    s = stats(presto_conn, f"hive.{schema}.lineitem")
    assert s["linenumber"]["distinct_values_count"] == 7.0 and s["suppkey"]["high_value"] == "100"
    cur = presto_conn.cursor()
    cur.execute(f'SELECT column_stats_accurate FROM hive.{schema}."lineitem$properties"')
    assert '"linenumber":"true"' in cur.fetchall()[0][0]


def test_iceberg_and_tpch_have_stats_without_analyze(presto_conn):
    name = unique("cbo")
    run(presto_conn, f"CREATE SCHEMA iceberg.{name} WITH (location = 's3://learn-lake/{name}')")
    try:
        run(presto_conn, f"CREATE TABLE iceberg.{name}.orders AS SELECT * FROM tpch.tiny.orders")
        s = stats(presto_conn, f"iceberg.{name}.orders")
        assert s[None]["row_count"] == 15000.0
        assert (s["orderkey"]["low_value"], s["orderkey"]["high_value"], s["orderkey"]["nulls_fraction"]) == ("1", "60000", 0.0)
        assert (s["orderstatus"]["low_value"], s["orderstatus"]["high_value"]) == ("F", "P")
        assert s["orderstatus"]["distinct_values_count"] is None

        run(presto_conn, f"ANALYZE iceberg.{name}.orders")
        s = stats(presto_conn, f"iceberg.{name}.orders")
        assert s["orderstatus"]["distinct_values_count"] == 3.0
        assert s["custkey"]["distinct_values_count"] == pytest.approx(1000, rel=0.05)
    finally:
        run(presto_conn, f"DROP TABLE iceberg.{name}.orders")
        run(presto_conn, f"DROP SCHEMA iceberg.{name}")

    t = stats(presto_conn, "tpch.tiny.orders")
    assert t[None]["row_count"] == 15000.0 and t["orderstatus"]["distinct_values_count"] == 3.0
    assert run(presto_conn, "SELECT catalog_name, property_name FROM system.metadata.analyze_properties") == [["hive", "partitions"]]
