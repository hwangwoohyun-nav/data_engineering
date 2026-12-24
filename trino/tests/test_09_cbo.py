"""notes/09-cbo.md 의 증거. 통계가 있어야 비용 기반 최적화(조인 분배·순서)가 돈다. 통계를 지우고/모으며 EXPLAIN 이 어떻게 바뀌는지 본다."""
import json
import re

import psycopg
import pytest

from conftest import PG_DSN_TEMPLATE, connect, run, unique


@pytest.fixture(scope="module")
def schema(trino_conn):
    name = unique("cbo")
    run(trino_conn, f"CREATE SCHEMA hive.{name} WITH (location = 's3://learn-lake/{name}/')")
    run(trino_conn, f"CREATE TABLE hive.{name}.orders AS SELECT orderkey, custkey, totalprice FROM tpch.sf1.orders")
    run(trino_conn, f"CREATE TABLE hive.{name}.customer AS SELECT custkey, name, nationkey FROM tpch.sf1.customer")
    run(trino_conn, f"CREATE TABLE hive.{name}.nation AS SELECT nationkey, name FROM tpch.sf1.nation")
    yield name
    run(trino_conn, f"DROP SCHEMA hive.{name} CASCADE")


def drop_stats(conn, schema):
    for t in ("orders", "customer", "nation"):
        run(conn, f"CALL hive.system.drop_stats(schema_name => '{schema}', table_name => '{t}')")


def analyze(conn, schema):
    for t in ("orders", "customer", "nation"):
        run(conn, f"ANALYZE hive.{schema}.{t}")


def join_sql(schema):
    # 일부러 작은 테이블부터 나열: 순서 최적화가 없으면 이 순서대로 조인한다
    return (f"SELECT count(*) FROM hive.{schema}.nation n JOIN hive.{schema}.customer c ON c.nationkey = n.nationkey "
            f"JOIN hive.{schema}.orders o ON o.custkey = c.custkey WHERE n.name = 'JAPAN'")


def joins(plan):
    return re.findall(r"InnerJoin\[criteria = \((\w+) = (\w+)\), distribution = (\w+)\]", plan)


def top_join(conn, sql):
    """EXPLAIN (FORMAT JSON) 에서 최상위 조인의 (분배, probe 테이블, build 테이블). RemoteSource 는 fragment 를 따라간다."""
    frags = json.loads(run(conn, "EXPLAIN (FORMAT JSON) " + sql)[0][0])

    def resolve(node):
        if node["name"] == "RemoteSource":
            return frags[node["descriptor"]["sourceFragmentIds"].strip("[]").split(",")[0]]
        return node

    def first_table(node):
        node = resolve(node)
        if "table" in node.get("descriptor", {}):
            return node["descriptor"]["table"].split(":")[-1]
        return next((t for t in (first_table(c) for c in node.get("children", [])) if t), None)

    def find_join(node):
        node = resolve(node)
        if node["name"] == "InnerJoin":
            return node
        return next((j for j in (find_join(c) for c in node.get("children", [])) if j), None)

    j = find_join(frags["0"])
    return j["descriptor"]["distribution"], first_table(j["children"][0]), first_table(j["children"][1])


def test_stats_are_collected_on_write_and_can_be_dropped_and_analyzed(schema, conn):
    rows = {r[0]: r for r in run(conn, f"SHOW STATS FOR hive.{schema}.orders")}
    assert rows[None][4] == 1_500_000.0 and rows["custkey"][2] > 90_000 and rows["custkey"][5:] == ["1", "149999"]   # 쓰기 때 모은 통계
    drop_stats(conn, schema)
    rows = {r[0]: r for r in run(conn, f"SHOW STATS FOR hive.{schema}.orders")}
    assert rows[None][4] is None and rows["custkey"][2] is None                                  # 통계 없음
    plan = run(conn, "EXPLAIN " + join_sql(schema))[0][0]
    assert "rows: ? (?)" in plan                                                                  # 추정 불가
    run(conn, f"ANALYZE hive.{schema}.orders WITH (columns = ARRAY['custkey'])")
    rows = {r[0]: r for r in run(conn, f"SHOW STATS FOR hive.{schema}.orders")}
    assert rows[None][4] == 1_500_000.0 and rows["custkey"][2] > 90_000 and rows["totalprice"][2] is None   # 고른 열만
    analyze(conn, schema)
    assert "rows: ? (?)" not in run(conn, "EXPLAIN " + join_sql(schema))[0][0]


def test_join_distribution_and_order_depend_on_stats(schema, conn):
    sql = join_sql(schema)
    analyze(conn, schema)
    assert top_join(conn, sql) == ("REPLICATED", "orders", "customer")                           # 큰 orders 가 probe, 작은 쪽은 broadcast(SQL 순서와 다르다)
    assert {j[2] for j in joins(run(conn, "EXPLAIN " + sql)[0][0])} == {"REPLICATED"}
    drop_stats(conn, schema)
    assert top_join(conn, sql) == ("PARTITIONED", "nation", "orders")                            # 모르면 해시 분배 + SQL 에 쓴 순서(orders 가 build!)
    # 세션 속성으로 강제
    forced = connect(session_properties={"join_distribution_type": "BROADCAST"})
    assert top_join(forced, sql) == ("REPLICATED", "nation", "orders")                           # 1.5M 행을 broadcast 한다
    analyze(conn, schema)
    none = connect(session_properties={"join_reordering_strategy": "NONE"})
    assert top_join(none, sql) == ("REPLICATED", "orders", "customer")                           # NONE 은 조인 "순서" 만 고정, probe/build 뒤집기는 통계로 한다
    assert top_join(connect(session_properties={"join_reordering_strategy": "NONE"}), join_sql(schema)
                    .replace("WHERE", "WHERE 1=1 AND")) == ("REPLICATED", "orders", "customer")
    part = connect(session_properties={"join_distribution_type": "PARTITIONED"})
    assert top_join(part, sql)[0] == "PARTITIONED"


def scan_stats(text, table):
    m = re.search(rf"table = hive:\w+:{table}.*?Input: ([\d,]+) rows \([^)]*\)(?:, Filtered: ([\d.]+)%)?", text, re.S)
    return int(m.group(1).replace(",", "")), float(m.group(2) or 0)


def test_dynamic_filtering_prunes_probe_side(schema, conn):
    analyze(conn, schema)
    sql = f"SELECT count(*) FROM hive.{schema}.customer c JOIN hive.{schema}.nation n ON c.nationkey = n.nationkey WHERE n.name = 'JAPAN'"
    text = run(conn, "EXPLAIN ANALYZE " + sql)[0][0]
    assert re.search(r"ScanFilter\[table = hive:\w+:customer, dynamicFilters = \{nationkey\w* = #df_", text)   # build(nation) 값으로 customer 스캔을 거른다
    rows, filtered = scan_stats(text, "customer")
    assert rows == 150_000 and filtered in (0.0, 96.03)                                           # 기본은 안 기다린다: 필터가 늦으면 0%, 제때 오면 96%
    wait = connect(session_properties={"hive.dynamic_filtering_wait_timeout": "10s"})
    for _ in range(3):
        assert scan_stats(run(wait, "EXPLAIN ANALYZE " + sql)[0][0], "customer") == (150_000, 96.03)   # 기다리면 항상 스캔 단계에서 거른다
    off = connect(session_properties={"enable_dynamic_filtering": "false"})
    text_off = run(off, "EXPLAIN ANALYZE " + sql)[0][0]
    assert "dynamicFilters" not in text_off and scan_stats(text_off, "customer") == (150_000, 0.0)


def test_postgres_statistics_enable_join_pushdown(env, conn):
    """05장에서 AUTOMATIC 조인 pushdown 이 안 된 이유는 통계였다. PostgreSQL 쪽 ANALYZE 뒤엔 된다."""
    schema = unique("pgs")
    dsn = PG_DSN_TEMPLATE.format(password=env["LEARN_PG_PASSWORD"])
    run(conn, f"CREATE SCHEMA postgres.{schema}")
    try:
        run(conn, f"CREATE TABLE postgres.{schema}.customer AS SELECT custkey, name, nationkey FROM tpch.tiny.customer")
        run(conn, f"CREATE TABLE postgres.{schema}.nation AS SELECT nationkey, name FROM tpch.tiny.nation")
        sql = f"SELECT c.name FROM postgres.{schema}.customer c JOIN postgres.{schema}.nation n ON c.nationkey = n.nationkey WHERE n.name = 'JAPAN'"
        assert run(conn, f"SHOW STATS FOR postgres.{schema}.customer")[-1][4] is None                # pg_stats 가 아직 없다
        assert "InnerJoin" in run(conn, "EXPLAIN " + sql)[0][0]
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f"ANALYZE {schema}.customer")
            c.execute(f"ANALYZE {schema}.nation")
        run(conn, f"CALL postgres.system.flush_metadata_cache()")
        assert run(conn, f"SHOW STATS FOR postgres.{schema}.customer")[-1][4] == 1500.0             # Trino 가 pg_stats 를 읽는다
        assert "InnerJoin" not in run(conn, "EXPLAIN " + sql)[0][0]                                 # AUTOMATIC 이 조인을 내려보냈다
    finally:
        run(conn, f"DROP SCHEMA postgres.{schema} CASCADE")
