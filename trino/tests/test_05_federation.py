"""notes/05-federation.md 의 증거. PostgreSQL 커넥터: 무엇이 원본 DB 로 내려가고(pushdown) 무엇이 Trino 에서 처리되는지를
EXPLAIN 과 cursor.stats["processedRows"](커넥터에서 Trino 로 들어온 행 수)로 본다."""
import psycopg
import pytest
import trino.exceptions

from conftest import PG_DSN_TEMPLATE, connect, run, unique


@pytest.fixture(scope="module")
def pg(env, trino_conn):
    """PostgreSQL 에 직접 스키마를 만들고 tpch 데이터를 Trino 로 복사해 넣는다. 끝나면 PostgreSQL 쪽에서 지운다."""
    schema = unique("pg")
    dsn = PG_DSN_TEMPLATE.format(password=env["LEARN_PG_PASSWORD"])
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"CREATE SCHEMA {schema}")
        c.execute(f"CREATE TABLE {schema}.odd_types (id int PRIMARY KEY, doc jsonb, uid uuid, loc point, tags text[])")
        c.execute(f"INSERT INTO {schema}.odd_types VALUES (1, '{{\"a\": 1}}', '6ba7b810-9dad-11d1-80b4-00c04fd430c8', '(1,2)', '{{x,y}}')")
    run(trino_conn, f"CREATE TABLE postgres.{schema}.nation AS SELECT * FROM tpch.tiny.nation")
    run(trino_conn, f"CREATE TABLE postgres.{schema}.customer AS SELECT * FROM tpch.tiny.customer")
    yield schema, dsn
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"DROP SCHEMA {schema} CASCADE")


def rows_in(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    out = cur.fetchall()
    return out, cur.stats["processedRows"]


def plan(conn, sql):
    return run(conn, "EXPLAIN " + sql)[0][0]


def test_write_through_trino_and_read_with_psycopg(pg, conn):
    schema, dsn = pg
    with psycopg.connect(dsn) as c:
        assert c.execute(f"SELECT count(*), max(name) FROM {schema}.nation").fetchone() == (25, "VIETNAM")
        # Trino 가 만든 테이블의 PostgreSQL 쪽 타입: varchar(25) 는 그대로, double 은 double precision
        cols = dict(c.execute("SELECT column_name, data_type FROM information_schema.columns "
                              f"WHERE table_schema = %s AND table_name = 'customer'", (schema,)).fetchall())
        assert cols["name"] == "character varying" and cols["acctbal"] == "double precision" and cols["custkey"] == "bigint"
    run(conn, f"INSERT INTO postgres.{schema}.nation VALUES (99, 'ATLANTIS', 0, 'made up')")
    assert run(conn, f"SELECT count(*) FROM postgres.{schema}.nation")[0][0] == 26
    run(conn, f"DELETE FROM postgres.{schema}.nation WHERE nationkey = 99")            # 조건이 통째로 내려가는 DELETE 는 된다
    run(conn, f"UPDATE postgres.{schema}.nation SET comment = 'x' WHERE nationkey = 0")
    assert run(conn, f"SELECT comment FROM postgres.{schema}.nation WHERE nationkey = 0")[0][0] == "x"


def test_unsupported_types_are_hidden_and_others_mapped(pg, conn):
    schema, _ = pg
    cols = {r[0]: r[1] for r in run(conn, f"SHOW COLUMNS FROM postgres.{schema}.odd_types")}
    assert "tags" not in cols                                                             # text[]: 기본 array-mapping=DISABLED 라 숨겨진다
    assert cols == {"id": "integer", "doc": "json", "uid": "uuid", "loc": "Geometry"}     # point 는 Geometry 로 매핑된다
    assert run(conn, f"SELECT json_extract_scalar(doc, '$.a'), ST_AsText(loc) FROM postgres.{schema}.odd_types")[0] == ["1", "POINT (1 2)"]
    # 커넥터가 못 다루는 건 query 테이블 함수로 PostgreSQL SQL 을 그대로 보낸다 (결과 타입은 다시 매핑)
    rows = run(conn, f"SELECT * FROM TABLE(postgres.system.query(query => 'SELECT id, tags[2] AS t FROM {schema}.odd_types'))")
    assert rows == [[1, "y"]]


def test_predicate_pushdown_depends_on_type(pg, conn):
    schema, _ = pg
    out, read = rows_in(conn, f"SELECT name FROM postgres.{schema}.customer WHERE custkey < 10")
    assert len(out) == 9 and read == 9                                                    # 숫자 범위: PostgreSQL 이 걸러서 9행만 왔다
    assert "ScanFilter" not in plan(conn, f"SELECT name FROM postgres.{schema}.customer WHERE custkey < 10")
    out, read = rows_in(conn, f"SELECT name FROM postgres.{schema}.customer WHERE name LIKE 'Customer#00000000%'")
    assert len(out) == 9 and read == 9                                                    # LIKE 도 내려간다
    out, read = rows_in(conn, f"SELECT name FROM postgres.{schema}.customer WHERE name < 'Customer#000000010'")
    assert len(out) == 9 and read == 1500                                                 # varchar 범위 비교는 collation 이 달라 안 내려간다
    assert "ScanFilter" in plan(conn, f"SELECT name FROM postgres.{schema}.customer WHERE name < 'Customer#000000010'")
    out, read = rows_in(conn, f"SELECT name FROM postgres.{schema}.customer WHERE name = 'Customer#000000010'")
    assert len(out) == 1 and read == 1                                                    # 등호는 내려간다
    out, read = rows_in(conn, f"SELECT name FROM postgres.{schema}.customer WHERE length(name) > 100")
    assert out == [] and read == 1500                                                     # 함수는 Trino 가 계산한다


def test_aggregation_limit_and_topn_pushdown(pg, conn):
    schema, _ = pg
    out, read = rows_in(conn, f"SELECT nationkey, count(*), sum(acctbal) FROM postgres.{schema}.customer GROUP BY nationkey")
    assert len(out) == 25 and read == 25                                                  # 집계가 통째로 PostgreSQL 에서 돌았다
    p = plan(conn, f"SELECT nationkey, count(*) FROM postgres.{schema}.customer GROUP BY nationkey")
    assert "Aggregate" not in p and 'TableScan[table = postgres:Query[SELECT "nationkey", count(*)' in p   # 스캔 자체가 집계 SQL 이다
    out, read = rows_in(conn, f"SELECT mktsegment, count(*) FROM postgres.{schema}.customer GROUP BY mktsegment")
    assert len(out) == 5 and read == 1500                                                 # varchar 로 GROUP BY 는 안 내려간다 (collation)
    out, read = rows_in(conn, f"SELECT nationkey, min(name) FROM postgres.{schema}.customer GROUP BY nationkey")
    assert read == 1500                                                                   # varchar 의 min/max 도 마찬가지
    out, read = rows_in(conn, f"SELECT count(*), count(DISTINCT nationkey) FROM postgres.{schema}.customer")
    assert out == [[1500, 25]] and read == 1
    out, read = rows_in(conn, f"SELECT name FROM postgres.{schema}.customer LIMIT 7")
    assert len(out) == 7 and read == 7
    out, read = rows_in(conn, f"SELECT name FROM postgres.{schema}.customer ORDER BY acctbal DESC LIMIT 3")
    assert len(out) == 3 and read == 3                                                    # TopN 도 내려간다 (topn_pushdown_enabled)
    out, read = rows_in(conn, f"SELECT approx_distinct(mktsegment) FROM postgres.{schema}.customer")
    assert read == 1500                                                                   # PostgreSQL 에 없는 집계는 못 내린다
    c2 = connect(session_properties={"postgres.aggregation_pushdown_enabled": "false"})
    out, read = rows_in(c2, f"SELECT nationkey, count(*) FROM postgres.{schema}.customer GROUP BY nationkey")
    assert read == 1500                                                                   # 끄면 1500행을 다 가져와 Trino 가 센다


def test_join_pushdown_within_one_catalog_only(pg, conn):
    schema, _ = pg
    sql = (f"SELECT c.name, n.name FROM postgres.{schema}.customer c JOIN postgres.{schema}.nation n ON c.nationkey = n.nationkey "
           f"WHERE c.custkey < 10")
    out, read = rows_in(conn, sql)
    assert len(out) == 9 and read >= 9 + 25                                               # AUTOMATIC: 통계가 없어 조인은 Trino 가 했다 (양쪽을 다 읽음)
    assert "InnerJoin" in plan(conn, sql)
    eager = connect(session_properties={"postgres.join_pushdown_strategy": "EAGER"})
    out, read = rows_in(eager, sql)
    assert len(out) == 9 and read == 9                                                    # EAGER: 조인까지 PostgreSQL 이 하고 9행만 왔다
    assert "InnerJoin" not in plan(eager, sql)
    # 카탈로그를 넘는 조인은 당연히 못 내린다: 각 쪽을 읽어 Trino 가 조인한다
    cross = (f"SELECT c.name, n.name FROM postgres.{schema}.customer c JOIN tpch.tiny.nation n ON c.nationkey = n.nationkey "
             f"WHERE c.custkey < 10")
    out, read = rows_in(eager, cross)
    assert len(out) == 9 and read >= 9 + 25 and "InnerJoin" in plan(eager, cross)
