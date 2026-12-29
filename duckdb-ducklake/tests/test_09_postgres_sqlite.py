"""notes/09-postgres-sqlite.md 의 증거. ATTACH (TYPE postgres) 와 2.0 의 원격 pushdown(집계/조인까지 SQL 로 보냄), 끄면 바이너리 COPY 스캔 + 로컬 처리, 쓰기/트랜잭션, 타입 매핑, SQLite ATTACH."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import duckdb
import psycopg
import pytest

from conftest import one, operators, profile, q


@pytest.fixture(scope="module")
def pg_big(pg_dsn):
    with psycopg.connect(pg_dsn, autocommit=True) as pc:
        pc.execute("drop table if exists big; create table big as select g as id, g % 100 as k, md5(g::text) as s from generate_series(1, 1000000) g")
        pc.execute("drop table if exists types; create table types(a numeric(10,2), b jsonb, c text[], d timestamptz, e uuid, f int2, g money, h interval, i bytea, j inet, k numeric)")
    yield pg_dsn
    with psycopg.connect(pg_dsn, autocommit=True) as pc:
        pc.execute("drop table if exists big, types, from_duck")


@pytest.fixture
def pg(con, pg_big):
    con.execute(f"attach '{pg_big}' as pg (type postgres)")
    return con


def plan_nodes(prof) -> list[tuple]:
    return [(n["type"], n.get("intermediate_rows"), {k: v for k, v in n.get("extra_info", {}).items() if k != "Estimated Cardinality"})
            for n in operators(prof) if n["type"] not in ("RESULT_COLLECTOR", "EXPLAIN_ANALYZE")]


def test_attach_exposes_catalog(pg):
    assert q(pg, "select type, readonly from duckdb_databases() where database_name = 'pg'") == [("postgres", False)]
    assert q(pg, "select column_name, column_type from (describe pg.public.big)") == [("id", "INTEGER"), ("k", "INTEGER"), ("s", "VARCHAR")]
    assert one(pg, "select count(*) from duckdb_tables() where database_name = 'pg' and schema_name = 'information_schema'") > 10     # pg 의 시스템 뷰까지 보인다
    assert one(pg, "select count(*) from pg.public.big") == 1_000_000


def test_remote_pushdown_sends_whole_query_as_sql(pg):
    """2.0 postgres 확장(pg_enable_remote_pushdown=true 기본): 필터·프로젝션만이 아니라 집계/ORDER BY LIMIT/같은 DB 안 조인까지 SQL 하나로 PostgreSQL 에 보낸다. DuckDB 엔 결과 행만 온다."""
    assert one(pg, "select current_setting('pg_enable_remote_pushdown')") is True
    for sql, remote in [
        ("select count(*) from pg.public.big where id < 10", 'SELECT count(*) AS "count_star()" FROM "public"."big" WHERE ("id" < 10)'),
        ("select k, count(*) from pg.public.big group by k", 'SELECT "k", count(*) AS "count_star()" FROM "public"."big" GROUP BY "k"'),
        ("select id from pg.public.big order by id limit 3", 'SELECT "id" FROM "public"."big" ORDER BY "id" ASC NULLS LAST LIMIT 3'),
        ("select count(*) from pg.public.big b join pg.public.big b2 on b.id = b2.id where b.id < 100",
         'SELECT count(*) AS "count_star()" FROM ("public"."big" AS "b" INNER JOIN "public"."big" AS "b2" ON ("b"."id" = "b2"."id")) WHERE ("b"."id" < 100)'),
    ]:
        nodes = plan_nodes(profile(pg, sql))
        assert len(nodes) == 1 and nodes[0][0] == "TABLE_SCAN" and nodes[0][2]["SQL"] == remote, sql
    assert "Postgres Query" in pg.execute("explain select count(*) from pg.public.big where id < 10").fetchone()[1]
    # 로컬 테이블과의 조인은 pg 쪽을 통째로 스캔(100 만 행) 해 DuckDB 에서 조인한다. 통계가 없어(Estimated Cardinality 0) 조인 순서는 믿을 수 없다.
    pg.execute("create table local_k as select range as k from range(5)")
    nodes = plan_nodes(profile(pg, "select count(*) from pg.public.big b join local_k l using (k)"))
    types = [n[0] for n in nodes]
    assert types == ["UNGROUPED_AGGREGATE", "HASH_JOIN", "TABLE_SCAN", "TABLE_SCAN"]
    big_scan, = [n for n in nodes if n[2].get("Table") == "big"]
    assert big_scan[1] == 1_000_000 and "SQL" not in big_scan[2] and big_scan[2]["Projections"] == "k"
    raw = [n for n in operators(profile(pg, "select count(*) from pg.public.big b join local_k l using (k)")) if n.get("extra_info", {}).get("Table") == "big"][0]
    assert raw["extra_info"]["Estimated Cardinality"] == "0"


def test_without_remote_pushdown_binary_copy_scan(pg_big, capfd):
    """pg_enable_remote_pushdown=false (ATTACH 전에): 필터/프로젝션만 내려가고 집계는 로컬. 데이터는 COPY ... TO STDOUT (FORMAT binary) 로 받는다 (pg_debug_show_queries)."""
    con = duckdb.connect()
    con.execute("set pg_enable_remote_pushdown = false")
    con.execute(f"attach '{pg_big}' as pg (type postgres)")
    nodes = plan_nodes(profile(con, "select k, count(*) from pg.public.big where id < 500000 group by k"))
    types = [n[0] for n in nodes]
    assert "TABLE_SCAN" in types and any("GROUP_BY" in t for t in types), types
    scan = [n for n in nodes if n[0] == "TABLE_SCAN"][0]
    assert "SQL" not in scan[2] and scan[1] == 499_999                              # 필터는 원격에서 걸러져 49.9 만 행만 온다
    con.execute("set pg_debug_show_queries = true")
    assert one(con, "select max(id) from pg.public.big where id < 1000") == 999
    con.execute("set pg_debug_show_queries = false")
    captured = capfd.readouterr()
    out = captured.out + captured.err
    assert "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ" in out and 'TO STDOUT (FORMAT "binary")' in out
    assert q(con, "select name, value from duckdb_settings() where name in ('pg_pages_per_task', 'pg_connection_limit', 'pg_query_mode')") == [
        ("pg_connection_limit", "32"), ("pg_pages_per_task", "1000"), ("pg_query_mode", "AUTO")]


def test_postgres_query_and_writes_and_transactions(pg, pg_big):
    """postgres_query 로 원문 SQL 실행. CREATE/INSERT/UPDATE/DELETE 는 PostgreSQL 에 그대로 반영되고 DuckDB 트랜잭션이 pg 트랜잭션으로 이어진다."""
    assert q(pg, "select * from postgres_query('pg', 'select count(*) as n, max(id) from big where id < 100')") == [(99, 99)]
    pg.execute("create or replace table pg.public.from_duck as select range as i, 'x' || range as s from range(1000)")
    with psycopg.connect(pg_big) as pc:
        assert pc.execute("select count(*), pg_typeof(i)::text, pg_typeof(s)::text from from_duck group by 2, 3").fetchall() == [(1000, "bigint", "character varying")]
    pg.execute("begin")
    pg.execute("insert into pg.public.from_duck values (-1, 'tx')")
    with psycopg.connect(pg_big) as pc:
        assert pc.execute("select count(*) from from_duck where i = -1").fetchone() == (0,)      # 커밋 전엔 pg 의 다른 세션에 안 보인다
    pg.execute("commit")
    with psycopg.connect(pg_big) as pc:
        assert pc.execute("select count(*) from from_duck where i = -1").fetchone() == (1,)
    pg.execute("update pg.public.from_duck set s = 'u' where i = 1")
    pg.execute("delete from pg.public.from_duck where i = 2")
    assert q(pg, "select s from pg.public.from_duck where i = 1") == [("u",)] and one(pg, "select count(*) from pg.public.from_duck") == 1000
    pg.execute("begin"); pg.execute("delete from pg.public.from_duck"); pg.execute("rollback")
    assert one(pg, "select count(*) from pg.public.from_duck") == 1000


def test_type_mapping(pg):
    types = dict(q(pg, "select column_name, column_type from (describe pg.public.types)"))
    assert types == {"a": "DECIMAL(10,2)", "b": "VARCHAR", "c": "VARCHAR[]", "d": "TIMESTAMP WITH TIME ZONE", "e": "UUID", "f": "SMALLINT",
                     "g": "VARCHAR", "h": "INTERVAL", "i": "BLOB", "j": "VARCHAR", "k": "DOUBLE"}      # jsonb/money/inet 은 VARCHAR, 정밀도 없는 numeric 은 DOUBLE


def test_sqlite_attach(con, tmp_path: Path):
    """SQLite 는 열 타입이 느슨하다. 선언 없는 열은 BLOB 으로 읽고(값은 bytes), sqlite_all_varchar=true 면 전부 문자열. 필터는 Sqlite Scan 에 내려간다. 쓰기도 된다."""
    p = tmp_path / "a.sqlite"
    s = sqlite3.connect(p)
    s.execute("create table t(id integer, v)")
    s.executemany("insert into t values (?, ?)", [(1, "a"), (2, 3), (3, 4.5), (4, None)])
    s.commit(); s.close()
    con.execute(f"attach '{p}' as sq (type sqlite)")
    assert q(con, "select column_name, column_type from (describe sq.t)") == [("id", "BIGINT"), ("v", "BLOB")]
    assert q(con, "select * from sq.t") == [(1, b"a"), (2, b"3"), (3, b"4.5"), (4, None)]
    plan = con.execute("explain select count(*) from sq.t where id < 3").fetchone()[1]
    assert "Sqlite Scan" in plan and "Filters: id < 3" in plan
    con.execute("set sqlite_all_varchar = true")
    con.execute("detach sq"); con.execute(f"attach '{p}' as sq (type sqlite)")
    assert q(con, "select * from sq.t") == [("1", "a"), ("2", "3"), ("3", "4.5"), ("4", None)]
    con.execute("create table sq.u as select 1 as x")
    assert sqlite3.connect(p).execute("select * from u").fetchall() == [(1,)]
