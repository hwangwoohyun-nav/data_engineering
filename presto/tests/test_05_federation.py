"""notes/05-federation.md 의 증거. PostgreSQL 커넥터로 타입 매핑, pushdown(PostgreSQL 로그로 확인), 교차 카탈로그 조인, 쓰기 범위를 본다."""
import subprocess
import time

import psycopg
import pytest
from prestodb.exceptions import PrestoUserError

from conftest import PG_DSN_TEMPLATE, run, unique


@pytest.fixture(scope="module")
def pg(env):
    conn = psycopg.connect(PG_DSN_TEMPLATE.format(password=env["LEARN_PG_PASSWORD"]), autocommit=True)
    conn.execute("ALTER SYSTEM SET log_statement = 'all'")                    # Presto 가 보내는 SQL 을 docker 로그로 본다
    conn.execute("SELECT pg_reload_conf()")
    yield conn
    conn.execute("ALTER SYSTEM RESET log_statement")
    conn.execute("SELECT pg_reload_conf()")
    conn.close()


@pytest.fixture(scope="module")
def schema(pg):
    s = unique("pg")
    pg.execute(f"CREATE SCHEMA {s}")
    pg.execute(f"""CREATE TABLE {s}.c (id serial PRIMARY KEY, name text NOT NULL, country varchar(2), balance numeric(10,2),
                   signed_up timestamptz, created date, tags text[], meta jsonb, uid uuid, active boolean, score real, big bigint, ts timestamp, t time, price money)""")
    pg.execute(f"""INSERT INTO {s}.c (name, country, balance, signed_up, created, tags, meta, uid, active, score, big, ts, t, price) VALUES
                   ('alice', 'KR', 10.50, '2024-01-01 09:00:00+09', '2024-01-01', '{{a,b}}', '{{"k": 1}}', '12151fd2-7586-11e9-8f9e-2a86e4085a59', true, 1.5, 123456789012, '2024-01-01 09:00:00', '09:00:00', 12.34)""")
    for i in range(2, 50):
        pg.execute(f"INSERT INTO {s}.c (name, country, balance) VALUES ('user{i}', '{'KR' if i % 2 else 'US'}', {i})")
    yield s
    pg.execute(f"DROP SCHEMA {s} CASCADE")


def sent_to_pg(query_id):
    """PostgreSQL 로그에서 Presto 쿼리 id 주석(/* user : id */)이 붙은 문장을 찾는다."""
    time.sleep(0.3)
    out = subprocess.run(["docker", "logs", "--since", "60s", "learn-presto-postgres"], capture_output=True, text=True).stderr
    return [line.split(": ", 2)[2].split("/*")[0].strip() for line in out.splitlines() if query_id in line and "LOG:" in line]


def test_type_mapping_and_unsupported_columns_are_hidden(conn, schema):
    cols = {r[0]: r[1] for r in run(conn, f"DESCRIBE postgres.{schema}.c")}
    assert cols == {"id": "integer", "name": "varchar", "country": "varchar(2)", "balance": "decimal(10,2)", "signed_up": "timestamp",
                    "created": "date", "meta": "json", "uid": "uuid", "active": "boolean", "score": "real", "big": "bigint",
                    "ts": "timestamp", "t": "time", "price": "double"}                 # text[] 열은 아예 없다
    row = run(conn, f"SELECT name, balance, signed_up, meta, uid, price FROM postgres.{schema}.c WHERE id = 1")[0]
    assert row == ["alice", "10.50", "2024-01-01 00:00:00.000", '{"k":1}', "12151fd2-7586-11e9-8f9e-2a86e4085a59", 12.34]   # timestamptz 는 UTC 로


def test_which_predicates_are_pushed_down(conn, schema):
    t = f"postgres.{schema}.c"
    cases = {
        f"SELECT name FROM {t} WHERE country = 'KR'": (25, 'WHERE ("country" = $1)'),
        f"SELECT name FROM {t} WHERE id IN (1, 2, 3)": (3, '"id" IN ($1,$2,$3)'),
        f"SELECT name FROM {t} WHERE id BETWEEN 2 AND 4": (3, '"id" >= $1 AND "id" <= $2'),
        f"SELECT name FROM {t} WHERE country IS NULL": (0, '"country" IS NULL'),
        f"SELECT name FROM {t} WHERE name LIKE 'user1%'": (10, None),                   # LIKE 는 Presto 가 거른다
        f"SELECT name FROM {t} WHERE lower(country) = 'kr'": (25, None),                # 함수도
        f"SELECT name FROM {t} WHERE balance > 40": (9, None),                          # decimal 비교도
        f"SELECT name FROM {t} WHERE country = 'KR' OR balance > 40": (29, None),       # OR 도
        f"SELECT name FROM {t} LIMIT 5": (5, None),                                     # LIMIT 도
        f"SELECT country, count(*) FROM {t} GROUP BY country": (2, None),               # 집계도
    }
    for sql, (n, pushed) in cases.items():
        cur = conn.cursor()
        cur.execute(sql)
        assert len(cur.fetchall()) == n, sql
        sent = sent_to_pg(cur.stats["queryId"])
        assert len(sent) == 1, (sql, sent)
        if pushed:
            assert pushed in sent[0], (sql, sent[0])
        else:
            assert "WHERE" not in sent[0] and "LIMIT" not in sent[0] and "GROUP" not in sent[0], (sql, sent[0])
    assert sent_to_pg(cur.stats["queryId"])[0].startswith('SELECT "country" FROM')             # 열은 필요한 것만 (projection pushdown)


def test_join_across_catalogs(conn, schema):
    rows = run(conn, f"SELECT c.name, n.name FROM postgres.{schema}.c c JOIN tpch.tiny.nation n ON c.id = n.nationkey WHERE n.regionkey = 1 ORDER BY 2")
    assert [r[1] for r in rows] == ["ARGENTINA", "BRAZIL", "CANADA", "PERU", "UNITED STATES"]


def test_writes_are_limited(conn, pg, schema):
    with pytest.raises(PrestoUserError, match="Unsupported column type: json"):            # 못 쓰는 열이 하나라도 있으면 INSERT 불가
        run(conn, f"INSERT INTO postgres.{schema}.c (name, country) VALUES ('carol', 'DE')")
    assert run(conn, f"CREATE TABLE postgres.{schema}.t2 AS SELECT name, balance FROM postgres.{schema}.c WHERE id <= 2") == [[2]]
    assert run(conn, f"INSERT INTO postgres.{schema}.t2 VALUES ('carol', DECIMAL '1.00')") == [[1]]
    assert pg.execute(f"SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = '{schema}' AND table_name = 't2' ORDER BY 1").fetchall() == \
        [("balance", "numeric"), ("name", "character varying")]
    with pytest.raises(PrestoUserError, match="does not support deletes"):
        run(conn, f"DELETE FROM postgres.{schema}.t2 WHERE name = 'carol'")
    with pytest.raises(PrestoUserError, match="does not support update"):
        run(conn, f"UPDATE postgres.{schema}.t2 SET name = 'x'")
    with pytest.raises(PrestoUserError, match="Unsupported column type: array"):
        run(conn, f"CREATE TABLE postgres.{schema}.t4 (a array(integer))")
    assert run(conn, f"ALTER TABLE postgres.{schema}.t2 ADD COLUMN extra varchar") == [[True]]
    assert run(conn, f"DROP TABLE postgres.{schema}.t2") == [[True]]                       # allow-drop-table=true 가 있어야 한다
    with pytest.raises(PrestoUserError, match="does not support dropping schemas"):
        run(conn, f"DROP SCHEMA postgres.{schema}")
