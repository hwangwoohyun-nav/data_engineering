"""notes/07-tables-metadata.md 의 증거. (fakesnow 서버 + 진짜 커넥터, 두 번째 연결로 세션 범위를 본다)"""
import pytest
import snowflake.connector
from snowflake.connector.errors import ProgrammingError


def tables(cur):
    return {name: kind for name, kind in cur.execute(
        "select table_name, table_type from information_schema.tables where table_schema = 'PUBLIC'").fetchall()}


def test_three_table_kinds_and_session_scope_of_temporary(server_cur, fakesnow_server):
    server_cur.execute("create table perm (a int)")
    server_cur.execute("create transient table tr (a int)")
    server_cur.execute("create temporary table tmp (a int)")
    t = tables(server_cur)
    assert t["PERM"] == "BASE TABLE" and t["TR"] == "BASE TABLE" and t["TMP"] == "LOCAL TEMPORARY"
    other = snowflake.connector.connect(**fakesnow_server, database="LEARN_07", schema="PUBLIC")
    try:
        assert other.cursor().execute("select count(*) from perm").fetchone() == (0,)
        assert other.cursor().execute("select count(*) from tr").fetchone() == (0,)
        with pytest.raises(ProgrammingError, match="does not exist"):              # temporary 는 만든 세션에서만 보인다
            other.cursor().execute("select count(*) from tmp")
    finally:
        other.close()


def test_create_variants(server_cur):
    with pytest.raises(ProgrammingError, match="already exists"):
        server_cur.execute("create table perm (a int)")
    server_cur.execute("create table if not exists perm (a int, extra int)")      # 조용히 성공하지만...
    assert [r[0] for r in server_cur.execute("describe table perm").fetchall()] == ["A"]   # ...열은 그대로다
    server_cur.execute("insert into perm values (1)")
    server_cur.execute("create or replace table perm (a int, b int)")               # REPLACE 는 데이터까지 버린다
    assert server_cur.execute("select count(*) from perm").fetchone() == (0,)
    server_cur.execute("insert into perm values (1, 2)")
    server_cur.execute("create table ctas as select a, b * 2 as b2 from perm")      # CTAS: 열 이름/타입은 SELECT 에서
    assert server_cur.execute("select * from ctas").fetchall() == [(1, 4)]
    assert [r[0] for r in server_cur.execute("describe table ctas").fetchall()] == ["A", "B2"]
    server_cur.execute("create table lk like perm")                                 # LIKE: 구조만
    assert server_cur.execute("select count(*) from lk").fetchone() == (0,)


def test_clone_copies_data_then_diverges(server_cur):
    server_cur.execute("create table cl clone perm")
    assert server_cur.execute("select * from cl").fetchall() == [(1, 2)]
    server_cur.execute("insert into cl values (9, 9)")
    server_cur.execute("update perm set b = 0")
    assert server_cur.execute("select count(*) from perm").fetchone() == (1,)
    assert server_cur.execute("select * from cl order by a").fetchall() == [(1, 2), (9, 9)]   # 서로 영향 없음


def test_alter_table_columns_and_rename(server_cur):
    server_cur.execute("alter table perm add column c varchar default 'x'")
    assert server_cur.execute("select * from perm").fetchall() == [(1, 0, "x")]     # 기존 행도 default 로 채워진다
    server_cur.execute("alter table perm rename column c to d")
    server_cur.execute("alter table perm drop column d")
    server_cur.execute("alter table perm rename to perm2")
    assert "PERM2" in tables(server_cur) and "PERM" not in tables(server_cur)
    server_cur.execute("alter table perm2 rename to perm")
    server_cur.execute("alter table perm add column e int not null default 0")
    assert server_cur.execute("select * from perm").fetchall() == [(1, 0, 0)]


def test_comments_live_in_metadata(server_cur):
    server_cur.execute("comment on table perm is 'my table'")
    server_cur.execute("comment on column perm.a is 'col a'")
    assert server_cur.execute("select comment from information_schema.tables where table_name = 'PERM'").fetchone() == ("my table",)
    assert server_cur.execute("select column_name, comment from information_schema.columns where table_name = 'PERM' and comment is not null").fetchall() == [("A", "col a")]
    assert [r[5] for r in server_cur.execute("show tables like 'PERM'").fetchall()] == ["my table"]   # SHOW TABLES 의 comment 열
    server_cur.execute("alter table perm set comment = 'changed'")
    assert server_cur.execute("select comment from information_schema.tables where table_name = 'PERM'").fetchone() == ("changed",)


def test_views_are_stored_queries_not_snapshots(server_cur):
    server_cur.execute("create or replace view v2 as select a * 2 as dbl from perm")
    assert server_cur.execute("select * from v2").fetchall() == [(2,)]
    server_cur.execute("insert into perm values (5, 6, 0)")
    assert server_cur.execute("select * from v2 order by 1").fetchall() == [(2,), (10,)]    # 새 행이 바로 보인다
    assert server_cur.execute("describe view v2").fetchall()[0][:2] == ("DBL", "NUMBER(38,0)")
    definition = server_cur.execute("select view_definition from information_schema.views where table_name = 'V2'").fetchone()[0]
    assert "SELECT" in definition.upper() and "PERM" in definition.upper()
    server_cur.execute("alter table perm rename to perm_moved")                     # 뷰는 이름으로 기반 테이블을 찾는다
    with pytest.raises(ProgrammingError, match="does not exist"):
        server_cur.execute("select * from v2")
    server_cur.execute("alter table perm_moved rename to perm")
    assert server_cur.execute("select count(*) from v2").fetchone() == (2,)


def test_constraints_are_informational_except_not_null(server_cur):
    server_cur.execute("create table pk (id int primary key, u int unique, n int not null)")
    server_cur.execute("insert into pk values (1, 1, 1), (1, 1, 1)")               # PK/UNIQUE 위반인데 들어간다
    assert server_cur.execute("select count(*) from pk").fetchone() == (2,)
    assert [r[4] for r in server_cur.execute("show primary keys in pk").fetchall()] == ["ID"]   # 메타데이터로는 남는다
    with pytest.raises(Exception, match="NOT NULL"):                                # NOT NULL 만 강제
        server_cur.execute("insert into pk values (2, 2, null)")


def test_defaults_and_autoincrement(server_cur):
    server_cur.execute("create table dflt (id int autoincrement, c varchar default 'x', n int)")
    server_cur.execute("insert into dflt (n) values (1), (2)")
    assert server_cur.execute("select id, c, n from dflt order by id").fetchall() == [(1, "x", 1), (2, "x", 2)]


def test_drop_truncate_and_schema_cascade(server_cur):
    with pytest.raises(ProgrammingError, match="does not exist"):
        server_cur.execute("drop table nope")
    server_cur.execute("drop table if exists nope")                                 # 조용히
    server_cur.execute("create table tr2 as select 1 as a")
    server_cur.execute("truncate table tr2")
    assert server_cur.execute("select count(*) from tr2").fetchone() == (0,) and "TR2" in tables(server_cur)   # 데이터만 비운다
    server_cur.execute("create schema s2")
    server_cur.execute("create table s2.t (a int)")
    assert [r[1] for r in server_cur.execute("show tables in schema s2").fetchall()] == ["T"]
    server_cur.execute("drop schema s2")                                            # 안의 테이블까지 같이
    assert "S2" not in [r[1] for r in server_cur.execute("show schemas").fetchall()]
