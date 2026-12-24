"""notes/08-dml-transactions.md 의 증거. 두 연결(a, b)로 트랜잭션 가시성을 본다. (fakesnow 서버 + 진짜 커넥터)"""
import pytest
import snowflake.connector
from snowflake.connector.errors import ProgrammingError


@pytest.fixture(scope="module")
def a(server_cur):
    server_cur.execute("create table t (id int, v varchar)")
    return server_cur


@pytest.fixture(scope="module")
def b(fakesnow_server):
    c = snowflake.connector.connect(**fakesnow_server, database="LEARN_08", schema="PUBLIC")
    yield c.cursor()
    c.close()


def ids(cur, where="true"):
    return [r[0] for r in cur.execute(f"select id from t where {where} order by id").fetchall()]


def test_autocommit_is_on_by_default(a, b):
    a.execute("insert into t values (1, 'a'), (2, 'b')")
    assert a.rowcount == 2
    assert ids(b) == [1, 2]                                              # BEGIN 없이 실행한 문장은 즉시 커밋


def test_update_delete_report_counts(a):
    assert a.execute("update t set v = 'A' where id = 1").fetchone() == (1, 0)   # (rows updated, multi-joined rows updated)
    assert a.rowcount == 1
    assert a.execute("update t set v = 'x' where id = 99").fetchone() == (0, 0)
    assert a.execute("delete from t where id = 2").fetchone() == (1,) and a.rowcount == 1
    a.execute("insert into t values (2, 'b'), (3, 'c')")


def test_merge_three_ways(a):
    src = "select 1 id, 'm' v union all select 4, 'new' union all select 3, null"
    result = a.execute(f"""
        merge into t using ({src}) s on t.id = s.id
        when matched and s.v is null then delete
        when matched then update set v = s.v
        when not matched then insert values (s.id, s.v)""").fetchone()
    assert result == (1, 1, 1)                                           # (inserted, updated, deleted)
    assert a.execute("select * from t order by id").fetchall() == [(1, "m"), (2, "b"), (4, "new")]


def test_insert_variants(a):
    a.execute("insert into t (id) values (10)")                           # 빠진 열은 NULL
    a.execute("insert into t select id + 100, v from t where id < 3")     # INSERT ... SELECT
    assert ids(a) == [1, 2, 4, 10, 101, 102]
    a.execute("insert overwrite into t values (0, 'z')")                  # TRUNCATE + INSERT 를 한 문장으로
    assert a.execute("select * from t").fetchall() == [(0, "z")]
    a.execute("update t set v = 'joined' from (select 0 id) s where t.id = s.id")   # UPDATE ... FROM
    a.execute("delete from t using (select 0 id) s where t.id = s.id")              # DELETE ... USING
    assert ids(a) == []


def test_one_bad_row_fails_the_whole_insert(a):
    with pytest.raises(ProgrammingError):
        a.execute("insert into t values (1, 'a'), ('x', 'b')")
    assert ids(a) == []


def test_explicit_transaction_isolates_until_commit(a, b):
    a.execute("begin")
    a.execute("insert into t values (50, 'tx')")
    assert ids(a, "id = 50") == [50] and ids(b, "id = 50") == []        # 자기 세션만 본다
    a.execute("rollback")
    assert ids(a, "id = 50") == []
    a.execute("begin transaction")
    a.execute("insert into t values (51, 'tx')")
    assert ids(b, "id = 51") == []
    a.execute("commit")
    assert ids(b, "id = 51") == [51]


def test_ddl_inside_a_transaction_commits_it(a):
    a.execute("begin")
    a.execute("insert into t values (52, 'before ddl')")
    a.execute("create table ddl_in_tx (x int)")                          # DDL 은 현재 트랜잭션을 커밋한다
    a.execute("rollback")                                                 # 되돌릴 것이 없다
    assert ids(a, "id = 52") == [52]


def test_connection_level_autocommit_off(server_conn, a, b):
    server_conn.autocommit(False)
    try:
        a.execute("insert into t values (60, 'nc')")
        assert ids(b, "id = 60") == []
        server_conn.rollback()
        assert ids(a, "id = 60") == []
        a.execute("insert into t values (61, 'nc')")
        server_conn.commit()
        assert ids(b, "id = 61") == [61]
    finally:
        server_conn.autocommit(True)
    a.execute("insert into t values (62, 'ac')")
    assert ids(b, "id = 62") == [62]


def test_delete_is_transactional(a, b):
    a.execute("begin")
    a.execute("delete from t")
    assert ids(b) == [51, 52, 61, 62]
    a.execute("rollback")
    assert ids(a) == [51, 52, 61, 62]
    a.execute("truncate table t")
    assert ids(a) == [] and ids(b) == []
