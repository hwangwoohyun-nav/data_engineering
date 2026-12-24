"""notes/04-python-client.md 의 증거. trino-python-client 는 HTTP 프로토콜(/v1/statement + nextUri 폴링)의 얇은 포장이다."""
import pytest
import requests
import sqlalchemy as sa
import trino.exceptions
from trino.transaction import IsolationLevel

from conftest import HOST, PORT, connect, run, unique, wait_for


def test_raw_protocol_post_then_follow_next_uri():
    """클라이언트 없이 프로토콜을 그대로: POST /v1/statement → nextUri 를 끝까지 GET. 첫 응답엔 보통 데이터가 없다."""
    r = requests.post(f"http://{HOST}:{PORT}/v1/statement", data="SELECT * FROM tpch.tiny.lineitem",
                      headers={"X-Trino-User": "learn"}, timeout=10).json()
    assert r["id"] and r["stats"]["state"] in ("QUEUED", "PLANNING", "STARTING", "RUNNING") and "data" not in r
    rows, gets, states = [], 0, [r["stats"]["state"]]
    nxt = r.get("nextUri")
    while nxt:
        r = requests.get(nxt, headers={"X-Trino-User": "learn"}, timeout=10).json()
        gets += 1
        states.append(r["stats"]["state"])
        rows.extend(r.get("data", []))
        nxt = r.get("nextUri")
    assert len(rows) == 60175 and gets > 3                         # 여러 페이지로 나눠 받는다. 마지막 응답엔 nextUri 가 없다
    assert states[-1] == "FINISHED" and "columns" in r and r["columns"][0]["name"] == "orderkey"


def test_execute_blocks_until_first_rows_then_streams(conn):
    """큰 SELECT: execute() 는 첫 페이지가 오면 돌아오고 쿼리는 아직 RUNNING 이다. 클라이언트가 안 받으면 서버도 더 안 만든다."""
    cur = conn.cursor()
    cur.execute("SELECT * FROM tpch.sf1.lineitem")                # 6백만 행
    qid = cur.stats["queryId"]
    mon = connect()
    assert run(mon, f"SELECT state FROM system.runtime.queries WHERE query_id = '{qid}'")[0][0] == "RUNNING"
    first = cur.fetchone()
    assert first is not None and len(first) == 16
    assert cur.description[0][0] == "orderkey" and cur.description[0][1] == "bigint"   # DB-API description: (name, type, ...)
    assert cur.rowcount == -1                                       # SELECT 는 행 수를 미리 모른다
    cur.cancel()
    wait_for(lambda: run(mon, f"SELECT state FROM system.runtime.queries WHERE query_id = '{qid}'")[0][0] == "FAILED",
             timeout=30, what="취소")
    # 집계는 첫 행 = 마지막 행이라 execute() 가 돌아오면 결과는 다 나왔지만, 상태는 클라이언트가 마지막 nextUri 까지 받아야 FINISHED 가 된다
    cur2 = conn.cursor()
    cur2.execute("SELECT count(*) FROM tpch.sf1.lineitem")
    assert cur2.stats["state"] in ("RUNNING", "FINISHING", "FINISHED")
    assert cur2.fetchall() == [[6001215]] and cur2.stats["state"] == "FINISHED"


def test_dml_reports_rowcount_and_update_type(conn):
    schema = unique("s")
    run(conn, f"CREATE SCHEMA memory.{schema}")
    try:
        cur = conn.cursor()
        cur.execute(f"CREATE TABLE memory.{schema}.t AS SELECT * FROM tpch.tiny.nation")
        cur.fetchall()
        assert cur.update_type == "CREATE TABLE" and cur.rowcount == 25
        cur.execute(f"INSERT INTO memory.{schema}.t SELECT * FROM tpch.tiny.nation WHERE nationkey < 5")
        cur.fetchall()
        assert cur.update_type == "INSERT" and cur.rowcount == 5
    finally:
        run(conn, f"DROP SCHEMA memory.{schema} CASCADE")


def test_parameters_use_execute_immediate(conn):
    cur = conn.cursor()
    cur.execute("SELECT ? + ?, ?", (1, 2, "O'Reilly"))
    assert cur.fetchall() == [[3, "O'Reilly"]]                     # 따옴표는 클라이언트가 아니라 서버가 처리한다
    qid = cur.stats["queryId"]
    text = run(conn, f"SELECT query FROM system.runtime.queries WHERE query_id = '{qid}'")[0][0]
    assert text.startswith("EXECUTE IMMEDIATE") and "USING 1,2,'O''Reilly'" in text
    with pytest.raises(AssertionError):
        cur.execute("SELECT ?", 1)                                 # params 는 list/tuple 이어야 한다
    cur.execute("SELECT ? AS d, ? AS ts", (__import__("decimal").Decimal("1.50"), __import__("datetime").date(2024, 1, 2)))
    assert cur.fetchall() == [[__import__("decimal").Decimal("1.50"), __import__("datetime").date(2024, 1, 2)]]


def test_session_properties_stick_to_the_connection(conn):
    assert run(conn, "SHOW SESSION LIKE 'query_max_execution_time'")[0][1] == "100.00d"
    run(conn, "SET SESSION query_max_execution_time = '1s'")      # 서버가 X-Trino-Set-Session 헤더로 돌려주고 클라이언트가 기억
    assert conn._client_session.properties == {"query_max_execution_time": "1s"}
    assert run(conn, "SHOW SESSION LIKE 'query_max_execution_time'")[0][1] == "1s"
    with pytest.raises(trino.exceptions.TrinoQueryError) as e:
        run(conn, "SELECT sum(extendedprice * discount) FROM tpch.sf100.lineitem")
    assert e.value.error_name == "EXCEEDED_TIME_LIMIT"
    run(conn, "RESET SESSION query_max_execution_time")
    assert conn._client_session.properties == {}
    # 연결할 때 주거나, 커넥터 세션 속성은 catalog.name 형식
    c2 = connect(session_properties={"query_max_execution_time": "2s", "postgres.join_pushdown_enabled": "false"}, timezone="Asia/Seoul",
                 source="learn-test", client_tags=["learn", "ch04"])
    assert run(c2, "SHOW SESSION LIKE 'postgres.join_pushdown_enabled'")[0][1] == "false"
    assert run(c2, "SELECT current_timezone()")[0][0] == "Asia/Seoul"
    cur = c2.cursor()
    cur.execute("SELECT 1")
    cur.fetchall()
    assert run(conn, f"SELECT source FROM system.runtime.queries WHERE query_id = '{cur.stats['queryId']}'")[0][0] == "learn-test"
    # client_tags 는 system.runtime.queries 열에 없다. REST API 의 쿼리 정보(session.clientTags)에서 본다 (12장)
    info = requests.get(f"http://{HOST}:{PORT}/v1/query/{cur.stats['queryId']}", headers={"X-Trino-User": "learn"}, timeout=5).json()
    assert info["session"]["clientTags"] == ["learn", "ch04"] and info["session"]["source"] == "learn-test"


def test_exception_hierarchy_and_error_fields(conn):
    with pytest.raises(trino.exceptions.TrinoUserError) as e:
        run(conn, "SELEC 1")
    err = e.value
    assert (err.error_name, err.error_type, err.error_code) == ("SYNTAX_ERROR", "USER_ERROR", 1)
    assert err.query_id and "line 1:1: mismatched input 'SELEC'" in err.message
    assert isinstance(err, trino.exceptions.TrinoQueryError) and isinstance(err, trino.exceptions.DatabaseError)   # DB-API 계층
    assert issubclass(trino.exceptions.TrinoUserError, trino.exceptions.ProgrammingError)
    assert issubclass(trino.exceptions.TrinoInternalError, trino.exceptions.InternalError)
    assert issubclass(trino.exceptions.TrinoExternalError, trino.exceptions.OperationalError)      # 커넥터 쪽(외부 시스템) 오류
    assert issubclass(trino.exceptions.TrinoConnectionError, trino.exceptions.OperationalError)
    with pytest.raises(trino.exceptions.TrinoConnectionError):
        run(trino.dbapi.connect(host=HOST, port=1, user="learn", max_attempts=1), "SELECT 1")   # 서버 없음


def test_transactions_need_connector_support(conn):
    c = connect(isolation_level=IsolationLevel.READ_UNCOMMITTED)
    schema = unique("s")
    run(conn, f"CREATE SCHEMA memory.{schema}")
    run(conn, f"CREATE TABLE memory.{schema}.t (x integer)")
    try:
        c.start_transaction()
        assert c.transaction.id                                     # START TRANSACTION → X-Trino-Started-Transaction-Id
        with pytest.raises(trino.exceptions.TrinoUserError) as e:
            run(c, f"INSERT INTO memory.{schema}.t VALUES (1)")
        assert e.value.error_name == "AUTOCOMMIT_WRITE_CONFLICT" and "Catalog only supports writes using autocommit: memory" in e.value.message
        c.rollback()
        assert run(conn, f"SELECT count(*) FROM memory.{schema}.t")[0][0] == 0
    finally:
        run(conn, f"DROP SCHEMA memory.{schema} CASCADE")


def test_legacy_primitive_types_returns_strings():
    c = connect(legacy_primitive_types=True)
    assert run(c, "SELECT DECIMAL '1.5', DATE '2024-01-02', TIMESTAMP '2024-01-02 03:04:05.123456789'")[0] \
        == ["1.5", "2024-01-02", "2024-01-02 03:04:05.123456789"]   # 변환 없이 서버 문자열 그대로 (나노초 보존)


def test_sqlalchemy_dialect():
    engine = sa.create_engine(f"trino://learn@{HOST}:{PORT}/tpch/tiny")
    with engine.connect() as c:
        assert c.execute(sa.text("SELECT count(*) FROM nation")).scalar() == 25
    insp = sa.inspect(engine)
    assert "nation" in insp.get_table_names(schema="tiny")
    cols = {col["name"]: str(col["type"]) for col in insp.get_columns("nation", schema="tiny")}
    assert cols["nationkey"] == "BIGINT" and cols["name"].startswith("VARCHAR(25)")
    meta = sa.MetaData()
    nation = sa.Table("nation", meta, schema="tiny", autoload_with=engine)
    with engine.connect() as c:
        q = sa.select(nation.c.name).where(nation.c.regionkey == 0).order_by(nation.c.name)
        assert [r[0] for r in c.execute(q)] == ["ALGERIA", "ETHIOPIA", "KENYA", "MOROCCO", "MOZAMBIQUE"]
