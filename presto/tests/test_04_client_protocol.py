"""notes/04-client-protocol.md 의 증거. presto-python-client(DB-API) 의 동작과 그 밑의 /v1/statement 프로토콜."""
import datetime
import decimal

import pytest
import requests
import socket
from prestodb import dbapi, transaction
from prestodb.exceptions import DatabaseError, NotSupportedError, PrestoUserError

from conftest import HOST, PORT, connect, run, unique


def test_execute_polls_to_the_end_before_returning(conn):
    cur = conn.cursor()
    cur.execute("SELECT nationkey FROM tpch.tiny.nation")
    assert cur.stats["state"] == "FINISHED"                                       # fetch 전에 이미 끝났다
    assert run(conn, f"SELECT state FROM system.runtime.queries WHERE query_id = '{cur.stats['queryId']}'") == [["FINISHED"]]
    assert cur.description == [("nationkey", "bigint", None, None, None, None, None)]
    assert cur.rowcount == -1                                                      # 항상 -1
    assert len(cur.fetchall()) == 25
    assert cur.warnings == []


def test_fetch_after_exhaustion_is_a_client_bug(conn):
    cur = conn.cursor()
    cur.execute("SELECT 1")
    assert cur.fetchone() == [1] and cur.fetchone() is None
    with pytest.raises(TypeError):                                                 # 0.8.4: 다 읽은 뒤 fetchall 은 None 을 순회한다
        cur.fetchall()


def test_parameters_become_prepare_execute_deallocate(conn):
    cur = conn.cursor()
    cur.execute("SELECT name FROM tpch.tiny.nation WHERE nationkey = ? AND name LIKE ?", (1, "ARG%"))
    assert cur.fetchall() == [["ARGENTINA"]]
    qid = cur.stats["queryId"]                                                     # EXECUTE 의 id
    seq = int(qid.split("_")[2])
    rows = run(conn, "SELECT substr(query, 1, 17) FROM system.runtime.queries WHERE user = 'learn' "
                     f"AND CAST(split_part(query_id, '_', 3) AS integer) BETWEEN {seq - 1} AND {seq + 1} ORDER BY query_id")
    assert [r[0][:7] for r in rows] == ["PREPARE", "EXECUTE", "DEALLOC"]          # 세 쿼리 = 세 왕복


def test_parameter_types(conn):
    cur = conn.cursor()
    cur.execute("SELECT ?, ?, ?, ?, ?", (datetime.date(2024, 1, 1), datetime.datetime(2024, 1, 1, 10, 0), [1, 2], {"a": 1}, None))
    assert cur.fetchall() == [["2024-01-01", "2024-01-01 10:00:00.000", "[ 1, 2 ]", '{\n  "a" : 1\n}', None]]
    assert [d[1] for d in cur.description] == ["date", "timestamp", "array(integer)", "map(varchar(1),integer)", "unknown"]
    with pytest.raises(NotSupportedError, match="decimal.Decimal"):
        cur.execute("SELECT ?", (decimal.Decimal("1.5"),))
    with pytest.raises(NotSupportedError):
        cur.executemany("SELECT ?", [(1,), (2,)])


def test_session_properties_travel_in_the_x_presto_session_header():
    c = connect(session_properties={"query_max_execution_time": "30m"})
    assert run(c, "SHOW SESSION LIKE 'query_max_execution_time'")[0][1:3] == ["30m", "100.00d"]   # (값, 기본값)
    run(c, "SET SESSION query_max_execution_time = '10m'")                         # 서버가 X-Presto-Set-Session 으로 돌려주고 클라이언트가 저장
    assert run(c, "SHOW SESSION LIKE 'query_max_execution_time'")[0][1] == "10m"
    assert c._http_session.headers["X-Presto-Session"] == "query_max_execution_time=10m"
    run(c, "RESET SESSION query_max_execution_time")                               # X-Presto-Clear-Session
    assert run(c, "SHOW SESSION LIKE 'query_max_execution_time'")[0][1] == "100.00d"
    with pytest.raises(PrestoUserError, match="Session property nope does not exist"):
        run(c, "SET SESSION nope = 1")


def test_query_errors_are_not_dbapi_database_errors(conn):
    with pytest.raises(PrestoUserError) as e:
        run(conn, "SELECT * FROM nope.nope.nope")
    assert not isinstance(e.value, DatabaseError)
    assert (e.value.error_name, e.value.error_code, e.value.error_type) == ("SYNTAX_ERROR", 1, "USER_ERROR")
    assert e.value.query_id.count("_") == 3 and isinstance(e.value.failure_info, dict)
    with socket.socket() as sock:                                                  # 확실히 닫힌 포트 (PORT+1 은 native coordinator 다)
        sock.bind((HOST, 0))
        closed_port = sock.getsockname()[1]
    with pytest.raises(requests.exceptions.ConnectionError):                       # 연결 실패도 감싸지 않는다
        dbapi.connect(host=HOST, port=closed_port, user="learn", max_attempts=1).cursor().execute("SELECT 1")


def test_raw_statement_protocol():
    assert requests.post(f"http://{HOST}:{PORT}/v1/statement", data="SELECT 1", timeout=10).status_code == 400   # User must be set
    r = requests.post(f"http://{HOST}:{PORT}/v1/statement", data="SELECT count(*) FROM tpch.sf1.lineitem", timeout=10,
                      headers={"X-Presto-User": "learn", "X-Presto-Source": "learn-rest", "X-Presto-Client-Tags": "a,b"}).json()
    assert "data" not in r and r["stats"]["state"] == "WAITING_FOR_PREREQUISITES"
    assert "/v1/statement/queued/" in r["nextUri"]
    states, kinds, data = [], set(), None
    while "nextUri" in r:
        kinds.add(r["nextUri"].split("/v1/statement/")[1].split("/")[0])
        r = requests.get(r["nextUri"], timeout=30).json()
        states.append(r["stats"]["state"])
        data = r.get("data", data)
    assert data == [[6001215]] and kinds == {"queued", "executing"}
    assert states[-1] == "FINISHED" and "RUNNING" in states and r["columns"][0]["typeSignature"]["rawType"] == "bigint"
    q = requests.get(f"http://{HOST}:{PORT}/v1/query/{r['id']}", timeout=10).json()
    assert (q["session"]["source"], q["session"]["clientTags"]) == ("learn-rest", ["a", "b"])


def test_transactions_are_started_without_isolation_level(conn):
    c = dbapi.connect(host=HOST, port=PORT, user="learn", isolation_level=transaction.IsolationLevel.SERIALIZABLE)
    assert conn.isolation_level == transaction.IsolationLevel.AUTOCOMMIT == 0
    cur = c.cursor()                                                               # 여기서 START TRANSACTION 이 나간다
    tx_id = c.transaction.id
    schema = unique("tx")
    try:
        cur.execute(f"CREATE SCHEMA memory.{schema}")
        cur.fetchall()
        rows = run(conn, f"SELECT isolation_level, read_only FROM system.runtime.transactions WHERE transaction_id = '{tx_id}'")
        assert rows == [["READ UNCOMMITTED", False]]                               # SERIALIZABLE 을 요청했지만 서버 기본값
        assert [schema] in run(conn, "SHOW SCHEMAS FROM memory")                   # 다른 연결에서도 바로 보인다
        c.rollback()
        assert [schema] in run(conn, "SHOW SCHEMAS FROM memory")                   # memory 커넥터의 DDL 은 롤백되지 않는다
    finally:
        run(conn, f"DROP SCHEMA IF EXISTS memory.{schema}")
    assert run(conn, f"SELECT count(*) FROM system.runtime.transactions WHERE transaction_id = '{tx_id}'") == [[0]]
