"""notes/13-hs2-ops.md 의 증거. 세션 설정의 범위, 비동기 실행과 로그, 취소/KILL, 인증 방식, Web UI, 권한."""
import json
import re
import time
import urllib.request

import pytest
from impala.dbapi import connect as impala_connect
from impala.error import Error as ImpalaError, ProgrammingError

from conftest import HOST, PORT, WEBUI_PORT, connect, run, session_cursor

SLOW = "SELECT count(reflect('java.lang.Thread', 'sleep', ms)) FROM slow"     # 행마다 2초 자는 쿼리 (상수가 아니라 접히지 않는다)


def webui(path):
    return urllib.request.urlopen(f"http://{HOST}:{WEBUI_PORT}{path}", timeout=10).read().decode()


def query_id(cur):
    return re.search(r"Query ID = (\S+)", cur.get_log()).group(1)


@pytest.fixture(scope="module", autouse=True)
def data(hive, db):
    run(hive, f"CREATE TABLE {db}.slow (ms BIGINT)")
    run(hive, f"INSERT INTO {db}.slow VALUES (2000), (2000), (2000), (2000)")


def test_restricted_settings_and_show_conf(conn):
    restricted = run(conn, "SET hive.conf.restricted.list")[0][0].split("=", 1)[1].split(",")
    assert {"hive.security.authorization.manager", "hive.security.authorization.enabled", "hive.users.in.admin.role"} <= set(restricted)
    assert "hive.conf.restricted.list" not in restricted                                  # 목록엔 없지만
    with pytest.raises(ImpalaError, match="Cannot modify hive.security.authorization.manager at runtime"):
        run(conn, "SET hive.security.authorization.manager=x")
    with pytest.raises(ImpalaError, match="Cannot modify hive.conf.restricted.list at runtime"):
        run(conn, "SET hive.conf.restricted.list=")                                      # 목록 자체도 암묵적으로 보호된다
    assert run(conn, "SHOW CONF 'hive.exec.reducers.max'")[0][:2] == ("1009", "INT")       # 기본값, 타입, 설명
    with pytest.raises(ImpalaError, match="invalid configuration name"):
        run(conn, "SHOW CONF 'hive.notaproperty'")
    assert run(conn, "SET hive.server2.thrift.max.worker.threads") == [("hive.server2.thrift.max.worker.threads=500",)]
    assert run(conn, "SET hive.server2.idle.session.timeout") == [("hive.server2.idle.session.timeout=4h",)]
    assert re.fullmatch(r"hive.session.id=[0-9a-f-]{36}", run(conn, "SET hive.session.id")[0][0])


def test_sessions_show_up_in_web_ui(conn):
    def sessions():
        return int(re.search(r"Total number of sessions: (\d+)", webui("/hiveserver2.jsp")).group(1))
    before = sessions()
    conns = [impala_connect(host=HOST, port=PORT, auth_mechanism="PLAIN", user=f"user{i}", password="x") for i in range(3)]
    for c in conns:
        run(c, "SELECT 1")
    page = webui("/hiveserver2.jsp")
    assert "<h2>Active Sessions</h2>" in page and "<h2>Open Queries</h2>" in page and "Closed Queries" in page
    assert sessions() == before + 3 and all(f"<td>user{i}</td>" in page for i in range(3))   # 세션은 사용자/IP/작업 수로 나온다 (세션 ID 는 안 보인다)
    assert re.search(r"<td>SELECT 1</td>\s*<td>tez\s*<td>FINISHED</td>", page) and "query_page.html?operationId=" in page   # 닫힌 쿼리 25개와 드릴다운
    for c in conns:
        c.close()
    time.sleep(0.5)
    assert sessions() == before                                                           # 연결을 닫으면 세션도 닫힌다
    conf = webui("/conf")
    assert "<name>hive.metastore.uris</name>" in conf and "learn-hive-pg-1" not in conf  # 설정은 보여 주되 JDBC 비밀번호는 가린다
    assert webui("/stacks").startswith("Process Thread Dump")
    assert json.loads(webui("/jmx?qry=*:name=*hs2*"))["beans"] == []                      # hive.server2.metrics.enabled=false 라 HS2 메트릭 없음


def test_async_execution_status_and_incremental_log(conn):
    cur = session_cursor(conn)
    cur.execute_async(SLOW)
    time.sleep(1)
    assert cur.status() == "RUNNING_STATE"
    first = cur.get_log()
    assert "Compiling command(queryId=" in first and "Executing command(queryId=" in first
    qid = re.search(r"Query ID = (\S+)", first).group(1)
    assert cur.get_log() == ""                                                            # get_log 는 증분: 새 줄이 없으면 빈 문자열
    while cur.status() == "RUNNING_STATE":
        time.sleep(0.5)
    assert cur.status() == "FINISHED_STATE"
    last = cur.get_log()
    assert f"Completed executing command(queryId={qid})" in last and "Map 1" in last    # Tez 진행 로그도 여기로 온다
    assert cur.fetchall() == [(4,)]


def test_cancel_operation_from_the_same_cursor(conn):
    cur = session_cursor(conn)
    cur.execute_async(SLOW)
    time.sleep(1)
    t0 = time.time()
    cur.cancel_operation()
    assert time.time() - t0 < 2
    with pytest.raises(ProgrammingError, match="Operation state is not available"):
        cur.status()                                                                      # impyla 는 핸들을 버린다
    assert run(conn, "SELECT 1") == [(1,)]                                                # 같은 커서를 바로 다시 쓴다


def test_kill_query_from_another_session(conn):
    cur = session_cursor(conn)
    cur.execute_async(SLOW)
    time.sleep(1)
    qid = query_id(cur)
    other = impala_connect(host=HOST, port=PORT, auth_mechanism="PLAIN", user="someone_else", password="x")
    with pytest.raises(ImpalaError, match="No privilege to kill query id"):
        run(other, f"KILL QUERY '{qid}'")                                                 # 다른 사용자의 쿼리는 못 죽인다 (admin 아님)
    other.close()
    killer = connect()                                                                    # 같은 사용자(learn)
    for s in ("yarn.resourcemanager.connect.max-wait.ms=1000", "yarn.resourcemanager.connect.retry-interval.ms=500",
              "ipc.client.connect.max.retries=1", "ipc.client.connect.max.retries.on.timeouts=1", "ipc.client.connect.timeout=1000"):
        run(killer, "SET " + s)                                                           # 없으면 YARN RM(없음) 재시도로 1분 넘게 블록된다
    t0 = time.time()
    run(killer, f"KILL QUERY '{qid}'")
    assert time.time() - t0 < 15
    assert cur.status() == "CANCELED_STATE"
    with pytest.raises(ImpalaError, match="found CANCELED"):
        cur.fetchall()
    assert "Operation cancelled" in cur.get_log()
    killer.close()


def test_operation_logging_levels(conn):
    cur = session_cursor(conn)
    cur.execute("SELECT 1")
    execution = cur.get_log()
    assert run(conn, "SET hive.server2.logging.operation.level") == [("hive.server2.logging.operation.level=EXECUTION",)]
    assert 4 <= len(execution.splitlines()) <= 8 and execution.startswith("INFO  : Compiling command")
    run(conn, "SET hive.server2.logging.operation.level=VERBOSE")
    cur.execute("SELECT 1")
    verbose = cur.get_log()
    assert len(verbose.splitlines()) > 20 and "opType=EXECUTE_STATEMENT" in verbose
    run(conn, "SET hive.server2.logging.operation.level=NONE")
    cur.execute("SELECT 1")
    assert cur.get_log() == ""


def test_authentication_none_means_plain_sasl_with_any_password(conn):
    assert run(conn, "SET hive.server2.authentication") == [("hive.server2.authentication=NONE",)]
    assert run(conn, "SET hive.server2.enable.doAs") == [("hive.server2.enable.doAs=false",)]
    c = impala_connect(host=HOST, port=PORT, auth_mechanism="PLAIN", user="alice", password="whatever")
    assert run(c, "SELECT logged_in_user(), current_user()") == [("alice", "hive")]      # 이름은 세션에 남고, 실행 주체는 HS2 프로세스 사용자
    c.close()
    c = impala_connect(host=HOST, port=PORT, auth_mechanism="LDAP", user="alice", password="whatever")   # 클라이언트 LDAP = 같은 PLAIN SASL
    assert run(c, "SELECT 1") == [(1,)]
    c.close()
    with pytest.raises(Exception, match="Error validating the login"):
        impala_connect(host=HOST, port=PORT, auth_mechanism="PLAIN", user="alice", password="")
    with pytest.raises(Exception, match="TSocket read 0 bytes"):
        c = impala_connect(host=HOST, port=PORT, auth_mechanism="NOSASL", timeout=5)      # SASL 서버에 raw Thrift 를 보내면 끊긴다
        session_cursor(c).execute("SELECT 1")


def test_sql_standard_authorization_is_off_but_role_commands_exist(conn, db):
    assert run(conn, "SET hive.security.authorization.enabled") == [("hive.security.authorization.enabled=false",)]
    assert run(conn, "SET hive.security.authorization.manager")[0][0].endswith("SQLStdHiveAuthorizerFactory")
    assert run(conn, "SHOW CURRENT ROLES") == [("public",)]
    run(conn, "SET ROLE public")
    with pytest.raises(ImpalaError, match="not allowed to list roles"):
        run(conn, "SHOW ROLES")                                                           # admin 역할이 필요 (hive.users.in.admin.role 은 서버 설정)
    with pytest.raises(ImpalaError, match="doesn't belong to role admin"):
        run(conn, "SET ROLE admin")
    with pytest.raises(ImpalaError, match="not allowed to add roles"):
        run(conn, "CREATE ROLE r1")
    run(conn, "GRANT SELECT ON TABLE slow TO USER someone")                               # 권한 부여는 기록되지만 (authorization.enabled=false 라) 검사는 안 한다
    with pytest.raises(ImpalaError, match="not allowed check privileges of another user"):
        run(conn, "SHOW GRANT USER someone ON TABLE slow")
    c = impala_connect(host=HOST, port=PORT, auth_mechanism="PLAIN", user="nobody", password="x", database=db)
    assert run(c, "SELECT count(*) FROM slow") == [(4,)]                                  # 아무나 읽는다
    c.close()
