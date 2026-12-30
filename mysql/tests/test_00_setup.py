"""notes/00-setup.md 의 증거. 스레드 모델, 스토리지 엔진, 설정 층(SET GLOBAL/PERSIST/SESSION), 시스템 스키마, sql_mode,
데이터 디렉터리, Connector/Python(클라이언트측 바인딩 vs prepared, autocommit, buffered, 경고, 다중 문장) + PyMySQL 비교."""
import json
import os

import mysql.connector
import pymysql
import pytest
from mysql.connector import errors

from conftest import (DATADIR, HOST, PASSWORD, PORT, compose, connect, docker_exec, q, q1, rows, run, status, var, wait_for,
                      wait_server)


def test_version_and_calendar_versioning(admin):
    assert q1(admin, "SELECT VERSION()") == "26.10.0"                                # 세 자리 (YY.M.P)
    assert q1(admin, "SELECT VERSION_WITH_UPDATE()") == "26.10.0.1"                  # 네 자리 (YY.M.P.U): 26.10 부터
    assert var(admin, "version_with_update", "GLOBAL") == "26.10.0.1"
    assert var(admin, "version_comment", "GLOBAL") == "MySQL Community Server - GPL"
    assert var(admin, "datadir", "GLOBAL") == DATADIR + "/"
    assert q1(admin, "SELECT CURRENT_USER()") == "root@%"                            # 호스트에서 TCP 로 붙은 root


# ---- 스레드 모델 ----

def test_each_connection_is_a_thread_not_a_process(admin):
    my_id = admin.connection_id
    assert q1(admin, "SELECT CONNECTION_ID()") == my_id
    before = status(admin, "Threads_connected")
    extra = [connect() for _ in range(3)]
    try:
        ids = [c.connection_id for c in extra]
        assert len(set(ids + [my_id])) == 4
        assert status(admin, "Threads_connected") == before + 3
        # performance_schema.threads: 연결마다 한 행, OS 스레드 id 가 있다 (프로세스는 mysqld 하나)
        r = rows(admin, "SELECT PROCESSLIST_ID, THREAD_OS_ID, TYPE FROM performance_schema.threads WHERE PROCESSLIST_ID IN (%s,%s,%s)", ids)
        assert len(r) == 3 and all(x["TYPE"] == "FOREGROUND" and x["THREAD_OS_ID"] for x in r)
        # 컨테이너엔 ps 가 없어 /proc 로 본다: 살아 있는 mysqld 프로세스는 PID 1 하나 (기동 때 fork 한 좀비 자식 하나가 남아 있을 수 있다)
        procs = docker_exec("sh", "-c", "for p in /proc/[0-9]*; do [ \"$(cat $p/comm)\" = mysqld ] && grep -q 'State:.S' $p/status && basename $p; done; true").stdout.split()
        assert procs == ["1"]
        tids = [str(x["THREAD_OS_ID"]) for x in r]
        tasks = docker_exec("sh", "-c", "ls /proc/1/task").stdout.split()
        assert set(tids) <= set(tasks) and len(tasks) > 50                          # 그 프로세스(PID 1) 의 스레드로 보인다
    finally:
        for c in extra:
            c.close()
    wait_for(lambda: status(admin, "Threads_connected") == before, timeout=10)


def test_thread_cache_reuses_threads(admin):
    size = int(var(admin, "thread_cache_size", "GLOBAL"))
    assert size == 8 + 200 // 100                                                    # 기본값 8 + max_connections/100 (max_connections=200)
    for _ in range(3):
        connect().close()
    wait_for(lambda: status(admin, "Threads_cached") >= 1, timeout=5)
    created = status(admin, "Threads_created")
    for _ in range(5):
        connect().close()                                                            # 캐시된 스레드를 재사용 → Threads_created 그대로
    assert status(admin, "Threads_created") == created
    many = [connect() for _ in range(size + 5)]                                      # 캐시보다 많이 열면 새로 만든다
    try:
        assert status(admin, "Threads_created") > created
    finally:
        for c in many:
            c.close()


def test_background_threads(admin):
    names = {r[0] for r in q(admin, "SELECT DISTINCT NAME FROM performance_schema.threads WHERE TYPE = 'BACKGROUND'")}
    assert {"thread/sql/main", "thread/sql/signal_handler", "thread/innodb/io_write_thread", "thread/innodb/io_read_thread", "thread/innodb/io_ibuf_thread",
            "thread/innodb/page_flush_coordinator_thread", "thread/innodb/srv_purge_thread", "thread/innodb/srv_worker_thread",
            "thread/innodb/log_writer_thread", "thread/innodb/log_flusher_thread", "thread/innodb/log_checkpointer_thread",
            "thread/innodb/log_files_governor_thread", "thread/innodb/srv_master_thread", "thread/innodb/dict_stats_thread",
            "thread/innodb/buf_dump_thread", "thread/mysqlx/acceptor_network"} <= names
    assert "thread/sql/replica_io" not in names and "thread/sql/replica_sql" not in names   # 소스엔 receiver/applier 가 없다
    assert q1(admin, "SELECT count(*) FROM performance_schema.threads WHERE NAME = 'thread/innodb/log_writer_thread'") == 1
    n = var(admin, "innodb_read_io_threads", "GLOBAL")
    assert q1(admin, "SELECT count(*) FROM performance_schema.threads WHERE NAME = 'thread/innodb/io_read_thread'") == n == 24   # 기본값이 코어 수(48)/2 로 자동 조절된다


# ---- 스토리지 엔진 ----

def test_storage_engines_are_plugins(admin, db, conn):
    eng = {r["Engine"]: r for r in rows(admin, "SHOW ENGINES")}
    assert eng["InnoDB"]["Support"] == "DEFAULT" and eng["InnoDB"]["Transactions"] == "YES" and eng["InnoDB"]["XA"] == "YES"
    assert eng["MyISAM"]["Transactions"] == "NO" and eng["MEMORY"]["Support"] == "YES"
    assert {"CSV", "ARCHIVE", "BLACKHOLE", "PERFORMANCE_SCHEMA", "MRG_MYISAM"} <= set(eng)
    assert eng["FEDERATED"]["Support"] == "NO"
    assert var(admin, "default_storage_engine", "GLOBAL") == "InnoDB"
    run(conn, "CREATE TABLE t_inno (id INT PRIMARY KEY)")
    run(conn, "CREATE TABLE t_myisam (id INT PRIMARY KEY) ENGINE=MyISAM")
    run(conn, "CREATE TABLE t_mem (id INT PRIMARY KEY) ENGINE=MEMORY")
    engines = dict(q(conn, "SELECT TABLE_NAME, ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s", (db,)))
    assert engines == {"t_inno": "InnoDB", "t_myisam": "MyISAM", "t_mem": "MEMORY"}
    files = sorted(docker_exec("sh", "-c", f"ls {DATADIR}/{db}").stdout.split())
    import re
    assert [re.sub(r"_\d+\.sdi$", "_N.sdi", f) for f in files] == ["t_inno.ibd", "t_mem_N.sdi", "t_myisam.MYD", "t_myisam.MYI", "t_myisam_N.sdi"]
    # InnoDB 는 .ibd 하나(SDI 가 안에 있다), MyISAM 은 데이터/인덱스 + 별도 .sdi, MEMORY 는 데이터 파일 없이 .sdi 만
    # 엔진 플러그인 목록
    plugins = {r["PLUGIN_NAME"]: r for r in rows(admin, "SELECT PLUGIN_NAME, PLUGIN_TYPE, LOAD_OPTION FROM information_schema.PLUGINS")}
    assert plugins["InnoDB"]["PLUGIN_TYPE"] == "STORAGE ENGINE" and plugins["InnoDB"]["LOAD_OPTION"] == "FORCE"
    assert plugins["rpl_semi_sync_source"]["LOAD_OPTION"] == "ON" and plugins["clone"]["PLUGIN_TYPE"] == "CLONE"   # learn.cnf 의 plugin-load-add


# ---- 설정 층 ----

def test_variable_sources(admin):
    r = {x["VARIABLE_NAME"]: x for x in rows(admin, """SELECT VARIABLE_NAME, VARIABLE_SOURCE, VARIABLE_PATH FROM performance_schema.variables_info
           WHERE VARIABLE_NAME IN ('server_id','innodb_buffer_pool_size','skip_name_resolve','max_connections','join_buffer_size','datadir')""")}
    # 옵션 파일에서 온 값은 EXPLICIT(--defaults-file) 이 아니라 GLOBAL(전역 옵션 파일 /etc/my.cnf 와 그 !includedir) 이다
    assert r["server_id"]["VARIABLE_SOURCE"] == "GLOBAL" and r["server_id"]["VARIABLE_PATH"] == "/etc/mysql/conf.d/learn.cnf"
    assert r["skip_name_resolve"]["VARIABLE_SOURCE"] == "GLOBAL" and r["skip_name_resolve"]["VARIABLE_PATH"] == "/etc/my.cnf"
    assert r["datadir"]["VARIABLE_SOURCE"] == "GLOBAL"
    assert r["join_buffer_size"]["VARIABLE_SOURCE"] == "COMPILED" and r["join_buffer_size"]["VARIABLE_PATH"] == ""
    assert var(admin, "innodb_buffer_pool_size", "GLOBAL") == 256 * 1024 * 1024
    srcs = {x[0] for x in q(admin, "SELECT DISTINCT VARIABLE_SOURCE FROM performance_schema.variables_info")}
    assert srcs <= {"COMPILED", "GLOBAL", "DYNAMIC", "PERSISTED"}                     # EXPLICIT/EXTRA/LOGIN/SERVER/USER/COMMAND_LINE 은 이 구성엔 없다


def test_set_global_affects_new_sessions_only(admin):
    a, b = connect(), None
    try:
        assert var(a, "sort_buffer_size") == 262144                                  # 컴파일 기본 256KB
        run(admin, "SET GLOBAL sort_buffer_size = 524288")
        assert var(a, "sort_buffer_size") == 262144                                  # 이미 열린 세션은 옛 값
        b = connect()
        assert var(b, "sort_buffer_size") == 524288                                  # 새 세션부터 반영
        run(a, "SET SESSION sort_buffer_size = 1048576")
        assert var(a, "sort_buffer_size") == 1048576 and var(b, "sort_buffer_size") == 524288
        src = q1(admin, "SELECT VARIABLE_SOURCE FROM performance_schema.variables_info WHERE VARIABLE_NAME = 'sort_buffer_size'")
        assert src == "DYNAMIC"                                                      # SET GLOBAL 로 바뀐 값은 DYNAMIC (재시작하면 사라진다)
    finally:
        run(admin, "SET GLOBAL sort_buffer_size = DEFAULT")
        a.close()
        if b:
            b.close()


def test_set_persist_writes_mysqld_auto_cnf(admin):
    auto = f"{DATADIR}/mysqld-auto.cnf"
    before = docker_exec("sh", "-c", f"cat {auto} 2>/dev/null || echo '{{}}'").stdout
    try:
        run(admin, "SET PERSIST max_connect_errors = 12345")
        data = json.loads(docker_exec("cat", auto).stdout)
        assert data["Version"] == 2 and "mysql_server" not in data                   # 8.0.26+ 형식 v2: mysql_dynamic_variables / mysql_static_variables
        entry = data["mysql_dynamic_variables"]["max_connect_errors"]
        assert entry["Value"] == "12345" and entry["Metadata"]["User"] == "root" and entry["Metadata"]["Host"] == ""
        r = rows(admin, "SELECT VARIABLE_SOURCE, VARIABLE_PATH FROM performance_schema.variables_info WHERE VARIABLE_NAME = 'max_connect_errors'")[0]
        assert r["VARIABLE_SOURCE"] == "DYNAMIC" and r["VARIABLE_PATH"] == ""         # 지금 세션에서 바꾼 것이라 DYNAMIC; PERSISTED 는 재기동 뒤 (아래 테스트)
        assert var(admin, "max_connect_errors", "GLOBAL") == 12345
        assert q(admin, "SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.persisted_variables WHERE VARIABLE_NAME = 'max_connect_errors'") == [("max_connect_errors", "12345")]
        # 읽기 전용(재시작 필요) 변수는 SET PERSIST 가 거부되고 PERSIST_ONLY 만 된다
        with pytest.raises(errors.DatabaseError, match="read only variable"):
            run(admin, "SET PERSIST innodb_buffer_pool_instances = 2")
        run(admin, "SET PERSIST_ONLY innodb_buffer_pool_instances = 2")
        assert var(admin, "innodb_buffer_pool_instances", "GLOBAL") == 1               # 지금 값은 그대로 (다음 기동에 적용)
        assert "innodb_buffer_pool_instances" in json.loads(docker_exec("cat", auto).stdout)["mysql_static_variables"]
    finally:
        run(admin, "RESET PERSIST IF EXISTS max_connect_errors")
        run(admin, "RESET PERSIST IF EXISTS innodb_buffer_pool_instances")
        run(admin, "SET GLOBAL max_connect_errors = DEFAULT")
    data = json.loads(docker_exec("cat", auto).stdout)
    assert "max_connect_errors" not in data.get("mysql_dynamic_variables", {}) and "mysql_static_variables" not in data
    assert var(admin, "max_connect_errors", "GLOBAL") == 100


# ---- 시스템 스키마 ----

def test_system_schemas(admin):
    schemas = {r[0] for r in q(admin, "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA")}
    assert {"mysql", "information_schema", "performance_schema", "sys"} <= schemas
    # information_schema 테이블은 데이터 사전 위의 SYSTEM VIEW 다 (8.0+: .frm 없음, mysql.ibd 안의 DD 테이블)
    assert q1(admin, "SELECT TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'TABLES'") == "SYSTEM VIEW"
    assert q1(admin, "SELECT count(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'performance_schema' AND ENGINE <> 'PERFORMANCE_SCHEMA'") == 0
    mysql_tables = {r[0] for r in q(admin, "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'mysql'")}
    assert {"user", "db", "tables_priv", "innodb_table_stats", "innodb_index_stats", "slave_master_info", "slave_relay_log_info",
            "gtid_executed", "slow_log", "general_log", "time_zone", "plugin", "component"} <= mysql_tables
    assert "tables" not in mysql_tables                                              # DD 테이블(mysql.tables 등) 은 숨겨져 있다
    with pytest.raises(errors.DatabaseError, match="3554.*Access to data dictionary table 'mysql.tables' is rejected"):
        q(admin, "SELECT * FROM mysql.tables LIMIT 1")
    assert q1(admin, "SELECT sys_version FROM sys.version") is not None
    assert q1(admin, "SELECT count(*) FROM mysql.slow_log") is not None            # log_output=TABLE
    assert q1(admin, "SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'mysql' AND TABLE_NAME = 'slow_log'") == "CSV"


def test_data_directory_layout(admin):
    files = set(docker_exec("sh", "-c", f"ls -a {DATADIR}").stdout.split())
    assert {"mysql.ibd", "ibdata1", "undo_001", "undo_002", "#innodb_redo", "#innodb_temp", "binlog.index", "binlog.000001",
            "auto.cnf", "ib_buffer_pool", "#ib_16384_0.dblwr", "#ib_16384_1.dblwr", "mysql", "sys", "performance_schema"} <= files
    assert "ib_logfile0" not in files                                                # 8.0.30+ 는 #innodb_redo/ 아래 #ib_redoN 파일
    redo = docker_exec("sh", "-c", f"ls {DATADIR}/#innodb_redo").stdout.split()
    assert all(f.startswith("#ib_redo") for f in redo) and len(redo) == 32           # 32 개 파일 (일부 _tmp) 가 capacity 를 나눠 가진다
    uuid_ = docker_exec("sh", "-c", f"grep server-uuid {DATADIR}/auto.cnf").stdout.split("=")[1].strip()
    assert uuid_ == var(admin, "server_uuid", "GLOBAL")
    # information_schema 로 보는 테이블스페이스 파일
    ts = dict(q(admin, "SELECT NAME, SPACE_TYPE FROM information_schema.INNODB_TABLESPACES WHERE SPACE_TYPE <> 'Single'"))
    assert ts == {"mysql": "General", "innodb_temporary": "System", "innodb_undo_001": "Undo", "innodb_undo_002": "Undo"}   # 시스템(ibdata1, space 0) 은 안 보인다
    paths = {p for _, p in q(admin, "SELECT SPACE, PATH FROM information_schema.INNODB_DATAFILES")}
    assert {"ibdata1", "./undo_001", "./undo_002"} <= paths and not any("mysql.ibd" in p for p in paths)


# ---- sql_mode ----

def test_sql_mode_strict_rejects_bad_values(conn):
    assert var(conn, "sql_mode") == "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"
    run(conn, "CREATE TABLE t_mode (id INT PRIMARY KEY, n INT, s VARCHAR(3))")
    with pytest.raises(errors.DatabaseError, match="1366.*Incorrect integer value: 'abc'"):   # HY000 → DatabaseError (DataError 가 아니다)
        run(conn, "INSERT INTO t_mode VALUES (1, 'abc', 'x')")
    with pytest.raises(errors.DataError, match="1406.*Data too long"):                       # 22001 → DataError
        run(conn, "INSERT INTO t_mode VALUES (1, 1, 'toolong')")
    assert q(conn, "SELECT id, n FROM t_mode GROUP BY id") == []                      # PK 로 GROUP BY 하면 n 은 함수 종속이라 ONLY_FULL_GROUP_BY 통과
    with pytest.raises(errors.ProgrammingError, match="1055.*not functionally dependent"):   # ONLY_FULL_GROUP_BY
        q(conn, "SELECT id, n FROM t_mode GROUP BY n")
    loose = connect(conn.database, get_warnings=True)
    try:
        run(loose, "SET SESSION sql_mode = ''")                                      # connect(sql_mode="") 는 빈 문자열이라 무시된다
        assert var(loose, "sql_mode") == ""
        with pytest.warns(UserWarning, match="1366"):                                # get_warnings=True 면 파이썬 경고도 낸다
            cur = run(loose, "INSERT INTO t_mode VALUES (2, 'abc', 'toolong')")       # 비 strict: 경고만 내고 0 / 'too' 로 자른다
        w = cur.warnings
        assert [x[1] for x in w] == [1366, 1265]
        assert q(loose, "SELECT n, s FROM t_mode WHERE id = 2") == [(0, "too")]
        assert q1(loose, "SELECT 1/0") is None                                        # 나누기 0 은 모드와 상관없이 SELECT 에선 NULL
    finally:
        loose.close()
    assert q1(conn, "SELECT 1/0") is None


# ---- Connector/Python ----

def test_connector_binds_client_side_unless_prepared(admin, conn):
    assert mysql.connector.HAVE_CEXT is True                                          # C 확장(libmysqlclient) 이 기본
    assert type(conn).__name__ == "CMySQLConnection"
    prep_before = status(admin, "Com_stmt_prepare")
    with conn.cursor() as cur:
        cur.execute("SELECT %s + %s, %s", (1, 2, "it's"))
        assert cur.fetchall() == [(3, "it's")]
        assert cur.statement == "SELECT 1 + 2, 'it\\'s'"                             # 클라이언트가 값을 이스케이프해 문자열로 끼워 넣는다
    assert status(admin, "Com_stmt_prepare") == prep_before                           # 서버 PREPARE 없음
    # 그래서 psycopg 와 달리 SET 같은 유틸리티 문장에도 %s 가 된다
    with conn.cursor() as cur:
        cur.execute("SET SESSION sql_select_limit = %s", (5,))
        cur.execute("SELECT @@sql_select_limit")
        assert cur.fetchall() == [(5,)]
        cur.execute("SET SESSION sql_select_limit = DEFAULT")
    # prepared=True 면 서버측 PREPARE (COM_STMT_PREPARE, ? 자리표시자)
    with conn.cursor(prepared=True) as cur:
        cur.execute("SELECT ? + ?", (1, 2))
        assert cur.fetchall() == [(3,)]
        assert status(admin, "Com_stmt_prepare") == prep_before + 1
        assert status(admin, "Prepared_stmt_count") >= 1
        cur.execute("SET SESSION sql_select_limit = ?", (5,))                        # MySQL 은 SET 도 PREPARE 할 수 있다 (PostgreSQL 과 다름)
        cur.execute("SELECT @@sql_select_limit")
        assert cur.fetchall() == [(5,)]
        cur.execute("SET SESSION sql_select_limit = DEFAULT")
    # 식별자는 어느 쪽으로도 바인딩 못 한다 (클라이언트측은 따옴표가 붙고, 서버측은 ? 가 식별자 자리에 못 온다)
    run(conn, "CREATE TABLE t_bind (id INT PRIMARY KEY)")
    with conn.cursor() as cur, pytest.raises(errors.ProgrammingError, match="1064"):
        cur.execute("SELECT * FROM %s", ("t_bind",))
    with conn.cursor(prepared=True) as cur, pytest.raises(errors.ProgrammingError, match="1064"):
        cur.execute("SELECT * FROM ?", ("t_bind",))


def test_connector_autocommit_default_off(db):
    a = mysql.connector.connect(host=HOST, port=PORT, user="root", password=PASSWORD, database=db)   # 커넥터 기본 autocommit=False
    b = connect(db)
    try:
        assert var(a, "autocommit") == 0 and var(b, "autocommit") == 1               # 서버 기본은 ON 인데 커넥터가 세션에서 끈다
        assert var(a, "autocommit", "GLOBAL") == 1
        run(b, "CREATE TABLE t_ac (id INT PRIMARY KEY)")
        run(a, "INSERT INTO t_ac VALUES (1)")
        assert q1(b, "SELECT count(*) FROM t_ac") == 0                               # 커밋 전엔 남이 못 본다
        st = q1(b, "SELECT trx_state FROM information_schema.INNODB_TRX WHERE trx_mysql_thread_id = %s", (a.connection_id,))
        assert st == "RUNNING"                                                       # 열린 트랜잭션
        a.commit()
        assert q1(b, "SELECT count(*) FROM t_ac") == 1
        # INNODB_TRX 같은 InnoDB information_schema 테이블은 0.1초 캐시라 커밋 직후엔 아직 보일 수 있다
        wait_for(lambda: q1(b, "SELECT count(*) FROM information_schema.INNODB_TRX WHERE trx_mysql_thread_id = %s", (a.connection_id,)) == 0, timeout=5)
        run(a, "INSERT INTO t_ac VALUES (2)")
        a.rollback()
        assert q1(b, "SELECT count(*) FROM t_ac") == 1
        # DDL 은 암시적 커밋
        run(a, "INSERT INTO t_ac VALUES (3)")
        run(a, "CREATE TABLE t_ac2 (id INT)")
        assert q1(b, "SELECT count(*) FROM t_ac") == 2
    finally:
        a.close(); b.close()


def test_connector_unbuffered_cursor_must_be_consumed(conn):
    with conn.cursor() as cur:                                                       # 기본 buffered=False
        cur.execute("SELECT 1 UNION SELECT 2")
        assert cur.fetchone() == (1,)
        with pytest.raises(errors.InternalError, match="Unread result found"):
            cur.execute("SELECT 3")
        assert cur.fetchall() == [(2,)]
    with conn.cursor(buffered=True) as cur:                                          # buffered=True 면 실행 때 전부 받아 둔다
        cur.execute("SELECT 1 UNION SELECT 2")
        assert cur.rowcount == 2
        cur.execute("SELECT 3")
        assert cur.fetchall() == [(3,)]


def test_connector_multi_statements_and_nextset(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT 1; SELECT 2, 3")                                         # 9.x: multi 인자 없이 여러 문장, nextset() 으로 넘어간다
        assert cur.fetchall() == [(1,)]
        assert cur.nextset() is True
        assert cur.fetchall() == [(2, 3)]
        assert cur.nextset() is None


def test_connector_warnings_need_get_warnings(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT 1/0")
        cur.fetchall()
        assert cur.warnings is None                                           # get_warnings=False(기본) 면 안 가져온다
    conn.get_warnings = True
    try:
        with conn.cursor() as cur, pytest.warns(UserWarning, match="1365"):
            cur.execute("SELECT 1/0")
            cur.fetchall()
            assert cur.warnings == [("Warning", 1365, "Division by 0")]
    finally:
        conn.get_warnings = False


def test_pymysql_is_also_client_side(admin, db):
    p = pymysql.connect(host=HOST, port=PORT, user="root", password=PASSWORD, database=db)
    try:
        with p.cursor() as cur:
            cur.execute("SELECT @@autocommit")
            assert cur.fetchone() == (0,)                                            # PyMySQL 도 기본 autocommit=False → SET AUTOCOMMIT=0 을 보낸다
            before = status(admin, "Com_stmt_prepare")
            cur.execute("SELECT %s + %s", (1, 2))
            assert cur.fetchone() == (3,) and status(admin, "Com_stmt_prepare") == before
            assert cur.mogrify("SELECT %s", ("it's",)) == "SELECT 'it\\'s'"
    finally:
        p.close()


# ---- 재기동 (모듈 연결이 끊기므로 마지막) ----

def test_restart_keeps_persisted_and_drops_set_global(admin):
    """learn.cnf 의 long_query_time=0.5 를 PERSIST 로 덮고, max_connect_errors 는 SET GLOBAL 만 한 뒤 재기동한다."""
    assert var(admin, "long_query_time", "GLOBAL") == 0.5
    run(admin, "SET PERSIST long_query_time = 2")
    run(admin, "SET GLOBAL max_connect_errors = 777")
    admin.close()
    compose("restart", "mysql")
    wait_server()
    c = connect()
    try:
        r = {x["VARIABLE_NAME"]: x for x in rows(c, "SELECT VARIABLE_NAME, VARIABLE_SOURCE, VARIABLE_PATH FROM performance_schema.variables_info WHERE VARIABLE_NAME IN ('long_query_time','max_connect_errors')")}
        assert var(c, "long_query_time", "GLOBAL") == 2.0                               # mysqld-auto.cnf 가 설정 파일 뒤에 읽혀 이긴다
        assert r["long_query_time"] == {"VARIABLE_NAME": "long_query_time", "VARIABLE_SOURCE": "PERSISTED", "VARIABLE_PATH": f"{DATADIR}/mysqld-auto.cnf"}
        assert var(c, "max_connect_errors", "GLOBAL") == 100 and r["max_connect_errors"]["VARIABLE_SOURCE"] == "COMPILED"   # SET GLOBAL 은 사라졌다
        run(c, "RESET PERSIST IF EXISTS long_query_time")
        run(c, "SET GLOBAL long_query_time = 0.5")
        assert q1(c, "SELECT VARIABLE_SOURCE FROM performance_schema.variables_info WHERE VARIABLE_NAME = 'long_query_time'") == "DYNAMIC"
    finally:
        c.close()
