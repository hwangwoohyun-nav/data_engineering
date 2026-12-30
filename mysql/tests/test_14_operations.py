"""notes/14-operations.md 의 증거. performance_schema(instrument/consumer 토글, digest, stage, 파일 I/O, sys 뷰), 슬로우 로그(TABLE+FILE), PROCESSLIST/KILL QUERY vs KILL, 사용자/권한(validate_password,
비밀번호 만료, FAILED_LOGIN_ATTEMPTS 잠금, 역할과 SET DEFAULT ROLE, partial_revokes, 동적 권한, REQUIRE SSL, caching_sha2 첫 접속엔 TLS 나 RSA 공개키), 연결 한도(1040, CONNECTION_ADMIN 예비 1개),
SET PERSIST/mysqld-auto.cnf/RESET PERSIST, 오류 로그(error_log 테이블, verbosity, JSON sink, dragnet 필터), Health Monitor 컴포넌트, 백업 3종(mysqldump --single-transaction --source-data /
mysqlsh util dump-schemas·load-dump / CLONE LOCAL) 과 binlog 재생 PITR 로 DROP 된 테이블 복구, CHECK/ANALYZE(히스토그램)/mysqlcheck, 상태 변수 델타."""
import re
import threading
import time

import mysql.connector
import pytest
from mysql.connector import errors

from conftest import HOST, PASSWORD, PORT, connect, docker_exec, docker_logs, q, q1, run, var, wait_for

PW = "Ops14-Str0ng!pw"


def call(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    sets = []
    while True:
        if cur.description:
            sets.append(cur.fetchall())
        if not cur.nextset():
            break
    cur.close()
    return sets


def sh(cmd):
    r = docker_exec("sh", "-c", cmd, check=False)
    return r.returncode, r.stdout + r.stderr


def try_connect(**kw):
    try:
        mysql.connector.connect(host=HOST, port=PORT, **kw).close()
        return None
    except errors.Error as e:
        return e.errno


@pytest.fixture(scope="module")
def t(conn, db):
    run(conn, "CREATE TABLE s (id INT PRIMARY KEY, v INT)")
    run(conn, "INSERT INTO s VALUES (1, 1), (2, 2)")


@pytest.fixture
def user(admin):
    run(admin, f"CREATE USER 'ops14'@'%' IDENTIFIED BY '{PW}'")
    yield "ops14"
    run(admin, "DROP USER IF EXISTS 'ops14'@'%'")


def test_performance_schema_instruments_consumers_digest_stages_and_file_io(conn, db, t):
    n, enabled = q(conn, "SELECT count(*), sum(ENABLED = 'YES') FROM performance_schema.setup_instruments")[0]
    assert n > 1000 and enabled < n
    consumers = dict(q(conn, "SELECT NAME, ENABLED FROM performance_schema.setup_consumers"))
    assert consumers["statements_digest"] == "YES" and consumers["events_stages_current"] == "NO"                                # 기본: 문장 digest ON, stage OFF
    for _ in range(5):
        q(conn, "SELECT * FROM s WHERE v = 1")
    assert q(conn, "SELECT DIGEST_TEXT, COUNT_STAR, SUM_ROWS_EXAMINED FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME = %s AND DIGEST_TEXT LIKE 'SELECT * FROM `s` WHERE%%'", (db,)) == \
        [("SELECT * FROM `s` WHERE `v` = ?", 5, 10)]                                                                            # 리터럴을 ? 로 정규화한 digest 별 집계
    assert q(conn, "SELECT query, exec_count, full_scan FROM sys.statement_analysis WHERE db = %s AND query LIKE 'SELECT * FROM `s` WHERE%%'", (db,)) == [("SELECT * FROM `s` WHERE `v` = ?", 5, "*")]
    assert q(conn, "SELECT rows_fetched, rows_inserted FROM sys.schema_table_statistics WHERE table_schema = %s AND table_name = 's'", (db,)) == [(10, 2)]
    run(conn, "UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' WHERE NAME LIKE 'events_stages%'")
    run(conn, "UPDATE performance_schema.setup_instruments SET ENABLED = 'YES', TIMED = 'YES' WHERE NAME LIKE 'stage/%'")
    try:
        q(conn, "SELECT count(*) FROM s")
        stages = [s[0] for s in q(conn, "SELECT EVENT_NAME FROM performance_schema.events_stages_history_long "
                                        "WHERE THREAD_ID = (SELECT THREAD_ID FROM performance_schema.threads WHERE PROCESSLIST_ID = CONNECTION_ID()) ORDER BY EVENT_ID DESC LIMIT 8")]
        assert {"stage/sql/executing", "stage/sql/optimizing", "stage/sql/statistics"} <= set(stages)                           # 켠 뒤부터 문장의 단계가 기록된다 (런타임 토글, 재시작 없음)
    finally:
        run(conn, "UPDATE performance_schema.setup_consumers SET ENABLED = 'NO' WHERE NAME LIKE 'events_stages%'")
        run(conn, "UPDATE performance_schema.setup_instruments SET ENABLED = 'NO', TIMED = 'NO' WHERE NAME LIKE 'stage/%'")
    io = dict((r[0], r[1]) for r in q(conn, "SELECT EVENT_NAME, COUNT_WRITE FROM performance_schema.file_summary_by_event_name WHERE EVENT_NAME IN ('wait/io/file/innodb/innodb_log_file', 'wait/io/file/sql/binlog')"))
    assert io["wait/io/file/innodb/innodb_log_file"] > 1000 and io["wait/io/file/sql/binlog"] > 1000
    assert q1(conn, "SELECT COUNT_WRITE FROM performance_schema.file_summary_by_instance WHERE FILE_NAME = %s", (f"/var/lib/mysql/{db}/s.ibd",)) >= 1   # 파일(테이블) 별 I/O
    assert q1(conn, "SELECT event_name FROM sys.memory_global_by_current_bytes LIMIT 1") == "memory/innodb/buf_buf_pool"
    assert call(conn, "CALL sys.ps_truncate_all_tables(FALSE)")[0][0][0].startswith("Truncated")                                 # 요약 테이블 리셋


def test_slow_query_log_table_and_file(conn, db, t):
    assert q(conn, "SELECT @@slow_query_log, @@long_query_time, @@log_output, @@log_slow_extra") == [(1, 0.5, "FILE,TABLE", 1)]
    marker = f"sleep_{db}"
    q(conn, f"SELECT sleep(0.6) AS {marker}")
    row = q(conn, f"SELECT query_time, rows_examined, db FROM mysql.slow_log WHERE sql_text LIKE '%{marker}%' ORDER BY start_time DESC LIMIT 1")
    assert row and row[0][0].total_seconds() >= 0.6 and row[0][2] == db                                                         # log_output=TABLE → mysql.slow_log (CSV 엔진)
    q(conn, "SELECT 1")
    rc, out = sh(f"grep -B 3 '{marker}' /var/lib/mysql/mysql-slow.log | tail -4")
    assert re.search(r"Query_time: 0\.6\d+", out) and "Thread_id" in out and "Bytes_sent" in out                                 # log_slow_extra: 파일엔 Bytes_sent 등 추가 필드
    assert sh("mysqldumpslow -s t -t 1 /var/lib/mysql/mysql-slow.log")[1].find("perl") >= 0                                      # 이 이미지엔 perl 이 없어 mysqldumpslow 를 못 쓴다


def test_processlist_kill_query_vs_kill(conn, db, t):
    victim = connect(db)
    vid = q1(victim, "SELECT CONNECTION_ID()")
    result = {}

    def long_query():
        try:
            q(victim, "SELECT sleep(30)")
            result["r"] = "done"
        except errors.Error as e:
            result["r"] = e.errno

    th = threading.Thread(target=long_query)
    th.start()
    assert wait_for(lambda: q(conn, "SELECT COMMAND, STATE, INFO FROM information_schema.PROCESSLIST WHERE ID = %s", (vid,)) == [("Query", "User sleep", "SELECT sleep(30)")], 5)
    assert q1(conn, "SELECT current_statement FROM sys.session WHERE conn_id = %s", (vid,)) == "SELECT sleep(30)"
    run(conn, f"KILL QUERY {vid}")
    th.join()
    assert result["r"] == "done" and q(victim, "SELECT 1") == [(1,)]                                                             # KILL QUERY: 문장만 중단 (sleep 은 1 을 돌려주며 끝남), 연결은 산다
    th = threading.Thread(target=long_query)
    th.start()
    wait_for(lambda: q1(conn, "SELECT count(*) FROM information_schema.PROCESSLIST WHERE ID = %s AND STATE = 'User sleep'", (vid,)) == 1, 5)
    run(conn, f"KILL {vid}")
    th.join()
    assert result["r"] == 2013                                                                                                    # KILL: 연결 종료 → 클라이언트는 Lost connection
    with pytest.raises(errors.OperationalError):
        q(victim, "SELECT 1")
    assert wait_for(lambda: q1(conn, "SELECT count(*) FROM information_schema.PROCESSLIST WHERE ID = %s", (vid,)) == 0, 5)


def test_password_policy_expiry_lock_and_ssl(admin, user):
    if not q(admin, "SELECT 1 FROM mysql.component WHERE component_urn = 'file://component_validate_password'"):
        run(admin, "INSTALL COMPONENT 'file://component_validate_password'")
    assert q(admin, "SELECT @@validate_password.policy, @@validate_password.length") == [("MEDIUM", 8)]
    with pytest.raises(errors.DatabaseError, match="1819.*does not satisfy the current policy"):
        run(admin, "CREATE USER 'weak14'@'%' IDENTIFIED BY 'abc'")
    run(admin, f"ALTER USER 'ops14'@'%' PASSWORD EXPIRE INTERVAL 90 DAY FAILED_LOGIN_ATTEMPTS 3 PASSWORD_LOCK_TIME 1")
    assert try_connect(user="ops14", password="wrong") == 1045
    assert try_connect(user="ops14", password="wrong") == 1045
    assert try_connect(user="ops14", password="wrong") == 3955                                                                   # 3번째 실패에 계정 잠금 (1일)
    assert try_connect(user="ops14", password=PW) == 3955                                                                        # 맞는 비밀번호도 거부
    run(admin, "ALTER USER 'ops14'@'%' ACCOUNT UNLOCK")
    assert try_connect(user="ops14", password=PW) is None
    run(admin, "ALTER USER 'ops14'@'%' REQUIRE SSL")
    assert try_connect(user="ops14", password=PW, ssl_disabled=True) == 1045                                                     # 평문 접속은 Access denied
    c = connect(user="ops14", password=PW)
    assert q(c, "SHOW SESSION STATUS LIKE 'Ssl_cipher'")[0][1].startswith("TLS_")
    c.close()
    run(admin, "ALTER USER 'ops14'@'%' PASSWORD EXPIRE")
    assert try_connect(user="ops14", password=PW) == 1862                                                                        # 만료 처리를 못 하는 클라이언트는 접속 거부
    cli = f"mysql -h 127.0.0.1 -uops14 -p'{PW}' --connect-expired-password"
    assert "ERROR 1820" in sh(f"{cli} -e 'SELECT 1' 2>&1 | grep -v Warning")[1]                                                 # sandbox 모드: 접속은 되지만 비밀번호 변경 외엔 1820
    assert sh(f"{cli} -N -e \"SET PASSWORD = '{PW}2'; SELECT 1\" 2>&1 | grep -v Warning")[1].strip() == "1"                      # 바꾸면 그 세션부터 풀린다
    assert try_connect(user="ops14", password=PW + "2") is None


def test_caching_sha2_first_connection_needs_tls_or_rsa_key(admin, user):
    assert q1(admin, "SELECT plugin FROM mysql.user WHERE user = 'ops14'") == "caching_sha2_password"
    cli = f"mysql -h 127.0.0.1 --protocol=TCP -uops14 -p'{PW}' --ssl-mode=DISABLED -N"
    tail = "2>&1 | grep -v Warning"
    assert "Authentication requires secure connection" in sh(f"{cli} -e 'SELECT 1' {tail}")[1]                                   # 첫 접속: 평문 + 공개키 없음 → 거부
    assert sh(f"{cli} --get-server-public-key -e 'SELECT 1' {tail}")[1].strip() == "1"                                            # RSA 공개키로 비밀번호를 암호화해 전송
    assert sh(f"{cli} -e 'SELECT 1' {tail}")[1].strip() == "1"                                                                   # 이후엔 서버 캐시(SHA2 빠른 인증) 로 평문도 된다
    run(admin, "FLUSH PRIVILEGES")
    assert "Authentication requires secure connection" in sh(f"{cli} -e 'SELECT 1' {tail}")[1]                                   # FLUSH PRIVILEGES 가 캐시를 비운다
    assert q(admin, "SHOW GLOBAL STATUS LIKE 'Caching_sha2_password_rsa_public_key'")[0][1].startswith("-----BEGIN PUBLIC KEY-----")


def test_roles_partial_revokes_and_dynamic_privileges(admin, user):
    run(admin, "CREATE ROLE 'r_reader14'")
    try:
        run(admin, "GRANT SELECT ON *.* TO 'r_reader14'")
        run(admin, "GRANT 'r_reader14' TO 'ops14'@'%'")
        c = connect(user="ops14", password=PW)
        assert q1(c, "SELECT CURRENT_ROLE()") == "NONE"
        with pytest.raises(errors.ProgrammingError, match="1142"):
            q(c, "SELECT count(*) FROM mysql.user")                                                                              # 부여된 역할은 활성화 전엔 효과 없음
        run(c, "SET ROLE ALL")
        assert q1(c, "SELECT count(*) FROM mysql.user") >= 6
        c.close()
        run(admin, "SET DEFAULT ROLE ALL TO 'ops14'@'%'")
        c = connect(user="ops14", password=PW)
        assert q1(c, "SELECT CURRENT_ROLE()") == "`r_reader14`@`%`"
        c.close()
        assert var(admin, "partial_revokes", "GLOBAL") == 0
        with pytest.raises(errors.ProgrammingError, match="1141.*no such grant"):
            run(admin, "REVOKE SELECT ON mysql.* FROM 'ops14'@'%'")                                                              # 전역 권한의 일부는 기본으론 못 뺀다
        run(admin, "GRANT SELECT ON *.* TO 'ops14'@'%'")
        run(admin, "SET GLOBAL partial_revokes = ON")
        run(admin, "REVOKE SELECT ON mysql.* FROM 'ops14'@'%'")
        assert ("REVOKE SELECT ON `mysql`.* FROM `ops14`@`%`",) in q(admin, "SHOW GRANTS FOR 'ops14'@'%'")
        c = connect(user="ops14", password=PW)
        with pytest.raises(errors.ProgrammingError, match="1142"):
            q(c, "SELECT count(*) FROM mysql.user")
        assert q1(c, "SELECT count(*) FROM information_schema.TABLES") > 100                                                     # mysql.* 만 빠졌다
        c.close()
        with pytest.raises(errors.DatabaseError, match="3896.*At least one partial revoke exists"):
            run(admin, "SET GLOBAL partial_revokes = OFF")                                                                       # 제한이 남아 있으면 못 끈다
        run(admin, "GRANT SELECT ON mysql.* TO 'ops14'@'%'")                                                                     # 되돌리는 법: 같은 범위를 다시 GRANT
        run(admin, "SET GLOBAL partial_revokes = OFF")
        dyn = {r[0] for r in q(admin, "SELECT PRIVILEGE_TYPE FROM information_schema.USER_PRIVILEGES WHERE GRANTEE = \"'root'@'%'\"")}
        assert {"SYSTEM_VARIABLES_ADMIN", "CONNECTION_ADMIN", "BACKUP_ADMIN", "REPLICATION_SLAVE_ADMIN", "ROLE_ADMIN"} <= dyn       # SUPER 대신 쪼개진 동적 권한
    finally:
        run(admin, "SET GLOBAL partial_revokes = OFF")
        run(admin, "DROP ROLE 'r_reader14'")


def test_max_connections_and_connection_admin_reserve(admin, user):
    n = int(q(admin, "SHOW GLOBAL STATUS LIKE 'Threads_connected'")[0][1])                                                       # 레플리카 2 + event_scheduler + 테스트 연결
    run(admin, f"SET GLOBAL max_connections = {n}")
    roots = []
    try:
        assert try_connect(user="ops14", password=PW) == 1040                                                                     # 일반 사용자: Too many connections
        roots.append(connect())                                                                                                   # CONNECTION_ADMIN(root) 에겐 예비 1 자리
        assert try_connect(user="root", password=PASSWORD) == 1040                                                                # 예비는 정확히 하나
        assert int(q(roots[0], "SHOW GLOBAL STATUS LIKE 'Connection_errors_max_connections'")[0][1]) >= 2
    finally:
        for c in roots:
            c.close()
        run(admin, "SET GLOBAL max_connections = 200")
    assert int(q(admin, "SHOW GLOBAL STATUS LIKE 'Max_used_connections'")[0][1]) >= n + 1


def test_set_persist_and_reset_persist(admin):
    assert var(admin, "max_connections", "GLOBAL") == 200
    run(admin, "SET PERSIST max_connections = 201")
    try:
        assert var(admin, "max_connections", "GLOBAL") == 201
        auto = docker_exec("cat", "/var/lib/mysql/mysqld-auto.cnf").stdout
        assert '"max_connections": {"Value": "201"' in auto and '"User": "root"' in auto                                         # datadir 의 JSON 파일에 누가 언제 바꿨는지
        assert q(admin, "SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.persisted_variables") == [("max_connections", "201")]
        assert q(admin, "SELECT VARIABLE_SOURCE, SET_USER FROM performance_schema.variables_info WHERE VARIABLE_NAME = 'max_connections'") == [("DYNAMIC", "root")]
        with pytest.raises(errors.DatabaseError, match="1238.*read only"):
            run(admin, "SET PERSIST innodb_page_size = 16384")                                                                   # 읽기 전용 변수는 PERSIST 불가
        run(admin, "SET PERSIST_ONLY skip_name_resolve = ON")                                                                    # PERSIST_ONLY: 파일에만 쓰고 다음 기동 때 적용
        assert var(admin, "skip_name_resolve", "GLOBAL") == 0 and "skip_name_resolve" in docker_exec("cat", "/var/lib/mysql/mysqld-auto.cnf").stdout
        run(admin, "RESET PERSIST skip_name_resolve")
    finally:
        run(admin, "RESET PERSIST max_connections")                                                                              # 파일에서만 지운다 (현재 값은 그대로)
        run(admin, "SET GLOBAL max_connections = 200")
    assert docker_exec("cat", "/var/lib/mysql/mysqld-auto.cnf").stdout.strip() == '{"Version": 2}'
    assert q(admin, "SELECT count(*) FROM performance_schema.persisted_variables") == [(0,)]


def test_error_log_table_verbosity_json_sink_and_dragnet_filter(admin):
    assert q(admin, "SELECT @@log_error, @@log_error_services, @@log_error_verbosity") == [("stderr", "log_filter_internal; log_sink_internal", 3)]
    try_connect(user="nouser14", password="x")
    row = q(admin, "SELECT PRIO, ERROR_CODE, SUBSYSTEM FROM performance_schema.error_log WHERE DATA LIKE '%nouser14%' ORDER BY LOGGED DESC LIMIT 1")
    assert row == [("Note", "MY-010926", "Server")]                                                                              # 오류 로그를 SQL 로 조회 (performance_schema.error_log)
    run(admin, "SET GLOBAL log_error_verbosity = 1")
    try:
        before = q1(admin, "SELECT count(*) FROM performance_schema.error_log WHERE DATA LIKE '%nouser14%'")
        try_connect(user="nouser14", password="x")
        time.sleep(0.3)
        assert q1(admin, "SELECT count(*) FROM performance_schema.error_log WHERE DATA LIKE '%nouser14%'") == before             # verbosity 1 = ERROR 만 (Note 인 접속 실패는 안 남는다)
    finally:
        run(admin, "SET GLOBAL log_error_verbosity = 3")
    run(admin, "INSTALL COMPONENT 'file://component_log_sink_json'")
    run(admin, "INSTALL COMPONENT 'file://component_log_filter_dragnet'")
    try:
        run(admin, "SET GLOBAL log_error_services = 'log_filter_internal; log_sink_internal; log_sink_json'")
        try_connect(user="nouser14", password="x")
        assert wait_for(lambda: [l for l in docker_logs("learn-mysql", tail=20).splitlines() if l.startswith("{") and '"err_code" : 10926' in l and "nouser14" in l], 5)   # log_error=stderr 라 JSON 도 stderr 로 (한 이벤트가 두 sink 에)
        run(admin, "SET GLOBAL log_error_services = 'log_filter_dragnet; log_sink_internal'")
        run(admin, "SET GLOBAL dragnet.log_error_filter_rules = 'IF err_code == MY-010926 THEN drop.'")
        before = q1(admin, "SELECT count(*) FROM performance_schema.error_log WHERE DATA LIKE '%nouser14%'")
        try_connect(user="nouser14", password="x")
        time.sleep(0.3)
        assert q1(admin, "SELECT count(*) FROM performance_schema.error_log WHERE DATA LIKE '%nouser14%'") == before             # 규칙으로 특정 이벤트만 버린다
    finally:
        run(admin, "SET GLOBAL log_error_services = 'log_filter_internal; log_sink_internal'")
        run(admin, "UNINSTALL COMPONENT 'file://component_log_sink_json'")
        run(admin, "UNINSTALL COMPONENT 'file://component_log_filter_dragnet'")


def test_health_monitor_component(admin):
    run(admin, "INSTALL COMPONENT 'file://component_health_monitor'")
    try:
        v = dict(q(admin, "SHOW GLOBAL VARIABLES LIKE 'health_monitor.%'"))
        assert v["health_monitor.disk_running"] == "ON" and v["health_monitor.memory_running"] == "ON" and v["health_monitor.system_sample_rate"] == "60"
        assert v["health_monitor.periodic_reporting"] == "OFF" and '"period" : 900' in v["health_monitor.periodic_report_definition"]   # 15분/60분 진단 보고서(오류 로그) 는 기본 OFF
        assert {r[0] for r in q(admin, "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'performance_schema' AND TABLE_NAME LIKE 'health%'")} == \
            {"health_block_device", "health_process_memory", "health_system_memory"}                                              # 컴포넌트가 p_s 테이블을 추가한다
        assert wait_for(lambda: [l for l in docker_logs("learn-mysql", tail=50).splitlines() if "[Health] Disk Collector: New Volume Detected" in l and "/var/lib/mysql/" in l], 20)
    finally:
        run(admin, "UNINSTALL COMPONENT 'file://component_health_monitor'")
    assert q1(admin, "SELECT count(*) FROM information_schema.TABLES WHERE TABLE_NAME LIKE 'health%'") == 0


def test_mysqldump_pitr_recovers_dropped_table(conn, db, t):
    run(conn, "CREATE TABLE pitr (id INT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(20))")
    run(conn, "INSERT INTO pitr (v) VALUES ('before1'), ('before2')")
    rc, out = sh(f"mysqldump -uroot -p\"$MYSQL_ROOT_PASSWORD\" --single-transaction --source-data=2 --set-gtid-purged=OFF {db} > /tmp/{db}.sql; grep 'CHANGE REPLICATION SOURCE' /tmp/{db}.sql")
    m = re.search(r"SOURCE_LOG_FILE='([^']+)', SOURCE_LOG_POS=(\d+)", out)
    assert m, out
    dump_file, dump_pos = m.group(1), int(m.group(2))                                                                           # 백업 시점의 binlog 좌표 (--source-data=2 는 주석으로)
    assert "SET @@GLOBAL.GTID_PURGED" in sh(f"mysqldump -uroot -p\"$MYSQL_ROOT_PASSWORD\" --single-transaction {db} 2>/dev/null | head -40")[1]   # 기본은 GTID_PURGED 를 넣어 레플리카 시드용
    run(conn, "INSERT INTO pitr (v) VALUES ('after1'), ('after2')")                                                             # 백업 뒤의 변경
    run(conn, "DROP TABLE pitr")                                                                                                 # 사고
    events = q(conn, f"SHOW BINLOG EVENTS IN '{dump_file}' FROM {dump_pos}")
    drop_pos = [e[1] for e in events if "DROP TABLE `pitr`" in e[5]][0]
    gtid_pos = [e[1] for e in events if e[2] == "Gtid" and e[4] <= drop_pos][-1]                                                 # DROP 트랜잭션의 GTID 이벤트 직전까지만 재생
    rc, out = sh(f"mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" {db} < /tmp/{db}.sql 2>&1 | grep -v Warning; "
                 f"mysqlbinlog --skip-gtids --start-position={dump_pos} --stop-position={gtid_pos} --database={db} /var/lib/mysql/{dump_file} | mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" 2>&1 | grep -v Warning; rm -f /tmp/{db}.sql")
    assert rc == 0 and out.strip() == "", out
    assert q(conn, "SELECT * FROM pitr") == [(1, "before1"), (2, "before2"), (3, "after1"), (4, "after2")]                        # 백업 + binlog 재생으로 DROP 직전 상태 복구
    assert q1(conn, "SELECT count(*) FROM s") == 2                                                                              # --database 필터 (다른 DB 이벤트 제외)


def test_mysqlsh_dump_load_and_upgrade_check(conn, db, t):
    rc, out = sh(f"rm -rf /tmp/{db}.dump; LC_ALL=C mysqlsh root:\"$MYSQL_ROOT_PASSWORD\"@localhost -- util dump-schemas {db} --outputUrl=/tmp/{db}.dump --threads=2 --consistent=true 2>&1 | tail -3; ls /tmp/{db}.dump")
    assert rc == 0 and f"{db}@s@@0.tsv.zst" in out and "@.done.json" in out                                                      # 테이블마다 메타(.json/.sql) + 청크 TSV(zstd)
    meta = sh(f"cat /tmp/{db}.dump/@.json")[1]
    assert '"consistent": true' in meta and '"bytesPerChunk": 64000000' in meta and '"tzUtc": true' in meta
    rc, out = sh(f"LC_ALL=C mysqlsh root:\"$MYSQL_ROOT_PASSWORD\"@localhost -- util load-dump /tmp/{db}.dump --schema={db}_copy --threads=2 2>&1 | tail -4; rm -rf /tmp/{db}.dump")
    assert rc == 0 and "0 warnings were reported" in out
    try:
        assert q(conn, f"SELECT * FROM {db}_copy.s") == [(1, 1), (2, 2)]                                                         # --schema 로 다른 이름에 적재
    finally:
        run(conn, f"DROP DATABASE {db}_copy")
    rc, out = sh("LC_ALL=C mysqlsh root:\"$MYSQL_ROOT_PASSWORD\"@localhost -- util check-for-server-upgrade 2>&1 | tail -2")
    assert "cannot check MySQL server instances for upgrade if they are at a version the same as or higher than the MySQL Shell version" in out   # 같은 버전의 Shell 로는 못 본다 (대상 버전의 Shell 필요)


def test_clone_local(conn, db, t):
    sh("rm -rf /tmp/clone14")
    run(conn, "CLONE LOCAL DATA DIRECTORY = '/tmp/clone14'")                                                                     # 실행 중인 서버의 물리 사본 (디렉터리는 없어야 하고 mysql 유저가 쓸 수 있어야)
    try:
        assert q(conn, "SELECT STATE, ERROR_NO FROM performance_schema.clone_status") == [("Completed", 0)]
        prog = {r[0]: r[1] for r in q(conn, "SELECT STAGE, STATE FROM performance_schema.clone_progress")}
        assert prog == {"DROP DATA": "Completed", "FILE COPY": "Completed", "PAGE COPY": "Completed", "REDO COPY": "Completed", "FILE SYNC": "Completed", "RESTART": "Not Started", "RECOVERY": "Not Started"}   # LOCAL 은 재시작/복구 단계가 없다
        files = sh("ls /tmp/clone14")[1].split()
        assert {"mysql.ibd", "ibdata1", "undo_001", "#innodb_redo", "#clone", db} <= set(files) and f"{db}" in files
        assert sh(f"ls /tmp/clone14/{db}")[1].split() == ["pitr.ibd", "s.ibd"]
        assert "mysql-bin" not in " ".join(files) and "binlog.000001" not in files                                              # binlog 는 복사하지 않는다 (좌표만 clone_status 에)
    finally:
        sh("rm -rf /tmp/clone14")
    with pytest.raises(errors.DatabaseError, match="1006.*Permission denied|errno: 13"):
        run(conn, "CLONE LOCAL DATA DIRECTORY = '/var/lib/mysql-clone14'")                                                       # mysqld 가 못 쓰는 경로


def test_check_analyze_histogram_mysqlcheck_and_status_deltas(conn, db, t):
    before = dict(q(conn, "SHOW GLOBAL STATUS LIKE 'Innodb_rows_%'"))
    run(conn, "INSERT INTO s VALUES (3, 3), (4, 4)")
    q(conn, "SELECT * FROM s")
    run(conn, "UPDATE s SET v = v + 1")
    run(conn, "DELETE FROM s WHERE id = 4")
    after = dict(q(conn, "SHOW GLOBAL STATUS LIKE 'Innodb_rows_%'"))
    delta = {k: int(after[k]) - int(before[k]) for k in after}
    assert delta["Innodb_rows_inserted"] == 2 and delta["Innodb_rows_updated"] == 4 and delta["Innodb_rows_deleted"] == 1 and delta["Innodb_rows_read"] >= 9   # 상태 변수는 누적이라 델타로 본다
    assert q(conn, "CHECK TABLE s")[0][2:] == ("status", "OK")
    assert q(conn, "ANALYZE TABLE s")[0][2:] == ("status", "OK")
    assert q(conn, "ANALYZE TABLE s UPDATE HISTOGRAM ON v WITH 4 BUCKETS")[0][3] == "Histogram statistics created for column 'v'."
    assert q(conn, "SELECT HISTOGRAM->>'$.\"histogram-type\"', JSON_LENGTH(HISTOGRAM->'$.buckets') FROM information_schema.COLUMN_STATISTICS WHERE SCHEMA_NAME = %s", (db,)) == [("singleton", 3)]   # 값 종류가 버킷 수보다 적으면 singleton
    rc, out = sh(f"mysqlcheck -uroot -p\"$MYSQL_ROOT_PASSWORD\" --check {db} 2>/dev/null")
    assert rc == 0 and f"{db}.s" in out and "OK" in out
