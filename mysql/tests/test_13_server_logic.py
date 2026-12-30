"""notes/13-server-logic.md 의 증거. INSERT 변형(ODKU/REPLACE/IGNORE 의 affected rows 와 AUTO_INCREMENT 소모, 새 행 alias, FOUND_ROWS 플래그, LAST_INSERT_ID(expr)), 저장 함수/프로시저(1418, DETERMINISTIC,
multi result set, DEFINER, binlog 엔 호출 결과 행만), 트리거(BEFORE/AFTER, PRECEDES, SIGNAL 로 거부, 레플리카에선 행 이벤트만 적용), 이벤트 스케줄러(레플리카 REPLICA_SIDE_DISABLED, 일회성은 자동 삭제),
뷰(MERGE/TEMPTABLE 실행 계획, 갱신 가능 여부, WITH CHECK OPTION, 열 삭제 뒤 1356, DEFINER/INVOKER), PREPARE(세션 전용, max_prepared_stmt_count, DDL 도 가능), CTE/윈도우/LATERAL, 다중 문장 플래그,
GET DIAGNOSTICS/SIGNAL, GET_LOCK, 쿼리 속성(component_query_attributes), JSON Duality View(문서 INSERT/UPDATE/DELETE 가 기반 테이블로 분해, etag, 단일 문서, PK 갱신 금지)."""
import time

import mysql.connector
import pymysql
import pytest
from mysql.connector import errors
from mysql.connector.constants import ClientFlag

from conftest import HOST, PASSWORD, PORT, REPLICA_PORT, USER, connect, q, q1, run, server_available, var, wait_for


def call(conn, sql):
    """CALL 의 결과 집합을 전부 읽는다 (안 읽으면 연결이 'not available')."""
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


def affected(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    n = cur.rowcount
    cur.close()
    return n


def binlog_events(conn, f, kinds):
    return [(e[2], e[5]) for e in q(conn, f"SHOW BINLOG EVENTS IN '{f}'") if e[2] in kinds]


@pytest.fixture(scope="module")
def tables(conn, db):
    run(conn, "SET SESSION information_schema_stats_expiry = 0")
    run(conn, "CREATE TABLE u (id INT PRIMARY KEY AUTO_INCREMENT, k VARCHAR(10) UNIQUE, v INT)")
    run(conn, "CREATE TABLE audit (id INT PRIMARY KEY AUTO_INCREMENT, what VARCHAR(50), at DATETIME(6) DEFAULT NOW(6))")
    run(conn, "CREATE TABLE base (id INT PRIMARY KEY, grp INT, v INT, INDEX (grp))")
    run(conn, "INSERT INTO base VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30)")


def test_insert_variants_affected_rows_and_auto_increment(conn, db, tables):
    auto_inc = lambda: q1(conn, "SELECT AUTO_INCREMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'u'", (db,))
    assert affected(conn, "INSERT INTO u (k, v) VALUES ('a', 1)") == 1
    assert affected(conn, "INSERT INTO u (k, v) VALUES ('a', 2) AS new ON DUPLICATE KEY UPDATE v = new.v") == 2                  # 갱신되면 2
    assert affected(conn, "INSERT INTO u (k, v) VALUES ('a', 2) AS new ON DUPLICATE KEY UPDATE v = new.v") == 0                  # 값이 같으면 0
    run(conn, "INSERT INTO u (k, v) VALUES ('a', 2) ON DUPLICATE KEY UPDATE v = VALUES(v)")
    assert q(conn, "SHOW WARNINGS")[0][1] == 1287                                                                                # VALUES() 는 deprecated → alias
    assert auto_inc() == 5                                                                                                       # 충돌한 INSERT 도 AUTO_INCREMENT 를 소모했다 (lock_mode 2)
    assert affected(conn, "INSERT INTO u (k, v) VALUES ('b', 3)") == 1 and q1(conn, "SELECT id FROM u WHERE k = 'b'") == 5
    assert affected(conn, "REPLACE INTO u (k, v) VALUES ('a', 9)") == 2                                                          # DELETE + INSERT → id 가 바뀐다
    assert q(conn, "SELECT id, v FROM u WHERE k = 'a'") == [(6, 9)]
    assert affected(conn, "INSERT IGNORE INTO u (k, v) VALUES ('a', 10)") == 0 and q(conn, "SHOW WARNINGS")[0][1] == 1062         # 오류가 경고로
    run(conn, "FLUSH BINARY LOGS")
    f = q(conn, "SHOW BINARY LOG STATUS")[0][0]
    run(conn, "REPLACE INTO u (k, v) VALUES ('b', 4)")
    run(conn, "INSERT INTO u (k, v) VALUES ('b', 5) ON DUPLICATE KEY UPDATE v = 5")
    assert [e[0] for e in binlog_events(conn, f, {"Write_rows", "Update_rows", "Delete_rows"})] == ["Update_rows", "Update_rows"]   # 둘 다 ROW 로그엔 Update_rows (PK 만 바뀌면 REPLACE 도 UPDATE 로 기록)
    run(conn, "INSERT INTO u (k, v) VALUES ('b', 6) ON DUPLICATE KEY UPDATE v = 6, id = LAST_INSERT_ID(id)")
    assert q1(conn, "SELECT LAST_INSERT_ID()") == q1(conn, "SELECT id FROM u WHERE k = 'b'")                                       # 갱신된 행의 id 를 돌려받는 관용구
    found = mysql.connector.connect(host=HOST, port=PORT, user=USER, password=PASSWORD, database=db, autocommit=True, client_flags=[ClientFlag.FOUND_ROWS])
    assert affected(found, "UPDATE u SET v = v WHERE k = 'a'") == 1 and affected(conn, "UPDATE u SET v = v WHERE k = 'a'") == 0   # 기본은 "바뀐 행", FOUND_ROWS 는 "매치한 행"
    found.close()


def test_stored_routines_and_binlog(conn, db, tables):
    assert var(conn, "log_bin_trust_function_creators", "GLOBAL") == 0
    with pytest.raises(errors.DatabaseError, match="1418.*none of DETERMINISTIC, NO SQL, or READS SQL DATA"):
        run(conn, "CREATE FUNCTION f1(x INT) RETURNS INT RETURN x * 2")                                                          # binlog 가 켜져 있으면 특성 선언 필수
    run(conn, "CREATE FUNCTION f2(x INT) RETURNS INT DETERMINISTIC RETURN x * 2")
    run(conn, "CREATE FUNCTION cnt() RETURNS INT READS SQL DATA RETURN (SELECT count(*) FROM base)")
    assert q1(conn, "SELECT f2(21)") == 42 and q1(conn, "SELECT cnt()") == 3
    run(conn, "CREATE PROCEDURE p1(IN n INT, OUT total INT) BEGIN DECLARE i INT DEFAULT 0; SET total = 0; "
              "WHILE i < n DO SET total = total + i; SET i = i + 1; END WHILE; SELECT 'first' AS rs; SELECT 'second' AS rs; END")
    assert call(conn, "CALL p1(5, @t)") == [[("first",)], [("second",)]] and q1(conn, "SELECT @t") == 10                          # 결과 집합 여러 개 + OUT
    assert q(conn, "SELECT ROUTINE_NAME, ROUTINE_TYPE, IS_DETERMINISTIC, SQL_DATA_ACCESS, SECURITY_TYPE FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = %s ORDER BY 1", (db,)) == \
        [("cnt", "FUNCTION", "NO", "READS SQL DATA", "DEFINER"), ("f2", "FUNCTION", "YES", "CONTAINS SQL", "DEFINER"), ("p1", "PROCEDURE", "NO", "CONTAINS SQL", "DEFINER")]
    run(conn, "CREATE DEFINER = 'nobody'@'%' PROCEDURE p2() SELECT 1")
    assert q(conn, "SHOW WARNINGS")[0][1] == 1449                                                                                # 없는 DEFINER 는 Note 만 (SET_ANY_DEFINER 권한)
    run(conn, "FLUSH BINARY LOGS")
    f = q(conn, "SHOW BINARY LOG STATUS")[0][0]
    run(conn, "CREATE PROCEDURE ins() INSERT INTO u (k, v) VALUES (concat('p', floor(rand() * 1e9)), 1)")
    run(conn, "CALL ins()")
    ev = binlog_events(conn, f, {"Query", "Write_rows"})
    assert ev[0][1].startswith(f"use `{db}`; CREATE DEFINER=`root`@`%` PROCEDURE") and ev[1][1] == "BEGIN" and ev[2][0] == "Write_rows"   # CALL 자체는 없고 결과 행만 (ROW)
    assert len(ev) == 3
    run(conn, "CREATE USER 'lim13'@'%' IDENTIFIED BY 'lim13pw'")
    run(conn, f"GRANT EXECUTE ON {db}.* TO 'lim13'@'%'")
    try:
        lim = connect(db, user="lim13", password="lim13pw")
        assert q1(lim, "SELECT cnt()") == 3                                                                                      # SECURITY DEFINER: base 에 SELECT 권한이 없어도 된다
        with pytest.raises(errors.ProgrammingError, match="1142"):
            q(lim, "SELECT count(*) FROM base")
        lim.close()
    finally:
        run(conn, "DROP USER 'lim13'@'%'")


def test_triggers(conn, db, tables):
    run(conn, "CREATE TRIGGER u_bi BEFORE INSERT ON u FOR EACH ROW SET NEW.v = IFNULL(NEW.v, -1)")
    run(conn, "CREATE TRIGGER u_ai AFTER INSERT ON u FOR EACH ROW INSERT INTO audit (what) VALUES (concat('ins ', NEW.k))")
    run(conn, "CREATE TRIGGER u_ai2 AFTER INSERT ON u FOR EACH ROW PRECEDES u_ai INSERT INTO audit (what) VALUES (concat('first ', NEW.k))")
    run(conn, "CREATE TRIGGER u_bu BEFORE UPDATE ON u FOR EACH ROW IF NEW.v < 0 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'v must be >= 0', MYSQL_ERRNO = 5001; END IF")
    run(conn, "FLUSH BINARY LOGS")
    f = q(conn, "SHOW BINARY LOG STATUS")[0][0]
    run(conn, "INSERT INTO u (k) VALUES ('trg')")
    assert q(conn, "SELECT v FROM u WHERE k = 'trg'") == [(-1,)]                                                                 # BEFORE 가 NEW 를 고친다
    assert [r[0] for r in q(conn, "SELECT what FROM audit ORDER BY id")] == ["first trg", "ins trg"]                             # PRECEDES 로 순서 지정
    assert q(conn, "SELECT TRIGGER_NAME, ACTION_ORDER FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = %s AND ACTION_TIMING = 'AFTER' ORDER BY 2", (db,)) == [("u_ai2", 1), ("u_ai", 2)]
    with pytest.raises(errors.DatabaseError, match="5001 \\(45000\\): v must be >= 0"):
        run(conn, "UPDATE u SET v = -5 WHERE k = 'trg'")                                                                        # SIGNAL 로 문장을 거부
    assert q1(conn, "SELECT v FROM u WHERE k = 'trg'") == -1
    ev = binlog_events(conn, f, {"Table_map", "Write_rows"})
    assert [e[0] for e in ev] == ["Table_map", "Table_map", "Table_map", "Write_rows", "Write_rows"]                             # 트리거가 쓴 audit 행도 같은 트랜잭션의 행 이벤트
    assert ev[0][1].endswith(f"({db}.u)") and ev[1][1].endswith(f"({db}.audit)")
    if server_available(REPLICA_PORT):
        rep = connect(port=REPLICA_PORT)
        try:
            assert q1(rep, "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, 30)", (q1(conn, "SELECT @@global.gtid_executed"),)) == 0
            assert q1(rep, f"SELECT count(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = '{db}'") == 4             # 트리거 정의는 복제되지만
            assert q(rep, f"SELECT what, at FROM {db}.audit ORDER BY id") == q(conn, "SELECT what, at FROM audit ORDER BY id")  # 레플리카는 행 이벤트를 적용할 뿐 다시 실행하지 않는다 (NOW(6) 가 같다)
        finally:
            rep.close()
    assert var(conn, "enable_cascade_triggers", "GLOBAL") == 0                                                                   # 9.7+: FK 캐스케이드로 지워진 행의 트리거 (기본 OFF)


def test_event_scheduler(conn, db, tables):
    assert var(conn, "event_scheduler", "GLOBAL") == "ON"
    assert q1(conn, "SELECT count(*) FROM information_schema.PROCESSLIST WHERE USER = 'event_scheduler'") == 1
    run(conn, "FLUSH BINARY LOGS")
    f = q(conn, "SHOW BINARY LOG STATUS")[0][0]
    run(conn, "CREATE EVENT ev1 ON SCHEDULE EVERY 1 SECOND DO INSERT INTO audit (what) VALUES ('event')")
    assert wait_for(lambda: q1(conn, "SELECT count(*) FROM audit WHERE what = 'event'") >= 2, 10, what="event ran")
    assert q(conn, "SELECT STATUS, INTERVAL_VALUE, INTERVAL_FIELD, ON_COMPLETION FROM information_schema.EVENTS WHERE EVENT_SCHEMA = %s", (db,)) == [("ENABLED", "1", "SECOND", "NOT PRESERVE")]
    run(conn, "DROP EVENT ev1")
    run(conn, "CREATE EVENT once ON SCHEDULE AT CURRENT_TIMESTAMP + INTERVAL 1 SECOND DO INSERT INTO audit (what) VALUES ('once')")
    assert wait_for(lambda: q1(conn, "SELECT count(*) FROM audit WHERE what = 'once'") == 1, 10, what="once ran")
    assert wait_for(lambda: q(conn, "SELECT EVENT_NAME FROM information_schema.EVENTS WHERE EVENT_SCHEMA = %s", (db,)) == [], 5)                 # 일회성은 끝나면 삭제 (NOT PRESERVE)
    run(conn, "CREATE EVENT keep ON SCHEDULE AT CURRENT_TIMESTAMP + INTERVAL 1 SECOND ON COMPLETION PRESERVE DO SELECT 1")
    assert wait_for(lambda: q(conn, "SELECT STATUS FROM information_schema.EVENTS WHERE EVENT_SCHEMA = %s AND EVENT_NAME = 'keep'", (db,)) == [("DISABLED",)], 10)
    ev = binlog_events(conn, f, {"Query"})
    assert any(e[1].startswith(f"use `{db}`; CREATE DEFINER=`root`@`%` EVENT ev1") for e in ev)
    assert any(e[1].startswith(f"use `{db}`; DROP EVENT IF EXISTS`{db}`.`once`") for e in ev)                                    # 서버가 지운 일회성 이벤트도 binlog 에 DROP 으로
    if server_available(REPLICA_PORT):
        rep = connect(port=REPLICA_PORT)
        try:
            assert q1(rep, "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, 30)", (q1(conn, "SELECT @@global.gtid_executed"),)) == 0
            assert q(rep, f"SELECT STATUS FROM information_schema.EVENTS WHERE EVENT_SCHEMA = '{db}'") == [("REPLICA_SIDE_DISABLED",)]   # 레플리카에선 안 돈다 (승격 때 ENABLE 필요)
            assert var(rep, "event_scheduler", "GLOBAL") == "ON"
        finally:
            rep.close()


def test_views_merge_temptable_updatable_and_security(conn, db, tables):
    run(conn, "CREATE VIEW v_merge AS SELECT id, v FROM base WHERE grp = 1")
    run(conn, "CREATE VIEW v_temp AS SELECT grp, sum(v) s FROM base GROUP BY grp")
    run(conn, "CREATE VIEW v_chk AS SELECT id, grp, v FROM base WHERE grp = 1 WITH CHECK OPTION")
    run(conn, "CREATE ALGORITHM = TEMPTABLE VIEW v_forced AS SELECT id, v FROM base")
    plan = q(conn, "EXPLAIN FORMAT=TREE SELECT * FROM v_merge WHERE v > 5")[0][0]
    assert "Index lookup on base using grp (grp = 1)" in plan and "Materialize" not in plan                                       # MERGE: 뷰 조건이 기반 테이블 인덱스로
    plan = q(conn, "EXPLAIN FORMAT=TREE SELECT * FROM v_temp WHERE s > 5")[0][0]
    assert "Table scan on v_temp" in plan and "Materialize" in plan and "Group aggregate" in plan                                 # 집계 뷰는 임시 테이블로 구체화
    assert q(conn, "SELECT TABLE_NAME, IS_UPDATABLE FROM information_schema.VIEWS WHERE TABLE_SCHEMA = %s ORDER BY 1", (db,)) == \
        [("v_chk", "YES"), ("v_forced", "NO"), ("v_merge", "YES"), ("v_temp", "NO")]
    assert affected(conn, "UPDATE v_merge SET v = 11 WHERE id = 1") == 1
    with pytest.raises(errors.DatabaseError, match="1288.*not updatable"):
        run(conn, "UPDATE v_temp SET s = 0")
    with pytest.raises(errors.DatabaseError, match="1369.*CHECK OPTION failed"):
        run(conn, "UPDATE v_chk SET grp = 2 WHERE id = 1")                                                                      # 뷰 밖으로 나가는 갱신 거부
    run(conn, "INSERT INTO v_merge (id, v) VALUES (9, 90)")
    assert q(conn, "SELECT grp FROM base WHERE id = 9") == [(None,)]                                                             # CHECK OPTION 이 없으면 조건 밖 행도 들어간다 (뷰에서 안 보임)
    run(conn, "ALTER TABLE base ADD COLUMN tmp INT")
    run(conn, "CREATE VIEW v_tmp AS SELECT tmp FROM base")
    run(conn, "ALTER TABLE base DROP COLUMN tmp")
    with pytest.raises(errors.DatabaseError, match="1356.*references invalid table"):
        q(conn, "SELECT * FROM v_tmp")                                                                                          # 뷰는 열 삭제를 막지 않고 깨진다
    assert q(conn, "CHECK TABLE v_tmp")[-1][3] == "Corrupt"
    run(conn, "CREATE SQL SECURITY INVOKER VIEW v_inv AS SELECT id FROM base")
    run(conn, "CREATE USER 'lim13'@'%' IDENTIFIED BY 'lim13pw'")
    run(conn, f"GRANT SELECT ON {db}.v_merge TO 'lim13'@'%'")
    run(conn, f"GRANT SELECT ON {db}.v_inv TO 'lim13'@'%'")
    try:
        lim = connect(db, user="lim13", password="lim13pw")
        assert q1(lim, "SELECT count(*) FROM v_merge") == 2                                                                      # DEFINER(root) 권한으로 base 를 읽는다
        with pytest.raises(errors.DatabaseError, match="1356"):
            q(lim, "SELECT count(*) FROM v_inv")                                                                                # INVOKER 는 호출자에게 base 권한이 있어야
        lim.close()
    finally:
        run(conn, "DROP USER 'lim13'@'%'")


def test_prepared_statements(conn, db, tables):
    run(conn, "PREPARE s FROM 'SELECT ? + ?'")
    run(conn, "SET @x = 1, @y = 2")
    assert q(conn, "EXECUTE s USING @x, @y") == [(3.0,)]
    assert q(conn, "SELECT STATEMENT_NAME, SQL_TEXT, COUNT_EXECUTE FROM performance_schema.prepared_statements_instances "
                   "WHERE OWNER_THREAD_ID = (SELECT THREAD_ID FROM performance_schema.threads WHERE PROCESSLIST_ID = CONNECTION_ID())") == [("s", "SELECT ? + ?", 1)]
    with pytest.raises(errors.ProgrammingError, match="1243.*Unknown prepared statement handler"):
        other = connect(db)
        try:
            q(other, "EXECUTE s USING @x, @y")                                                                                  # 세션 전용
        finally:
            other.close()
    run(conn, "PREPARE ddl FROM 'CREATE TABLE prep_t (id INT)'")
    run(conn, "EXECUTE ddl")                                                                                                     # DDL 도 PREPARE 된다 (식별자 자리는 ? 불가)
    with pytest.raises(errors.ProgrammingError, match="1064"):
        run(conn, "PREPARE bad FROM 'SELECT * FROM ?'")
    assert var(conn, "max_prepared_stmt_count", "GLOBAL") == 16382
    run(conn, "SET GLOBAL max_prepared_stmt_count = 3")
    try:
        run(conn, "PREPARE p3 FROM 'SELECT 3'")
        with pytest.raises(errors.DatabaseError, match="1461.*max_prepared_stmt_count"):
            run(conn, "PREPARE p4 FROM 'SELECT 4'")                                                                              # 서버 전체 한도 (연결 풀 + PREPARE 누수 주의)
    finally:
        run(conn, "SET GLOBAL max_prepared_stmt_count = 16382")
        run(conn, "DEALLOCATE PREPARE s")
        run(conn, "DEALLOCATE PREPARE ddl")
        run(conn, "DEALLOCATE PREPARE p3")
    before = int(q(conn, "SHOW GLOBAL STATUS LIKE 'Com_stmt_prepare'")[0][1])
    c = connect(db)
    cur = c.cursor(prepared=True)
    cur.execute("SELECT id, v FROM base WHERE id = %s", (1,))
    assert cur.fetchall() == [(1, 11)]
    cur.close()
    c.close()
    assert int(q(conn, "SHOW GLOBAL STATUS LIKE 'Com_stmt_prepare'")[0][1]) == before + 1                                        # connector 의 prepared=True 는 서버 측 바이너리 프로토콜


def test_cte_window_lateral_multi_statements_user_variables(conn, db, tables):
    assert q(conn, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 5) "
                   "SELECT i, sum(i) OVER (ORDER BY i), lag(i) OVER (ORDER BY i), ntile(2) OVER (ORDER BY i) FROM n") == \
        [(1, 1, None, 1), (2, 3, 1, 1), (3, 6, 2, 1), (4, 10, 3, 2), (5, 15, 4, 2)]
    assert q(conn, "SELECT b.grp, t.id FROM (SELECT DISTINCT grp FROM base WHERE grp IS NOT NULL) b, "
                   "LATERAL (SELECT id FROM base WHERE grp = b.grp ORDER BY v DESC LIMIT 1) t ORDER BY 1") == [(1, 2), (2, 3)]   # 그룹별 top-1
    plain = pymysql.connect(host=HOST, port=PORT, user=USER, password=PASSWORD, database=db)
    with pytest.raises(pymysql.err.ProgrammingError, match="1064.*near 'SELECT 2'"):
        plain.cursor().execute("SELECT 1; SELECT 2")                                                                            # 서버는 CLIENT_MULTI_STATEMENTS 없이는 거부 (SQL 인젝션 완화)
    plain.close()
    assert call(conn, "SET @a = 5; SELECT @a; SELECT @a * 2") == [[(5,)], [(10,)]]                                               # mysql-connector 26.10(C ext) 은 그 플래그를 기본으로 켠다 → 결과 집합을 nextset 으로 다 읽어야 한다
    leak = connect(db)
    cur = leak.cursor()
    cur.execute("SELECT 1; SELECT 2")
    cur.fetchall()
    with pytest.raises((errors.InternalError, errors.OperationalError), match="Unread result found|Connection not available"):
        q(leak, "SELECT 3")                                                                                                     # 첫 결과만 읽고 두 번째를 남기면 다음 쿼리가 실패
    leak.close()
    run(conn, "SET @s = '10'")
    assert q(conn, "SELECT @s + 1, @s = 10, @undefined IS NULL") == [(11.0, 1, 1)]                                               # 세션 변수: 문자열도 산술 변환, 미정의는 NULL


def test_diagnostics_signal_and_named_locks(conn, db, tables):
    run(conn, "CREATE PROCEDURE diag() BEGIN DECLARE CONTINUE HANDLER FOR SQLEXCEPTION BEGIN GET DIAGNOSTICS CONDITION 1 @errno = MYSQL_ERRNO, @msg = MESSAGE_TEXT; END; "
              "INSERT INTO base (id, grp, v) VALUES (1, 0, 0); SELECT 'continued' AS after_error; END")
    assert call(conn, "CALL diag()") == [[("continued",)]]                                                                       # CONTINUE HANDLER 가 오류를 삼키고 진행
    assert q(conn, "SELECT @errno, @msg") == [(1062, "Duplicate entry '1' for key 'base.PRIMARY'")]
    with pytest.raises(errors.DatabaseError, match="5002 \\(45000\\): custom"):
        run(conn, "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'custom', MYSQL_ERRNO = 5002")
    other = connect(db)
    assert q1(conn, "SELECT GET_LOCK('learn', 0)") == 1 and q1(other, "SELECT GET_LOCK('learn', 0)") == 0                        # 이름 잠금: 서버 전역, 세션 소유
    assert q(other, "SELECT IS_USED_LOCK('learn') = CONNECTION_ID(), IS_FREE_LOCK('learn')") == [(0, 0)]
    assert q(conn, "SELECT OBJECT_TYPE, OBJECT_NAME, LOCK_TYPE FROM performance_schema.metadata_locks WHERE OBJECT_TYPE = 'USER LEVEL LOCK'") == [("USER LEVEL LOCK", "learn", "EXCLUSIVE")]
    assert q1(conn, "SELECT RELEASE_LOCK('learn')") == 1 and q1(other, "SELECT GET_LOCK('learn', 0)") == 1
    other.close()
    assert wait_for(lambda: q1(conn, "SELECT IS_FREE_LOCK('learn')") == 1, 5)                                                    # 연결이 끊기면 풀린다


def test_query_attributes(conn, db, tables):
    if not q(conn, "SELECT 1 FROM mysql.component WHERE component_urn = 'file://component_query_attributes'"):
        run(conn, "INSTALL COMPONENT 'file://component_query_attributes'")
    c = connect(db)
    cur = c.cursor()
    cur.add_attribute("trace_id", "abc-123")
    cur.execute("SELECT mysql_query_attribute_string('trace_id'), mysql_query_attribute_string('none')")
    assert cur.fetchall() == [("abc-123", None)]                                                                                 # 프로토콜 수준 메타데이터 (SQL 텍스트를 안 바꾼다)
    cur.close()
    c.close()


def test_json_duality_view(conn, db, tables):
    run(conn, "CREATE TABLE customers (customer_id INT PRIMARY KEY, name VARCHAR(100))")
    run(conn, "CREATE TABLE orders (order_id INT PRIMARY KEY, customer_id INT, product VARCHAR(100), amount DECIMAL(10,2), FOREIGN KEY (customer_id) REFERENCES customers (customer_id))")
    run(conn, """CREATE JSON DUALITY VIEW customer_orders_dv AS
                 SELECT JSON_DUALITY_OBJECT( WITH (INSERT, UPDATE, DELETE)
                     '_id': customer_id, 'customer_name': name,
                     'orders': (SELECT JSON_ARRAYAGG(JSON_DUALITY_OBJECT( WITH (INSERT, UPDATE, DELETE) 'order_id': order_id, 'product': product, 'amount': amount))
                                FROM orders WHERE orders.customer_id = customers.customer_id))
                 FROM customers""")
    assert q1(conn, "SELECT TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'customer_orders_dv'", (db,)) == "VIEW"
    assert [r[0] for r in q(conn, "SELECT REFERENCED_TABLE_NAME FROM information_schema.JSON_DUALITY_VIEW_TABLES WHERE TABLE_SCHEMA = %s ORDER BY 1", (db,))] == ["customers", "orders"]
    assert affected(conn, """INSERT INTO customer_orders_dv VALUES ('{"_id": 1, "customer_name": "Alice", "orders": [
                             {"order_id": 1, "product": "Laptop", "amount": 1299.99}, {"order_id": 2, "product": "Mouse", "amount": 19.99}]}')""") == 3   # 문서 하나 → 기반 행 3개
    assert q(conn, "SELECT * FROM customers") == [(1, "Alice")] and q1(conn, "SELECT count(*) FROM orders") == 2
    doc = q1(conn, "SELECT data FROM customer_orders_dv")
    assert '"customer_name": "Alice"' in doc and '"etag"' in doc                                                                 # _metadata.etag 로 낙관적 잠금
    run(conn, "UPDATE orders SET amount = 1 WHERE order_id = 1")
    assert q1(conn, "SELECT data->>'$.orders[0].amount' FROM customer_orders_dv") == "1.00"                                       # 기반 테이블 변경이 바로 보인다 (뷰)
    assert affected(conn, """UPDATE customer_orders_dv SET data = '{"_id": 1, "customer_name": "Alice2", "orders": [{"order_id": 1, "product": "Laptop", "amount": 699.99}]}'
                             WHERE data->'$._id' = 1""") == 3
    assert q(conn, "SHOW WARNINGS")[0][1] == 6493                                                                                # ETAG missing (etag 없이 덮어쓰면 경고)
    assert q(conn, "SELECT * FROM customers") == [(1, "Alice2")] and q(conn, "SELECT order_id FROM orders") == [(1,)]           # 문서에서 빠진 주문은 삭제됐다
    with pytest.raises(errors.DatabaseError, match="6482.*Multiple object insert"):
        run(conn, """INSERT INTO customer_orders_dv VALUES ('{"_id": 2, "customer_name": "B", "orders": []}'), ('{"_id": 3, "customer_name": "C", "orders": []}')""")
    with pytest.raises(errors.DatabaseError, match="6496.*Cannot update primary key"):
        run(conn, """UPDATE customer_orders_dv SET data = '{"_id": 9, "customer_name": "Alice2", "orders": []}' WHERE data->'$._id' = 1""")
    run(conn, "CREATE JSON DUALITY VIEW ro_dv AS SELECT JSON_DUALITY_OBJECT('_id': customer_id, 'customer_name': name) FROM customers")
    with pytest.raises(errors.DatabaseError, match="6490.*Missing INSERT tag"):
        run(conn, """INSERT INTO ro_dv VALUES ('{"_id": 7, "customer_name": "X"}')""")                                           # 태그 없는 뷰는 읽기 전용
    with pytest.raises(errors.DatabaseError, match="6457.*WHERE clause is not supported with root object"):
        run(conn, "CREATE JSON DUALITY VIEW bad_dv AS SELECT JSON_DUALITY_OBJECT('_id': customer_id) FROM customers WHERE customer_id > 1")
    assert affected(conn, "DELETE FROM customer_orders_dv WHERE data->'$._id' = 1") == 2 and q1(conn, "SELECT count(*) FROM customers") == 0
