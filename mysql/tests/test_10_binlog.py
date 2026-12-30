"""notes/10-binlog.md 의 증거. binlog 파일/인덱스/설정, ROW 이벤트 구조(SHOW BINLOG EVENTS, mysqlbinlog DECODE-ROWS, 19바이트 헤더 직접 디코딩),
binlog_row_image MINIMAL, STATEMENT/MIXED, GTID 의미(롤백·빈 트랜잭션·건너뛰기·WAIT_FOR_EXECUTED_GTID_SET), binlog 캐시와 커밋 시점 기록,
sql_log_bin, DELETE 100만 행 vs TRUNCATE 크기, PURGE, mysql-replication(BinLogStreamReader) 으로 파이썬에서 읽기."""
import re
import struct

import pytest
from mysql.connector import errors
from pymysqlreplication import BinLogStreamReader
from pymysqlreplication.event import GtidEvent, QueryEvent, RowsQueryLogEvent, XidEvent
from pymysqlreplication.row_event import DeleteRowsEvent, TableMapEvent, UpdateRowsEvent, WriteRowsEvent

from conftest import HOST, PORT, REPLICA_PORT, connect, docker_exec, q, q1, read_file, run, status, var

MB = 1024 * 1024


def new_file(conn):
    run(conn, "FLUSH BINARY LOGS")
    return q(conn, "SHOW BINARY LOG STATUS")[0][0]


def pos(conn):
    return q(conn, "SHOW BINARY LOG STATUS")[0][1]


def events(conn, f, start=4):
    """(pos, type, end_pos, info) 목록."""
    return [(e[1], e[2], e[4], e[5]) for e in q(conn, f"SHOW BINLOG EVENTS IN '{f}' FROM {start}")]


def types(conn, f):
    return [e[1] for e in events(conn, f)][2:]                                                                            # Format_desc / Previous_gtids 뒤부터


def decode(f, *extra):
    return docker_exec("mysqlbinlog", "--base64-output=DECODE-ROWS", "-vv", *extra, f"/var/lib/mysql/{f}").stdout


def gtid_executed(conn):
    return q1(conn, "SELECT @@global.gtid_executed")


@pytest.fixture(scope="module")
def t(conn, db):
    run(conn, "CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(40), n INT)")
    run(conn, "SET SESSION cte_max_recursion_depth = 10000000")
    return "t"


def test_binlog_settings_files_and_index(conn, admin):
    g = {n: var(conn, n, "GLOBAL") for n in ("log_bin", "log_bin_basename", "binlog_format", "binlog_row_image", "binlog_row_metadata", "binlog_rows_query_log_events",
                                              "binlog_expire_logs_seconds", "binlog_cache_size", "max_binlog_size", "sync_binlog", "gtid_mode", "enforce_gtid_consistency",
                                              "binlog_checksum", "log_replica_updates", "binlog_transaction_compression")}
    assert g["log_bin"] == 1 and g["log_bin_basename"] == "/var/lib/mysql/binlog"
    assert (g["binlog_format"], g["binlog_row_image"], g["binlog_row_metadata"], g["binlog_rows_query_log_events"]) == ("ROW", "FULL", "FULL", 1)
    assert (g["binlog_expire_logs_seconds"], g["binlog_cache_size"], g["max_binlog_size"], g["sync_binlog"]) == (7 * 86400, 32768, 1024 * MB, 1)
    assert (g["gtid_mode"], g["enforce_gtid_consistency"], g["binlog_checksum"], g["log_replica_updates"], g["binlog_transaction_compression"]) == ("ON", "ON", "CRC32", 1, 0)
    f = new_file(conn)
    logs = [r[0] for r in q(conn, "SHOW BINARY LOGS")]
    index = docker_exec("cat", "/var/lib/mysql/binlog.index").stdout.split()
    assert index == [f"./{name}" for name in logs] and logs[-1] == f                                                          # binlog.index 가 파일 목록
    status_row = q(conn, "SHOW BINARY LOG STATUS")[0]
    assert status_row[0] == f and status_row[1] == 198 and status_row[4] == gtid_executed(conn)                               # 새 파일: Format_desc(123) + Previous_gtids 뒤 198
    raw = read_file(f"/var/lib/mysql/{f}")
    assert raw[:4] == b"\xfebin" and len(raw) == 198


def test_row_events_mysqlbinlog_and_raw_header(conn, db, t):
    f = new_file(conn)
    run(conn, "CREATE TABLE ddl_t (id INT PRIMARY KEY)")
    tx = connect(db, autocommit=False)
    run(tx, "INSERT INTO t (v, n) VALUES ('a', 1), ('b', 2)")
    run(tx, "UPDATE t SET n = 20 WHERE v = 'b'")
    run(tx, "DELETE FROM t WHERE v = 'a'")
    tx.commit()
    tx.close()
    ev = events(conn, f)
    assert [e[1] for e in ev] == ["Format_desc", "Previous_gtids", "Gtid", "Query", "Gtid", "Query", "Rows_query", "Table_map", "Write_rows", "Rows_query", "Table_map",
                                  "Update_rows", "Rows_query", "Table_map", "Delete_rows", "Xid"]
    assert re.search(r"CREATE TABLE ddl_t .* /\* xid=\d+ \*/", ev[3][3]) and ev[5][3] == "BEGIN"                             # DDL 은 Query 하나 (원자적, xid 포함), DML 은 BEGIN … Xid
    assert ev[6][3] == "# INSERT INTO t (v, n) VALUES ('a', 1), ('b', 2)" and f"({db}.t)" in ev[7][3]
    assert "STMT_END_F" in ev[8][3] and ev[15][3].startswith("COMMIT /* xid=")
    out = decode(f)
    assert "### INSERT INTO `%s`.`t`\n### SET\n###   @1=1 /* INT meta=0 nullable=0 is_null=0 */\n###   @2='a' /* VARSTRING(160) meta=160 nullable=1 is_null=0 */" % db in out
    assert "### UPDATE `%s`.`t`\n### WHERE\n###   @1=2" % db in out and "### SET\n###   @1=2 /* INT meta=0 nullable=0 is_null=0 */\n###   @2='b' /* VARSTRING(160) meta=160 nullable=1 is_null=0 */\n###   @3=20" in out   # FULL: 전후 이미지 전체
    assert "### DELETE FROM `%s`.`t`\n### WHERE\n###   @1=1" % db in out
    assert re.search(r"GTID\tlast_committed=1\tsequence_number=2\trbr_only=yes", out)                                       # 논리 시계 (11장 MTA 가 쓴다)
    meta = decode(f, "--print-table-metadata")
    assert "# Columns(`id` INT NOT NULL," in meta and "# Primary Key(id)" in meta                                             # binlog_row_metadata=FULL: Table_map 에 열 이름
    raw = read_file(f"/var/lib/mysql/{f}")
    p, parsed = 4, []
    while p < len(raw):
        ts, typ, server_id, size, end_pos, flags = struct.unpack("<IBIIIH", raw[p:p + 19])                                  # 19 바이트 공통 헤더
        parsed.append((typ, size, end_pos, server_id))
        p += size
    assert p == len(raw) and all(e[3] == 1 for e in parsed)
    assert [e[0] for e in parsed] == [15, 35, 33, 2, 33, 2, 29, 19, 30, 29, 19, 31, 29, 19, 32, 16]                           # FORMAT_DESCRIPTION, PREVIOUS_GTIDS, GTID, QUERY, …, WRITE_ROWS v2=30, UPDATE=31, DELETE=32, XID=16
    assert [e[2] for e in parsed] == [e[2] for e in ev]                                                                        # end_log_pos 가 SHOW BINLOG EVENTS 의 End_log_pos


def test_row_image_minimal_and_statement_mixed_formats(conn, db, t):
    f = new_file(conn)
    run(conn, "INSERT INTO t (v, n) VALUES ('d', 4)")
    run(conn, "SET SESSION binlog_row_image = MINIMAL")
    run(conn, "UPDATE t SET n = 40 WHERE v = 'd'")
    run(conn, "SET SESSION binlog_row_image = FULL")
    out = decode(f)
    i = out.rfind("### UPDATE")
    assert re.search(r"### WHERE\n###   @1=\d+ /\* INT[^\n]*\n### SET\n###   @3=40", out[i:])                                 # MINIMAL: WHERE 는 PK 만, SET 은 바뀐 열만
    assert "@2='d'" not in out[i:]
    run(conn, "SET SESSION binlog_format = STATEMENT")
    cur = conn.cursor()
    cur.execute("INSERT INTO t (v, n) VALUES (left(UUID(), 8), 6)")
    warn = q(conn, "SHOW WARNINGS")
    cur.close()
    assert warn[0][1] == 1592 and "unsafe" in warn[0][2].lower()                                                              # 비결정 함수는 경고만 하고 문장을 그대로 남긴다
    run(conn, "SET SESSION binlog_format = MIXED")
    run(conn, "INSERT INTO t (v, n) VALUES ('m', 7)")
    run(conn, "INSERT INTO t (v, n) VALUES (left(UUID(), 8), 8)")
    run(conn, "SET SESSION binlog_format = ROW")
    assert types(conn, f) == ["Gtid", "Query", "Rows_query", "Table_map", "Write_rows", "Xid",                                 # ROW
                              "Gtid", "Query", "Rows_query", "Table_map", "Update_rows", "Xid",                                # MINIMAL 도 ROW
                              "Gtid", "Query", "Intvar", "Query", "Xid",                                                       # STATEMENT: Intvar(INSERT_ID) + SQL 문장
                              "Gtid", "Query", "Intvar", "Query", "Xid",                                                       # MIXED + 결정적 문장 → 문장
                              "Gtid", "Query", "Rows_query", "Table_map", "Write_rows", "Xid"]                                 # MIXED + UUID() → ROW 로 전환
    assert "INSERT INTO t (v, n) VALUES ('m', 7)" in events(conn, f)[-8][3]
    tx = connect(db, autocommit=False)
    run(tx, "INSERT INTO t (v, n) VALUES ('x', 9)")
    with pytest.raises(errors.DatabaseError, match="1679.*Cannot modify @@session.binlog_format inside a transaction"):
        run(tx, "SET SESSION binlog_format = STATEMENT")
    tx.rollback()
    tx.close()


def test_gtid_semantics(conn, db, t):
    uuid = var(conn, "server_uuid", "GLOBAL")
    f = new_file(conn)
    g0 = gtid_executed(conn)
    assert g0.startswith(f"{uuid}:1-")
    tx = connect(db, autocommit=False)
    run(tx, "INSERT INTO t (v, n) VALUES ('r', 10)")
    tx.rollback()
    assert gtid_executed(conn) == g0 and types(conn, f) == []                                                                 # 롤백은 GTID 도 binlog 도 안 남긴다
    run(tx, "INSERT INTO t (v, n) VALUES ('r', 10)")
    assert types(conn, f) == [] and pos(conn) == 198                                                                           # 커밋 전엔 binlog 에 없다 (캐시에만)
    tx.commit()
    tx.close()
    last = int(gtid_executed(conn).rsplit("-", 1)[1])
    assert gtid_executed(conn) == f"{uuid}:1-{last}" and types(conn, f)[-1] == "Xid"
    run(conn, "ALTER TABLE t ADD COLUMN extra INT")
    assert int(gtid_executed(conn).rsplit("-", 1)[1]) == last + 1                                                              # DDL 도 트랜잭션 하나 = GTID 하나
    last += 1
    run(conn, f"SET gtid_next = '{uuid}:{last + 5}'")                                                                          # 빈 트랜잭션 (레플리카에서 오류 트랜잭션을 건너뛸 때)
    run(conn, "BEGIN")
    run(conn, "COMMIT")
    run(conn, "SET gtid_next = AUTOMATIC")
    assert gtid_executed(conn) == f"{uuid}:1-{last}:{last + 5}" and types(conn, f)[-3:] == ["Gtid", "Query", "Query"]        # BEGIN/COMMIT Query 만, Xid 없음
    assert q1(conn, f"SELECT WAIT_FOR_EXECUTED_GTID_SET('{uuid}:{last + 5}', 1)") == 0                                       # 0 = 이미 실행됨
    assert q1(conn, f"SELECT WAIT_FOR_EXECUTED_GTID_SET('{uuid}:{last + 50}', 1)") == 1                                      # 1 = 타임아웃
    assert q(conn, f"SELECT GTID_SUBSET('{uuid}:1-5', @@global.gtid_executed), GTID_SUBTRACT(@@global.gtid_executed, '{uuid}:1-{last}')") == [(1, f"{uuid}:{last + 5}")]
    run(conn, f"SET gtid_next = '{uuid}:{last}'")                                                                               # 이미 실행된 GTID 를 다시 주면
    run(conn, "INSERT INTO t (v, n) VALUES ('dup', 0)")
    run(conn, "SET gtid_next = AUTOMATIC")
    assert q1(conn, "SELECT count(*) FROM t WHERE v = 'dup'") == 0                                                             # 오류 없이 조용히 건너뛴다 (멱등 적용의 원리)
    run(conn, "INSERT INTO t (v, n) VALUES ('after', 0)")
    assert gtid_executed(conn) == f"{uuid}:1-{last + 1}:{last + 5}"                                                            # AUTOMATIC 은 빈 자리부터 채운다
    assert q1(conn, "SELECT max(interval_end) FROM mysql.gtid_executed WHERE source_uuid = %s", (uuid,)) >= last


def test_binlog_cache_spills_to_disk_and_commit_writes_at_once(conn, db, t):
    f = new_file(conn)
    tx = connect(db, autocommit=False)
    run(tx, "SET SESSION cte_max_recursion_depth = 10000000")
    d0, u0, p0 = status(conn, "Binlog_cache_disk_use"), status(conn, "Binlog_cache_use"), pos(conn)
    run(tx, "INSERT INTO t (v, n) WITH RECURSIVE x(k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM x WHERE k < 5000) SELECT 'big', k FROM x")
    assert pos(conn) == p0 and status(conn, "Binlog_cache_disk_use") == d0                                                    # 아직 아무것도 안 썼다
    tx.commit()
    tx.close()
    assert pos(conn) - p0 > 60000                                                                                               # 커밋 때 한꺼번에
    assert status(conn, "Binlog_cache_use") == u0 + 1 and status(conn, "Binlog_cache_disk_use") == d0 + 1                     # 32KB 캐시를 넘어 임시 파일을 썼다
    tp = types(conn, f)
    assert tp[:3] == ["Gtid", "Query", "Rows_query"] and tp[-1] == "Xid" and tp.count("Write_rows") > 5                        # 큰 행 이벤트는 8KB(binlog_row_event_max_size) 단위로 쪼개진다


def test_sql_log_bin_off_skips_binlog_gtid_and_replica(conn, db, t):
    rep = connect(port=REPLICA_PORT)
    try:
        p0, g0 = pos(conn), gtid_executed(conn)
        run(conn, "SET SESSION sql_log_bin = 0")
        run(conn, "INSERT INTO t (v, n) VALUES ('nolog', 0)")
        run(conn, "SET SESSION sql_log_bin = 1")
        assert pos(conn) == p0 and gtid_executed(conn) == g0
        run(conn, "INSERT INTO t (v, n) VALUES ('logged', 0)")
        assert q1(rep, "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, 30)", (gtid_executed(conn),)) == 0
        assert q(rep, f"SELECT v FROM {db}.t WHERE v IN ('nolog', 'logged')") == [("logged",)]                                 # 레플리카엔 없다 → 데이터 불일치의 지름길
        tx = connect(db, autocommit=False)
        run(tx, "INSERT INTO t (v, n) VALUES ('x', 1)")
        with pytest.raises(errors.DatabaseError, match="1694.*Cannot modify @@session.sql_log_bin inside a transaction"):
            run(tx, "SET SESSION sql_log_bin = 0")
        tx.rollback()
        tx.close()
        with pytest.raises(errors.DatabaseError, match="1228.*SESSION variable"):
            run(conn, "SET GLOBAL sql_log_bin = 0")
    finally:
        rep.close()


def test_delete_million_rows_vs_truncate_binlog_size(conn, db):
    run(conn, "CREATE TABLE m (id INT PRIMARY KEY AUTO_INCREMENT, n INT NOT NULL)")
    fill = "INSERT INTO m (n) WITH RECURSIVE x(k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM x WHERE k < 1000000) SELECT k FROM x"
    run(conn, fill)
    f = new_file(conn)
    p0 = pos(conn)
    run(conn, "DELETE FROM m")
    full = pos(conn) - p0
    assert 8 * MB < full < 11 * MB and types(conn, f).count("Delete_rows") > 1000                                              # 행마다 전체 이미지 (id, n = 8 바이트 + 헤더)
    run(conn, fill)
    f = new_file(conn)
    p0 = pos(conn)
    run(conn, "TRUNCATE TABLE m")
    assert pos(conn) - p0 < 300 and types(conn, f) == ["Gtid", "Query"] and "TRUNCATE TABLE m" in events(conn, f)[-1][3]       # DDL: 문장 한 줄
    run(conn, "SET SESSION binlog_row_image = MINIMAL")
    run(conn, fill)
    f = new_file(conn)
    p0 = pos(conn)
    run(conn, "DELETE FROM m")
    run(conn, "SET SESSION binlog_row_image = FULL")
    minimal = pos(conn) - p0
    assert 4 * MB < minimal < full                                                                                              # MINIMAL 은 PK 만


def test_purge_binary_logs(conn):
    rep = connect(port=REPLICA_PORT)
    try:
        assert q1(rep, "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, 60)", (gtid_executed(conn),)) == 0                               # 레플리카가 다 받은 뒤에만 지운다
    finally:
        rep.close()
    f = new_file(conn)
    before = [r[0] for r in q(conn, "SHOW BINARY LOGS")]
    assert len(before) >= 2
    run(conn, f"PURGE BINARY LOGS TO '{f}'")
    after = [r[0] for r in q(conn, "SHOW BINARY LOGS")]
    assert after == [f] and docker_exec("cat", "/var/lib/mysql/binlog.index").stdout.split() == [f"./{f}"]
    assert q1(conn, "SELECT @@global.gtid_purged") != "" and q1(conn, "SELECT GTID_SUBSET(@@global.gtid_purged, @@global.gtid_executed)") == 1
    with pytest.raises(errors.DatabaseError, match="1220.*Could not find target log"):
        q(conn, f"SHOW BINLOG EVENTS IN '{before[0]}'")
    with pytest.raises(errors.DatabaseError, match="1373.*Target log not found"):
        run(conn, "PURGE BINARY LOGS TO 'binlog.999999'")
    run(conn, "PURGE BINARY LOGS BEFORE NOW()")                                                                                 # 쓰고 있는 파일은 절대 안 지운다
    assert [r[0] for r in q(conn, "SHOW BINARY LOGS")] == [f]


def test_python_binlog_stream_reader_is_a_fake_replica(conn, db, t):
    run(conn, "DROP USER IF EXISTS cdc")
    run(conn, "CREATE USER cdc IDENTIFIED BY 'cdc-pw'")
    run(conn, "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO cdc")                                                     # SELECT 없이도 읽는다 (열 이름은 FULL 메타데이터에서)
    settings = {"host": HOST, "port": PORT, "user": "cdc", "password": "cdc-pw"}

    def read(**kw):
        stream = BinLogStreamReader(connection_settings=settings, server_id=4242, blocking=False, only_schemas=[db], **kw)
        try:
            return list(stream)
        finally:
            stream.close()

    try:
        f = new_file(conn)
        g0 = gtid_executed(conn)
        run(conn, "INSERT INTO t (v, n) VALUES ('py1', 1), ('py2', 2)")
        run(conn, "UPDATE t SET n = 22 WHERE v = 'py2'")
        run(conn, "DELETE FROM t WHERE v = 'py1'")
        evs = read(log_file=f, log_pos=4, resume_stream=True)
        names = [type(e).__name__ for e in evs]
        assert names[:3] == ["RotateEvent", "FormatDescriptionEvent", "PreviousGtidsEvent"]
        assert names[3:] == ["GtidEvent", "QueryEvent", "RowsQueryLogEvent", "TableMapEvent", "WriteRowsEvent", "XidEvent",
                             "GtidEvent", "QueryEvent", "RowsQueryLogEvent", "TableMapEvent", "UpdateRowsEvent", "XidEvent",
                             "GtidEvent", "QueryEvent", "RowsQueryLogEvent", "TableMapEvent", "DeleteRowsEvent", "XidEvent"]
        w, u, d = [e for e in evs if isinstance(e, (WriteRowsEvent, UpdateRowsEvent, DeleteRowsEvent))]
        assert (w.schema, w.table) == (db, "t") and [r["values"]["v"] for r in w.rows] == ["py1", "py2"]
        assert u.rows[0]["before_values"]["n"] == 2 and u.rows[0]["after_values"]["n"] == 22
        assert d.rows[0]["values"]["v"] == "py1" and [c.name for c in d.columns] == ["id", "v", "n", "extra"] and d.primary_key == "id"
        gtids = [e.gtid for e in evs if isinstance(e, GtidEvent)]
        assert len(gtids) == 3 and [e.query for e in evs if isinstance(e, QueryEvent)] == ["BEGIN"] * 3
        assert [e.query for e in evs if isinstance(e, RowsQueryLogEvent)][0].startswith("INSERT INTO t")
        assert [type(e).__name__ for e in read(auto_position=g0)][3:6] == ["GtidEvent", "QueryEvent", "RowsQueryLogEvent"]       # GTID 집합으로 시작점 지정
        run(conn, "INSERT INTO t (v, n) VALUES ('py3', 3)")
        uuid, last = gtids[-1].rsplit(":", 1)
        resumed = read(auto_position=f"{uuid}:1-{last}", only_events=[WriteRowsEvent, UpdateRowsEvent, DeleteRowsEvent])
        assert [(type(e).__name__, e.rows[0]["values"]["v"]) for e in resumed] == [("WriteRowsEvent", "py3")]                   # 마지막으로 처리한 GTID 다음부터
        run(conn, "REVOKE REPLICATION SLAVE ON *.* FROM cdc")
        with pytest.raises(Exception, match="1227.*REPLICATION SLAVE"):
            read(log_file=f, log_pos=4, resume_stream=True)
        run(conn, "GRANT REPLICATION SLAVE ON *.* TO cdc")
        run(conn, "REVOKE REPLICATION CLIENT ON *.* FROM cdc")
        assert len(read(log_file=f, log_pos=4, resume_stream=True)) > 10                                                        # 위치를 주면 REPLICATION CLIENT 없이도
        with pytest.raises(Exception, match="1227.*REPLICATION CLIENT"):
            read()                                                                                                              # 현재 위치 조회(SHOW BINARY LOG STATUS) 에 필요
    finally:
        run(conn, "DROP USER IF EXISTS cdc")
