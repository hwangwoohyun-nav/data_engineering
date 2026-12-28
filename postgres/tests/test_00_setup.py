"""notes/00-setup.md 의 증거. 프로세스 모델, 설정 3층, 시스템 카탈로그, psycopg 3 의 프로토콜/바인딩/트랜잭션 동작을 확인한다."""
import psycopg
import pytest
from psycopg import ClientCursor, sql
from psycopg.rows import dict_row

from conftest import CONTAINER, connect, docker_exec, q, q1, rows, run, wait_for


def test_version_and_data_directory(admin):
    assert q1(admin, "SELECT version()").startswith("PostgreSQL 19.0")
    assert q1(admin, "SHOW server_version_num") == "190000"
    assert q1(admin, "SHOW data_directory") == "/var/lib/postgresql/19/docker"       # 18+ 공식 이미지는 /var/lib/postgresql 아래 <major>/docker
    assert q1(admin, "SHOW config_file") == "/etc/postgresql/learn.conf"             # compose 가 -c config_file= 로 넘긴 파일
    assert q1(admin, "SELECT current_user") == "postgres" and q1(admin, "SELECT current_database()") == "postgres"


# ---- 프로세스 모델 ----

def test_each_connection_is_a_backend_process(admin):
    pid = q1(admin, "SELECT pg_backend_pid()")
    before = q1(admin, "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'")
    extra = [connect() for _ in range(3)]
    try:
        pids = [q1(c, "SELECT pg_backend_pid()") for c in extra]
        assert len(set(pids + [pid])) == 4                                           # 연결마다 서로 다른 OS 프로세스
        assert q1(admin, "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'") == before + 3
        ps = docker_exec("ps", "-o", "pid=,comm=", "-p", ",".join(map(str, pids))).stdout
        assert ps.count("postgres") == 3                                             # 컨테이너 안에서 실제 postgres 프로세스로 보인다
    finally:
        for c in extra:
            c.close()
    wait_for(lambda: q1(admin, "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'") == before, timeout=10)


def test_background_processes(admin):
    types = {r[0] for r in q(admin, "SELECT DISTINCT backend_type FROM pg_stat_activity")}
    assert {"checkpointer", "background writer", "walwriter", "autovacuum launcher",
            "logical replication launcher", "archiver", "client backend"} <= types
    assert "io worker" in types                                                      # PG18+ 기본 io_method=worker 의 AIO 워커
    assert "walsender" in types                                                      # standby 가 붙어 있다
    assert q1(admin, "SHOW io_method") == "worker"
    assert (q1(admin, "SHOW io_min_workers"), q1(admin, "SHOW io_max_workers")) == ("2", "8")   # 19 부터 io_workers 고정 수 대신 min~max 사이에서 자동 조절
    with pytest.raises(psycopg.errors.UndefinedObject):
        q1(admin, "SHOW io_workers")
    pm = docker_exec("sh", "-c", "ps -o pid=,comm= -p 1").stdout.split()
    assert pm[1] == "postgres"                                                       # PID 1 이 postmaster


# ---- 설정 3층 ----

def test_settings_context_and_source(admin):
    r = rows(admin, "SELECT name, setting, context, source, sourcefile, pending_restart FROM pg_settings WHERE name IN ('shared_buffers','wal_level','work_mem','autovacuum_naptime','max_connections') ORDER BY name")
    by = {x["name"]: x for x in r}
    assert by["wal_level"] == {"name": "wal_level", "setting": "logical", "context": "postmaster", "source": "configuration file",
                               "sourcefile": "/etc/postgresql/learn.conf", "pending_restart": False}
    assert by["shared_buffers"]["setting"] == "16384" and by["shared_buffers"]["context"] == "postmaster"   # 단위 8kB 블록: 16384 × 8kB = 128MB
    assert q1(admin, "SELECT current_setting('shared_buffers')") == "128MB"
    assert by["work_mem"]["context"] == "user" and by["autovacuum_naptime"]["context"] == "sighup"
    assert by["max_connections"]["setting"] == "100"
    contexts = {r[0] for r in q(admin, "SELECT DISTINCT context FROM pg_settings")}
    assert contexts == {"internal", "postmaster", "sighup", "superuser-backend", "backend", "superuser", "user"}


def test_set_is_per_session_and_set_local_per_transaction(db):
    a, b = connect(db), connect(db, autocommit=False)
    try:
        run(a, "SET work_mem = '16MB'")
        assert q1(a, "SHOW work_mem") == "16MB" and q1(b, "SHOW work_mem") == "4MB"  # 세션 단위
        run(b, "SET LOCAL work_mem = '32MB'")
        assert q1(b, "SHOW work_mem") == "32MB"
        b.commit()
        assert q1(b, "SHOW work_mem") == "4MB"                                        # SET LOCAL 은 트랜잭션 끝에 원복
        run(a, "RESET work_mem")
        assert q1(a, "SHOW work_mem") == "4MB"
        assert q1(a, "SELECT current_setting('no.such_setting', true)") is None        # missing_ok
        with pytest.raises(psycopg.errors.UndefinedObject):
            q1(a, "SELECT current_setting('no.such_setting')")
    finally:
        a.close(); b.close()


def test_alter_system_writes_auto_conf_and_needs_reload_or_restart(admin):
    try:
        run(admin, "ALTER SYSTEM SET autovacuum_naptime = '7s'")                      # sighup 항목
        run(admin, "ALTER SYSTEM SET shared_buffers = '256MB'")                       # postmaster 항목
        auto = docker_exec("cat", "/var/lib/postgresql/19/docker/postgresql.auto.conf").stdout
        assert "autovacuum_naptime = '7s'" in auto and "shared_buffers = '256MB'" in auto
        assert q1(admin, "SHOW autovacuum_naptime") == "5s"                            # reload 전엔 그대로
        assert q1(admin, "SELECT pg_reload_conf()") is True
        wait_for(lambda: q1(admin, "SHOW autovacuum_naptime") == "7s", timeout=10)
        r = rows(admin, "SELECT setting, source, pending_restart FROM pg_settings WHERE name = 'shared_buffers'")[0]
        assert r == {"setting": "16384", "source": "configuration file", "pending_restart": True}   # postmaster 항목은 재시작 전까지 옛 값 + pending_restart
        assert q1(admin, "SELECT sourcefile FROM pg_settings WHERE name = 'autovacuum_naptime'").endswith("postgresql.auto.conf")
    finally:
        run(admin, "ALTER SYSTEM RESET autovacuum_naptime")
        run(admin, "ALTER SYSTEM RESET shared_buffers")
        run(admin, "SELECT pg_reload_conf()")
        wait_for(lambda: q1(admin, "SHOW autovacuum_naptime") == "5s", timeout=10)


def test_setting_precedence_role_database_session(admin, db):
    run(admin, f"ALTER DATABASE {db} SET work_mem = '8MB'")
    try:
        c = connect(db)
        try:
            assert q1(c, "SHOW work_mem") == "8MB"                                      # DB 기본값은 새 세션에 적용
            assert q1(c, "SELECT source FROM pg_settings WHERE name='work_mem'") == "database"
            run(c, "SET work_mem = '12MB'")
            assert q1(c, "SELECT source FROM pg_settings WHERE name='work_mem'") == "session"
        finally:
            c.close()
    finally:
        run(admin, f"ALTER DATABASE {db} RESET work_mem")


# ---- 시스템 카탈로그 ----

def test_catalog_pg_class_and_system_columns(conn, db):
    run(conn, "CREATE TABLE t00 (id int PRIMARY KEY, name text)")
    run(conn, "INSERT INTO t00 VALUES (1, 'a'), (2, 'b')")
    r = rows(conn, """SELECT c.oid, c.relname, c.relkind, c.relfilenode, n.nspname, c.reltuples, c.relpages
                      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                      WHERE c.relname IN ('t00','t00_pkey') ORDER BY c.relname""")
    assert [x["relkind"] for x in r] == ["r", "i"] and {x["nspname"] for x in r} == {"public"}
    assert r[0]["reltuples"] == -1 and r[0]["relpages"] == 0                       # ANALYZE/VACUUM 전엔 통계 없음(-1)
    oid, relfilenode = r[0]["oid"], r[0]["relfilenode"]
    assert oid == relfilenode                                                       # 새 테이블은 둘이 같다 (TRUNCATE/VACUUM FULL/CLUSTER 가 relfilenode 만 바꾼다)
    assert q1(conn, "SELECT 't00'::regclass::oid") == oid
    path = q1(conn, "SELECT pg_relation_filepath('t00')")
    dboid = q1(conn, "SELECT oid FROM pg_database WHERE datname = current_database()")
    assert path == f"base/{dboid}/{relfilenode}"
    assert docker_exec("stat", "-c", "%s", f"/var/lib/postgresql/19/docker/{path}").stdout.strip() == "8192"   # 2행이면 페이지 하나
    run(conn, "TRUNCATE t00")
    assert q1(conn, "SELECT relfilenode FROM pg_class WHERE oid = %s", (oid,)) != relfilenode   # TRUNCATE 는 새 파일

    cols = rows(conn, "SELECT attname, attnum, atttypid::regtype::text AS typ FROM pg_attribute WHERE attrelid = 't00'::regclass ORDER BY attnum")
    assert [(c["attname"], c["attnum"]) for c in cols] == [("tableoid", -6), ("cmax", -5), ("xmax", -4), ("cmin", -3), ("xmin", -2), ("ctid", -1), ("id", 1), ("name", 2)]
    run(conn, "INSERT INTO t00 VALUES (1, 'a')")
    r = rows(conn, "SELECT ctid, xmin, xmax, tableoid, tableoid::regclass AS rel FROM t00")[0]
    assert r["ctid"] == "(0,1)" and r["xmax"] == "0" and r["tableoid"] == oid and r["rel"] == "t00"   # (페이지, 오프셋), 삭제 안 됐으면 xmax 0. xid 타입은 psycopg 가 str 로 준다
    assert q1(conn, "SELECT count(*) FROM information_schema.tables WHERE table_schema='public' AND table_name='t00'") == 1


def test_search_path_and_temp_schema(conn):
    assert q1(conn, "SHOW search_path") == '"$user", public'
    run(conn, "CREATE SCHEMA s00; CREATE TABLE s00.t (x int)")
    with pytest.raises(psycopg.errors.UndefinedTable):
        q(conn, "SELECT * FROM t")
    run(conn, "SET search_path = s00, public")
    assert q(conn, "SELECT * FROM t") == []
    run(conn, "RESET search_path")
    run(conn, "CREATE TEMP TABLE tmp00 (x int)")
    ns = q1(conn, "SELECT n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.relname='tmp00'")
    assert ns.startswith("pg_temp_") and q1(conn, "SELECT relpersistence FROM pg_class WHERE relname='tmp00'") == "t"
    other = connect(conn.info.dbname)
    try:
        assert q1(other, "SELECT count(*) FROM pg_class WHERE relname='tmp00'") == 1    # 카탈로그엔 보이지만
        with pytest.raises(psycopg.errors.UndefinedTable):
            q(other, "SELECT * FROM tmp00")                                            # 다른 세션에선 접근 불가
    finally:
        other.close()


# ---- psycopg 3: 프로토콜과 바인딩 ----

def test_server_side_binding_uses_extended_protocol(conn):
    assert q1(conn, "SELECT %s::text", ("it's",)) == "it's"                             # 값은 쿼리 문자열에 섞이지 않고 따로 간다
    assert q1(conn, "SELECT pg_typeof(%s)::text", (1,)) == "smallint"                    # Python int 는 크기에 맞는 가장 작은 정수 타입
    assert q1(conn, "SELECT pg_typeof(%s)::text", (2**40,)) == "bigint"
    with pytest.raises(psycopg.errors.IndeterminateDatatype):
        q1(conn, "SELECT pg_typeof(%s)::text", ("x",))                                 # str 은 unknown 타입으로 보내 서버가 문맥에서 정하게 한다
    assert q1(conn, "SELECT pg_typeof(%s::text)::text", ("x",)) == "text"
    assert q1(conn, "SELECT %s || 'y'", ("x",)) == "xy"                                   # 문맥이 있으면 unknown 이 text 로 정해진다
    assert q1(conn, "SELECT pg_typeof(%s)::text", (1.5,)) == "double precision"
    with pytest.raises(psycopg.errors.SyntaxError):
        run(conn, "SET work_mem = %s", ("8MB",))                                          # 유틸리티 문장은 $1 바인딩을 못 받는다
    with pytest.raises(psycopg.errors.SyntaxError):
        run(conn, "SELECT 1; SELECT %s", (2,))                                            # 확장 프로토콜은 한 번에 한 문장
    with conn.cursor() as cur:
        cur.execute("SELECT 1; SELECT 2")                                                 # 파라미터가 없으면 심플 프로토콜: 여러 문장 가능
        assert cur.fetchall() == [(1,)] and cur.nextset() and cur.fetchall() == [(2,)]   # 결과 집합이 순서대로 온다
    with conn.cursor() as cur:
        cur.execute(sql.SQL("SELECT {} FROM {}").format(sql.Literal("v"), sql.Identifier("t00")))   # 식별자는 psycopg.sql 로 조립
        assert cur.fetchall() == [("v",)]
    with ClientCursor(conn) as cur:                                                       # 클라이언트측 바인딩: 문자열로 치환해 보낸다
        cur.execute("SET work_mem = %s", ("8MB",))
        assert cur.mogrify("SELECT %s, %s", ("it's", 1)) == "SELECT 'it''s', 1"
    assert q1(conn, "SHOW work_mem") == "8MB"
    run(conn, "RESET work_mem")


def test_auto_prepare_after_threshold(db):
    c = connect(db)                                                                       # prepare_threshold 기본 5
    try:
        assert c.prepare_threshold == 5
        for i in range(5):
            q1(c, "SELECT %s + 100", (i,))
        assert q(c, "SELECT name FROM pg_prepared_statements WHERE statement LIKE 'SELECT $1 + 100'") == []   # 5번째까지는 매번 unnamed 로
        q1(c, "SELECT %s + 100", (5,))                                                   # 6번째(= threshold 초과) 에 서버에 PREPARE
        ps = rows(c, "SELECT name, statement, parameter_types::text[] AS types, generic_plans, custom_plans FROM pg_prepared_statements WHERE statement LIKE 'SELECT $1 + 100'")
        assert len(ps) == 1 and ps[0]["name"] == "_pg3_0" and ps[0]["types"] == ["smallint"] and ps[0]["custom_plans"] == 1
        q1(c, "SELECT %s + 100", (6,))
        assert q1(c, "SELECT custom_plans FROM pg_prepared_statements WHERE name = '_pg3_0'") == 2
        q1(c, "SELECT 1")
        assert q1(c, "SELECT count(*) FROM pg_prepared_statements") == 1                # 파라미터 없는 문장도 횟수를 센다 (아직 1회)
    finally:
        c.close()


def test_autocommit_false_opens_implicit_transaction(db):
    c = connect(db, autocommit=False)
    watcher = connect(db)
    try:
        assert c.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
        q(c, "SELECT 1")                                                                  # 첫 문장 전에 BEGIN 이 나간다
        assert c.info.transaction_status == psycopg.pq.TransactionStatus.INTRANS
        pid = q1(c, "SELECT pg_backend_pid()")
        assert q1(watcher, "SELECT state FROM pg_stat_activity WHERE pid = %s", (pid,)) == "idle in transaction"
        run(c, "INSERT INTO t00 VALUES (9, 'z')")
        assert q1(watcher, "SELECT count(*) FROM t00 WHERE id = 9") == 0                 # 커밋 전엔 남이 못 본다
        c.commit()
        assert q1(watcher, "SELECT count(*) FROM t00 WHERE id = 9") == 1
        assert c.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
        with c.transaction():                                                             # 컨텍스트 블록: 정상 종료 commit, 예외면 rollback
            run(c, "DELETE FROM t00 WHERE id = 9")
        assert q1(watcher, "SELECT count(*) FROM t00 WHERE id = 9") == 0
        with pytest.raises(ZeroDivisionError):
            with c.transaction():
                run(c, "INSERT INTO t00 VALUES (8, 'y')")
                1 / 0
        assert q1(watcher, "SELECT count(*) FROM t00 WHERE id = 8") == 0
        with pytest.raises(psycopg.errors.UndefinedTable):
            q(c, "SELECT * FROM nope")
        assert c.info.transaction_status == psycopg.pq.TransactionStatus.INERROR
        with pytest.raises(psycopg.errors.InFailedSqlTransaction):
            q(c, "SELECT 1")                                                              # 오류 뒤엔 rollback 전까지 모든 문장 거부
        c.rollback()
        assert q1(c, "SELECT 1") == 1
    finally:
        c.close(); watcher.close()


def test_row_factory_copy_and_pipeline(conn):
    run(conn, "CREATE TABLE t00_copy (id int, name text)")
    with conn.cursor() as cur, cur.copy("COPY t00_copy (id, name) FROM STDIN") as cp:
        for i in range(1000):
            cp.write_row((i, f"n{i}"))
    assert q1(conn, "SELECT count(*), max(id) FROM t00_copy") == 1000
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("SELECT id, name FROM t00_copy WHERE id = 7")
        assert cur.fetchone() == {"id": 7, "name": "n7"}
    with conn.cursor() as cur, cur.copy("COPY (SELECT id, name FROM t00_copy WHERE id < 2) TO STDOUT (FORMAT csv)") as cp:
        assert b"".join(cp) == b"0,n0\n1,n1\n"
    with conn.pipeline(), conn.cursor() as cur:                                            # 왕복 없이 여러 문장을 보내고 결과를 뒤에 받는다
        curs = [conn.execute("SELECT %s * 2", (i,)) for i in range(5)]
    assert [c.fetchone()[0] for c in curs] == [0, 2, 4, 6, 8]
    assert conn.info.server_version == 190000 and conn.info.backend_pid > 0
