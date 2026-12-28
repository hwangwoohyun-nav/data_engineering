"""notes/14-operations.md 의 증거. pg_stat_activity 와 세션 종료/타임아웃, 누적 통계와 reset, 로그 설정, 설정 컨텍스트와 ALTER SYSTEM, 확장, pg_dump/pg_restore, pg_basebackup + 증분(pg_combinebackup), PITR(archive + recovery_target_time), 역할/권한/DEFAULT PRIVILEGES, RLS, pg_hba 를 확인한다."""
import subprocess
import threading
import time

import psycopg
import pytest

from conftest import CONTAINER, HOST, PASSWORD, PORT, connect, docker_logs, q, q1, rows, run, wait_for


def pg(cmd, check=True):
    """primary 컨테이너 안에서 postgres 사용자로 셸 명령을 실행한다 (백업 도구)."""
    return subprocess.run(["docker", "exec", "-u", "postgres", CONTAINER, "bash", "-c", cmd], capture_output=True, text=True, check=check)


# ---- 세션 관찰과 종료 ----

def test_pg_stat_activity_states_cancel_and_terminate(db, conn):
    worker = connect(db)
    pid = q1(worker, "SELECT pg_backend_pid()")
    errors = []
    def sleeper():
        try:
            run(worker, "SELECT pg_sleep(30)")
        except Exception as e:
            errors.append(e)
    th = threading.Thread(target=sleeper)
    th.start()
    a = wait_for(lambda: (r := rows(conn, "SELECT state, wait_event_type, wait_event, query FROM pg_stat_activity WHERE pid = %s", (pid,))) and r[0]["state"] == "active" and r, timeout=10)
    assert a[0] == {"state": "active", "wait_event_type": "Timeout", "wait_event": "PgSleep", "query": "SELECT pg_sleep(30)"}
    assert q1(conn, "SELECT pg_cancel_backend(%s)", (pid,)) is True                                     # 문장만 취소 (SIGINT)
    th.join(10)
    assert isinstance(errors[0], psycopg.errors.QueryCanceled) and errors[0].sqlstate == "57014"
    assert q1(conn, "SELECT state FROM pg_stat_activity WHERE pid = %s", (pid,)) == "idle"             # 연결은 살아 있다
    tx = connect(db, autocommit=False)
    run(tx, "SELECT 1")
    tpid = tx.info.backend_pid
    r = rows(conn, "SELECT state, xact_start IS NOT NULL AS in_xact, backend_xmin FROM pg_stat_activity WHERE pid = %s", (tpid,))[0]
    assert r["state"] == "idle in transaction" and r["in_xact"] is True                                 # 트랜잭션을 열어 둔 채 놀고 있는 세션 (VACUUM 을 막고 잠금을 쥔다)
    assert q1(conn, "SELECT pg_terminate_backend(%s)", (tpid,)) is True                                 # 연결 자체를 끊는다 (SIGTERM)
    with pytest.raises(psycopg.OperationalError):
        run(tx, "SELECT 1")
    run(worker, "SET idle_in_transaction_session_timeout = '500ms'")
    worker.autocommit = False
    run(worker, "SELECT 1")
    time.sleep(1.5)
    with pytest.raises(psycopg.errors.IdleInTransactionSessionTimeout):
        run(worker, "SELECT 1")                                                                           # 25P03: 서버가 끊었다
    s = connect(db)
    run(s, "SET statement_timeout = '200ms'")
    with pytest.raises(psycopg.errors.QueryCanceled, match="canceling statement due to statement timeout"):
        run(s, "SELECT pg_sleep(2)")
    s.close()
    assert q1(conn, "SELECT count(*) FROM pg_stat_activity WHERE backend_type <> 'client backend'") > 5   # checkpointer/walwriter/autovacuum launcher/io worker/...


def test_cumulative_stats_and_reset(conn):
    run(conn, "CREATE TABLE st14 (id int PRIMARY KEY, v int)")
    run(conn, "INSERT INTO st14 SELECT i, i FROM generate_series(1, 1000) i")
    run(conn, "SELECT count(*) FROM st14 WHERE v = 5")
    run(conn, "SELECT * FROM st14 WHERE id = 5")
    run(conn, "UPDATE st14 SET v = 0 WHERE id = 1")
    run(conn, "SELECT pg_stat_force_next_flush()")
    run(conn, "SELECT 1")
    r = rows(conn, "SELECT seq_scan, idx_scan, n_tup_ins, n_tup_upd, n_live_tup, n_dead_tup, last_autoanalyze FROM pg_stat_user_tables WHERE relname = 'st14'")[0]
    assert r["seq_scan"] >= 1 and r["idx_scan"] >= 1 and r["n_tup_ins"] == 1000 and r["n_tup_upd"] == 1 and r["n_live_tup"] == 1000 and r["n_dead_tup"] == 1
    d = rows(conn, "SELECT xact_commit, tup_inserted, blks_hit, stats_reset FROM pg_stat_database WHERE datname = current_database()")[0]
    assert d["xact_commit"] > 0 and d["tup_inserted"] >= 1000
    run(conn, "SELECT pg_stat_reset_single_table_counters('st14'::regclass)")
    assert q(conn, "SELECT seq_scan, n_tup_ins FROM pg_stat_user_tables WHERE relname = 'st14'") == [(0, 0)]   # 테이블 하나만 리셋
    run(conn, "SELECT pg_stat_reset()")                                                                  # DB 전체 (autovacuum 판단 기준도 지워진다)
    assert q1(conn, "SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()") < 5
    assert q1(conn, "SELECT stats_reset > now() - interval '10s' FROM pg_stat_database WHERE datname = current_database()")


def test_logging_and_settings_context(admin, conn):
    run(conn, "SET log_min_duration_statement = 0")                                                      # superuser 컨텍스트: 세션에서 켤 수 있다
    run(conn, "SELECT 'logged-14', pg_sleep(0.01)")
    run(conn, "RESET log_min_duration_statement")
    log = wait_for(lambda: (l := docker_logs(since="10s")) and "logged-14" in l and l, timeout=10)
    assert "duration: " in log and "ms  statement: SELECT 'logged-14'" in log
    ctx = dict(q(conn, "SELECT name, context FROM pg_settings WHERE name IN ('shared_buffers', 'work_mem', 'log_min_duration_statement', 'max_wal_size', 'archive_mode', 'port', 'data_directory')"))
    assert ctx == {"shared_buffers": "postmaster", "work_mem": "user", "log_min_duration_statement": "superuser", "max_wal_size": "sighup", "archive_mode": "postmaster", "port": "postmaster", "data_directory": "postmaster"}
    with pytest.raises(psycopg.errors.CantChangeRuntimeParam, match="cannot be changed without restarting the server"):
        run(conn, "SET shared_buffers = '256MB'")
    run(admin, "ALTER SYSTEM SET work_mem = '8MB'")
    run(admin, "ALTER SYSTEM SET shared_buffers = '256MB'")
    try:
        assert q(admin, "SELECT name, setting, applied FROM pg_file_settings WHERE sourcefile LIKE '%postgresql.auto.conf' ORDER BY name") == [("shared_buffers", "256MB", False), ("work_mem", "8MB", True)]   # 파일엔 썼고 applied = reload 로 적용 가능한지 (postmaster 값은 불가)
        run(admin, "SELECT pg_reload_conf()")
        wait_for(lambda: q1(admin, "SELECT setting FROM pg_settings WHERE name = 'work_mem'") == "8192", timeout=10)
        assert q(admin, "SELECT name, pending_restart FROM pg_settings WHERE name IN ('work_mem', 'shared_buffers') ORDER BY 1") == [("shared_buffers", True), ("work_mem", False)]   # postmaster 값은 재시작 전까지 pending
        assert q1(admin, "SELECT setting FROM pg_settings WHERE name = 'shared_buffers'") == "16384"
        assert q1(conn, "SHOW work_mem") == "8MB"                                                        # 기존 세션에도 다음 문장부터 적용 (세션 SET 이 없다면)
    finally:
        run(admin, "ALTER SYSTEM RESET work_mem")
        run(admin, "ALTER SYSTEM RESET shared_buffers")
        run(admin, "SELECT pg_reload_conf()")
    wait_for(lambda: q1(admin, "SELECT setting FROM pg_settings WHERE name = 'work_mem'") == "4096", timeout=10)
    assert q1(admin, "SELECT pending_restart FROM pg_settings WHERE name = 'shared_buffers'") is False
    assert q1(admin, "SELECT count(*) FROM pg_hba_file_rules WHERE error IS NOT NULL") == 0


def test_extensions(conn):
    assert q1(conn, "SELECT count(*) FROM pg_available_extensions") > 40
    run(conn, "CREATE EXTENSION pgcrypto")
    assert q(conn, "SELECT extname, extversion FROM pg_extension WHERE extname = 'pgcrypto'") == [("pgcrypto", q1(conn, "SELECT default_version FROM pg_available_extensions WHERE name = 'pgcrypto'"))]
    assert q1(conn, "SELECT crypt('pw', gen_salt('bf')) LIKE '$2a$%'")
    assert q1(conn, "SELECT count(*) FROM pg_depend WHERE refobjid = (SELECT oid FROM pg_extension WHERE extname = 'pgcrypto') AND deptype = 'e'") > 10   # 확장 소속 객체
    with pytest.raises(psycopg.errors.DependentObjectsStillExist):
        run(conn, "DROP FUNCTION gen_salt(text)")                                                         # 확장 소속 객체는 따로 못 지운다
    run(conn, "DROP EXTENSION pgcrypto")
    with pytest.raises(psycopg.errors.UndefinedFunction):
        q1(conn, "SELECT gen_salt('bf')")
    with pytest.raises(psycopg.errors.FeatureNotSupported, match="extension \"nope\" is not available"):
        run(conn, "CREATE EXTENSION nope")


# ---- 백업 ----

def test_pg_dump_and_restore(db, conn):
    run(conn, "CREATE TABLE dump14 (id int PRIMARY KEY, v text)")
    run(conn, "INSERT INTO dump14 SELECT i, 'v' || i FROM generate_series(1, 100) i")
    pg(f"pg_dump -h 127.0.0.1 -U postgres -d {db} -t dump14 -Fc -f /tmp/dump14.dump")                    # custom 포맷: 압축, 선택 복원
    plain = pg(f"pg_dump -h 127.0.0.1 -U postgres -d {db} -t dump14 --schema-only").stdout
    assert "CREATE TABLE public.dump14" in plain and "ADD CONSTRAINT dump14_pkey PRIMARY KEY" in plain
    toc = pg("pg_restore -l /tmp/dump14.dump").stdout
    assert "TABLE public dump14" in toc and "TABLE DATA public dump14" in toc and "CONSTRAINT public dump14 dump14_pkey" in toc   # 목차 (-L 로 골라 복원)
    run(conn, "DROP TABLE dump14")
    pg(f"pg_restore -h 127.0.0.1 -U postgres -d {db} /tmp/dump14.dump")
    assert q1(conn, "SELECT count(*) FROM dump14") == 100 and q1(conn, "SELECT conname FROM pg_constraint WHERE conrelid = 'dump14'::regclass AND contype = 'p'") == "dump14_pkey"
    r = pg(f"pg_restore -h 127.0.0.1 -U postgres -d {db} /tmp/dump14.dump", check=False)
    assert r.returncode == 1 and 'relation "dump14" already exists' in r.stderr                            # 이미 있으면 오류 (--clean 또는 --if-exists)
    assert "INSERT INTO public.dump14 (id, v) VALUES (1, 'v1');" in pg(f"pg_dump -h 127.0.0.1 -U postgres -d {db} -t dump14 --data-only --column-inserts | grep INSERT | head -3").stdout   # 기본은 COPY, 옵션으로 INSERT 문


def test_pg_basebackup_incremental_and_combine(conn):
    run(conn, "CREATE TABLE big14 AS SELECT i, repeat('b', 100) pad FROM generate_series(1, 150000) i")   # 20MB, 이후 안 바뀜
    pg("rm -rf /tmp/bk && mkdir -p /tmp/bk")
    pg("pg_basebackup -h 127.0.0.1 -U postgres -D /tmp/bk/full -X stream --checkpoint=fast")              # 전체 백업 (+ backup_manifest)
    assert "backup_manifest" in pg("ls /tmp/bk/full").stdout and "PG_VERSION" in pg("ls /tmp/bk/full").stdout
    assert pg("pg_verifybackup /tmp/bk/full").stdout.strip() == "backup successfully verified"
    run(conn, "CREATE TABLE inc14 AS SELECT i, repeat('i', 100) pad FROM generate_series(1, 50000) i")   # 5MB 변경
    pg("pg_basebackup -h 127.0.0.1 -U postgres -D /tmp/bk/incr --incremental=/tmp/bk/full/backup_manifest -X stream --checkpoint=fast")   # 17+: WAL summary 로 바뀐 블록만
    full_mb = int(pg("du -sm --exclude=pg_wal /tmp/bk/full | cut -f1").stdout)
    incr_mb = int(pg("du -sm --exclude=pg_wal /tmp/bk/incr | cut -f1").stdout)
    assert incr_mb < full_mb / 2                                                                         # 증분은 작다 (-X stream 으로 같이 받는 pg_wal 16MB 는 제외하고 비교)
    assert int(pg("find /tmp/bk/incr -name 'INCREMENTAL.*' | wc -l").stdout) > 100                       # 안 바뀐 파일은 INCREMENTAL.<name> 자리표시
    dboid, big_node, inc_node = q(conn, "SELECT (SELECT oid FROM pg_database WHERE datname = current_database()), pg_relation_filenode('big14'), pg_relation_filenode('inc14')")[0]
    assert int(pg(f"stat -c %s /tmp/bk/incr/base/{dboid}/INCREMENTAL.{big_node}").stdout) < 100_000      # 안 바뀐 20MB 테이블은 헤더만
    assert int(pg(f"stat -c %s /tmp/bk/incr/base/{dboid}/{inc_node}").stdout) > 5_000_000               # 새로 생긴 테이블은 통째로
    assert int(pg(f"stat -c %s /tmp/bk/full/base/{dboid}/{big_node}").stdout) > 19_000_000
    pg("pg_combinebackup /tmp/bk/full /tmp/bk/incr -o /tmp/bk/combined")                                   # 복원 가능한 전체 백업으로 합친다
    assert pg("pg_verifybackup /tmp/bk/combined").stdout.strip() == "backup successfully verified"
    assert q1(conn, "SELECT count(*) FROM pg_ls_dir(current_setting('data_directory') || '/pg_wal/summaries')") > 0   # summarize_wal 이 만든 요약 파일
    assert q(conn, "SELECT setting FROM pg_settings WHERE name = 'summarize_wal'") == [("on",)]


def test_pitr_restores_dropped_table_to_a_point_in_time(db, conn):
    pg("rm -rf /tmp/pitr && mkdir -p /tmp/pitr && pg_basebackup -h 127.0.0.1 -U postgres -D /tmp/pitr/data -X stream --checkpoint=fast")   # 1. 베이스 백업
    run(conn, "CREATE TABLE precious (id int, v text)")
    run(conn, "INSERT INTO precious SELECT i, 'keep' FROM generate_series(1, 10) i")
    time.sleep(1.1)
    target = q1(conn, "SELECT clock_timestamp()")                                                        # 2. 되돌아갈 시각 (삭제 직전)
    time.sleep(1.1)
    run(conn, "DROP TABLE precious")                                                                     # 3. 실수
    last = q1(conn, "SELECT pg_walfile_name(pg_switch_wal())")                                           # 4. 세그먼트를 끝내 아카이브로 넘긴다 (끝낸 세그먼트 이름)
    wait_for(lambda: q1(conn, "SELECT last_archived_wal >= %s FROM pg_stat_archiver", (last,)), timeout=60, what="archived")
    conf = f"""
port = 5434
listen_addresses = '127.0.0.1'
unix_socket_directories = '/tmp'
archive_mode = off
restore_command = 'cp /var/lib/postgresql/archive/%f %p'
recovery_target_time = '{target.isoformat()}'
recovery_target_action = 'promote'
hot_standby = on
max_prepared_transactions = 10
"""                                                                                                      # standby 처럼 primary 이상이어야 복구를 받아 준다 (아니면 recovery aborted because of insufficient parameter settings)
    pg(f"cat >> /tmp/pitr/data/postgresql.auto.conf <<'EOF'\n{conf}\nEOF\ntouch /tmp/pitr/data/recovery.signal")   # 5. 복구 설정 + recovery.signal
    pg("pg_ctl -D /tmp/pitr/data -l /tmp/pitr/log start -w -t 120")
    try:
        wait_for(lambda: pg("psql -h 127.0.0.1 -p 5434 -U postgres -tAc 'SELECT NOT pg_is_in_recovery()'", check=False).stdout.strip() == "t", timeout=120, what="pitr promoted")
        out = pg(f"psql -h 127.0.0.1 -p 5434 -U postgres -d {db} -tAc 'SELECT count(*) FROM precious'").stdout.strip()
        assert out == "10"                                                                              # DROP 직전 시점으로 돌아와 테이블이 살아 있다
        log = pg("cat /tmp/pitr/log").stdout
        assert "starting point-in-time recovery to " in log and "recovery stopping before commit of transaction" in log and "selected new timeline ID: 2" in log
        assert pg("psql -h 127.0.0.1 -p 5434 -U postgres -tAc 'SELECT timeline_id FROM pg_control_checkpoint()'").stdout.strip() == "2"
        assert pg(f"pg_dump -h 127.0.0.1 -p 5434 -U postgres -d {db} -t precious --data-only | grep -c keep").stdout.strip() == "10"   # 여기서 꺼내 운영에 되돌린다
    finally:
        pg("pg_ctl -D /tmp/pitr/data stop -m fast", check=False)
    with pytest.raises(psycopg.errors.UndefinedTable):
        q1(conn, "SELECT count(*) FROM precious")                                                       # 운영 쪽은 여전히 없다
    oldest_needed = pg("cat /tmp/pitr/data/backup_label.old | grep 'START WAL LOCATION' | sed 's/.*file \\(.*\\))/\\1/'").stdout.strip()
    n_before = int(pg("ls /var/lib/postgresql/archive | wc -l").stdout)
    pg(f"pg_archivecleanup /var/lib/postgresql/archive {oldest_needed}")                                 # 가장 오래된 베이스 백업보다 앞선 아카이브는 지운다
    n_after = int(pg("ls /var/lib/postgresql/archive | wc -l").stdout)
    assert n_after < n_before and pg("ls /var/lib/postgresql/archive | grep -v backup | sort | head -1").stdout.strip() >= oldest_needed[:24]   # (*.backup 히스토리 파일은 남긴다)
    pg("rm -rf /tmp/pitr /tmp/bk")


# ---- 권한과 RLS ----

def test_roles_privileges_default_privileges_and_ownership(db, admin, conn):
    run(admin, "CREATE ROLE analyst NOLOGIN")
    run(admin, "CREATE ROLE alice LOGIN PASSWORD 'alice-pw' IN ROLE analyst")
    run(conn, "CREATE TABLE sales (id int, amount int, cost int)")
    run(conn, "INSERT INTO sales VALUES (1, 100, 60)")
    try:
        a = connect(db, user="alice", password="alice-pw")
        with pytest.raises(psycopg.errors.InsufficientPrivilege, match="permission denied for table sales"):
            q1(a, "SELECT count(*) FROM sales")                                                           # 42501: 아무 권한도 없다
        run(conn, "GRANT SELECT (id, amount) ON sales TO analyst")                                       # 열 단위, 역할(그룹) 에
        assert q(a, "SELECT id, amount FROM sales") == [(1, 100)]
        with pytest.raises(psycopg.errors.InsufficientPrivilege, match="permission denied for table sales"):
            q1(a, "SELECT cost FROM sales")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            run(a, "INSERT INTO sales VALUES (2, 1, 1)")
        assert q1(a, "SELECT has_table_privilege('alice', 'sales', 'SELECT')") is False and q1(a, "SELECT has_column_privilege('alice', 'sales', 'amount', 'SELECT')") is True
        assert q1(a, "SELECT pg_has_role('alice', 'analyst', 'MEMBER')") is True
        with pytest.raises(psycopg.errors.InsufficientPrivilege, match="permission denied for schema public"):
            run(a, "CREATE TABLE alice_t (id int)")                                                       # 15+: public 스키마에 CREATE 가 PUBLIC 에서 회수됨
        run(conn, "CREATE TABLE later (id int)")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            q1(a, "SELECT count(*) FROM later")
        run(conn, "ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public GRANT SELECT ON TABLES TO analyst")   # 앞으로 postgres 가 만들 테이블
        run(conn, "CREATE TABLE later2 (id int)")
        assert q1(a, "SELECT count(*) FROM later2") == 0
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            q1(a, "SELECT count(*) FROM later")                                                           # 이미 있던 테이블엔 소급되지 않는다 (GRANT ... ALL TABLES IN SCHEMA)
        run(conn, "GRANT SELECT ON ALL TABLES IN SCHEMA public TO analyst")
        assert q1(a, "SELECT count(*) FROM later") == 0
        run(conn, "ALTER TABLE later OWNER TO alice")
        run(a, "ALTER TABLE later ADD COLUMN v int")                                                      # 소유자는 DDL 도 된다
        run(a, "INSERT INTO later VALUES (1, 1)")
        assert q1(conn, "SELECT tableowner FROM pg_tables WHERE tablename = 'later'") == "alice"
        with pytest.raises(psycopg.errors.DependentObjectsStillExist, match="cannot be dropped because some objects depend on it"):
            run(admin, "DROP ROLE alice")                                                                 # 객체를 소유한 역할은 못 지운다 (REASSIGN OWNED / DROP OWNED)
        run(conn, "REVOKE SELECT ON sales FROM analyst")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            q1(a, "SELECT id FROM sales")
        a.close()
    finally:
        run(conn, "ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public REVOKE SELECT ON TABLES FROM analyst")
        run(conn, "REASSIGN OWNED BY alice TO postgres")
        run(conn, "DROP OWNED BY alice")
        run(conn, "DROP OWNED BY analyst")
        run(admin, "DROP ROLE alice")
        run(admin, "DROP ROLE analyst")


def test_row_level_security(db, admin, conn):
    run(admin, "CREATE ROLE bob LOGIN PASSWORD 'bob-pw'")
    run(admin, "CREATE ROLE carol LOGIN PASSWORD 'carol-pw'")
    run(conn, "CREATE TABLE docs (id int PRIMARY KEY, owner text, body text)")
    run(conn, "INSERT INTO docs VALUES (1, 'bob', 'b1'), (2, 'carol', 'c1'), (3, 'bob', 'b2')")
    run(conn, "GRANT SELECT, INSERT, UPDATE, DELETE ON docs TO bob, carol")
    try:
        b = connect(db, user="bob", password="bob-pw")
        assert q1(b, "SELECT count(*) FROM docs") == 3                                                  # RLS 전: 권한만 있으면 전부
        run(conn, "ALTER TABLE docs ENABLE ROW LEVEL SECURITY")
        assert q1(b, "SELECT count(*) FROM docs") == 0                                                  # 켜기만 하면 기본 거부 (정책 없음)
        assert q1(conn, "SELECT count(*) FROM docs") == 3                                               # 소유자/superuser 는 우회
        run(conn, "CREATE POLICY own ON docs USING (owner = current_user)")                              # 모든 명령에 적용, USING = 보이는 행, WITH CHECK 는 USING 과 같게
        assert q(b, "SELECT id FROM docs ORDER BY id") == [(1,), (3,)]
        run(b, "INSERT INTO docs VALUES (4, 'bob', 'b3')")
        with pytest.raises(psycopg.errors.InsufficientPrivilege, match='new row violates row-level security policy for table "docs"'):
            run(b, "INSERT INTO docs VALUES (5, 'carol', 'fake')")                                        # 42501
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            run(b, "UPDATE docs SET owner = 'carol' WHERE id = 1")                                        # 자기 행을 남의 것으로 바꾸는 것도 WITH CHECK 위반
        assert run(b, "UPDATE docs SET body = 'x' WHERE id = 2").rowcount == 0                           # 남의 행은 보이지 않아 0 행 (오류 아님)
        assert run(b, "DELETE FROM docs WHERE id = 2").rowcount == 0
        run(conn, "CREATE POLICY admin_read ON docs FOR SELECT TO carol USING (true)")                    # carol 은 다 읽는다 (permissive 정책은 OR)
        c = connect(db, user="carol", password="carol-pw")
        assert q1(c, "SELECT count(*) FROM docs") == 4
        assert run(c, "DELETE FROM docs WHERE id = 1").rowcount == 0                                     # SELECT 정책이라 삭제엔 own 만 적용
        run(conn, "CREATE POLICY no_b2 ON docs AS RESTRICTIVE USING (body <> 'b2')")                     # restrictive 는 AND
        assert q(b, "SELECT id FROM docs ORDER BY id") == [(1,), (4,)]
        assert q(conn, "SELECT policyname, permissive, cmd, roles FROM pg_policies WHERE tablename = 'docs' ORDER BY 1") == [
            ("admin_read", "PERMISSIVE", "SELECT", ["carol"]), ("no_b2", "RESTRICTIVE", "ALL", ["public"]), ("own", "PERMISSIVE", "ALL", ["public"])]
        p = "\n".join(r[0] for r in q(b, "EXPLAIN (COSTS OFF) SELECT * FROM docs"))
        assert "Filter: ((body <> 'b2'::text) AND (owner = CURRENT_USER))" in p                          # 정책은 쿼리에 Filter 로 붙는다 (사용자 조건보다 먼저 평가, leakproof 함수만 앞에 올 수 있다)
        run(conn, "ALTER TABLE docs FORCE ROW LEVEL SECURITY")
        assert q1(conn, "SELECT count(*) FROM docs") == 4 and q1(conn, "SELECT rolbypassrls FROM pg_roles WHERE rolname = 'postgres'") is True   # FORCE 는 소유자에게도 적용하지만 superuser(BYPASSRLS) 는 여전히 우회
        b.close()
        c.close()
    finally:
        run(conn, "DROP TABLE docs")
        run(admin, "DROP ROLE bob")
        run(admin, "DROP ROLE carol")


def test_pg_hba_and_authentication_errors(db, admin):
    rules = rows(admin, "SELECT type, database, user_name, address, auth_method FROM pg_hba_file_rules ORDER BY rule_number")
    assert {"type": "host", "database": ["all"], "user_name": ["all"], "address": "all", "auth_method": "scram-sha-256"} in rules   # docker 이미지 기본: 외부는 scram
    assert rules[0]["type"] == "local" and rules[0]["auth_method"] == "trust"                             # 컨테이너 안 소켓은 trust (첫 매치 규칙이 이긴다)
    with pytest.raises(psycopg.OperationalError, match='password authentication failed for user "postgres"') as e:
        connect(db, password="wrong")
    assert q1(admin, "SELECT count(*) FROM pg_shadow WHERE usename = 'postgres' AND passwd LIKE 'SCRAM-SHA-256$%'") == 1   # 저장은 scram 해시
    assert q1(admin, "SHOW password_encryption") == "scram-sha-256"
    with pytest.raises(psycopg.OperationalError, match='password authentication failed for user "ghost"'):
        connect(db, user="ghost", password="x")                                                          # 없는 역할도 같은 메시지 (존재 여부를 숨긴다; 서버 로그엔 "does not exist")
    assert q1(admin, "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()") is False               # 이 환경은 평문 (운영은 ssl/hostssl)
