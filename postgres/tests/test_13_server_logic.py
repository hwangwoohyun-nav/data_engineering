"""notes/13-server-logic.md 의 증거. 함수 volatility 와 인덱스/플랜, 프로시저 트랜잭션 제어, 트리거(순서·transition table·WHEN·복제 모드), 이벤트 트리거, LISTEN/NOTIFY, MERGE vs ON CONFLICT, RETURNING OLD/NEW, CTE MATERIALIZED, LATERAL 을 확인한다."""
import time

import psycopg
import pytest

from conftest import SUB_PORT, connect, q, q1, rows, run, server_available, wait_for


def plan(conn, sql, verbose=False):
    return "\n".join(r[0] for r in q(conn, f"EXPLAIN (COSTS OFF{', VERBOSE' if verbose else ''}) " + sql))


# ---- 함수와 volatility ----

def test_volatility_affects_index_use_and_evaluation_count(conn):
    run(conn, "CREATE TABLE f13 (id int PRIMARY KEY, v int)")
    run(conn, "INSERT INTO f13 SELECT i, i FROM generate_series(1, 10000) i")
    run(conn, "CREATE INDEX f13_v ON f13 (v)")
    run(conn, "ANALYZE f13")
    run(conn, "CREATE FUNCTION f_vol() RETURNS int LANGUAGE plpgsql VOLATILE AS 'BEGIN RETURN 42; END'")   # (SQL 함수는 본문이 단순하면 인라인돼 volatility 와 무관하게 상수가 된다)
    run(conn, "CREATE FUNCTION f_stable() RETURNS int LANGUAGE plpgsql STABLE AS 'BEGIN RETURN 42; END'")
    run(conn, "CREATE FUNCTION f_imm(x int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS 'BEGIN RETURN x * 2; END'")
    p = plan(conn, "SELECT * FROM f13 WHERE v = f_vol()")
    assert "Seq Scan" in p and "Filter: (v = f_vol())" in p                                             # VOLATILE: 행마다 다를 수 있으니 인덱스 조건이 못 된다
    assert "Index Scan using f13_v" in plan(conn, "SELECT * FROM f13 WHERE v = f_stable()")            # STABLE: 문장 안에선 상수 취급 → 인덱스
    assert "Index Scan using f13_v" in plan(conn, "SELECT * FROM f13 WHERE v = f_imm(21)")
    assert "(v = 42)" in plan(conn, "SELECT * FROM f13 WHERE v = f_imm(21)")                            # IMMUTABLE 은 플랜 시점에 접힌다 (constant folding)
    assert "f_stable()" in plan(conn, "SELECT * FROM f13 WHERE v = f_stable()")                         # STABLE 은 실행 시점에 한 번
    with pytest.raises(psycopg.errors.InvalidObjectDefinition, match="functions in index expression must be marked IMMUTABLE"):
        run(conn, "CREATE INDEX ON f13 ((v + f_stable()))")
    run(conn, "CREATE INDEX f13_imm ON f13 (f_imm(v))")                                                 # 식 인덱스는 IMMUTABLE 만
    run(conn, "CREATE SEQUENCE calls13")
    run(conn, "CREATE FUNCTION f_count() RETURNS bigint LANGUAGE sql VOLATILE AS $$ SELECT nextval('calls13') $$")
    run(conn, "SELECT f_count() FROM generate_series(1, 5)")
    assert q1(conn, "SELECT last_value FROM calls13") == 5                                              # VOLATILE 은 행마다 호출
    run(conn, "CREATE FUNCTION f_count_stable() RETURNS bigint LANGUAGE plpgsql STABLE AS $$ BEGIN RETURN nextval('calls13'); END $$")
    run(conn, "SELECT f_count_stable() FROM generate_series(1, 5)")
    assert q1(conn, "SELECT last_value FROM calls13") == 10                                             # STABLE 로 거짓 선언해도 nextval 은 막히지 않는다 (호출 횟수도 보장 안 됨)
    run(conn, "CREATE TABLE side13 (a int)")
    run(conn, "CREATE FUNCTION f_write_stable() RETURNS void LANGUAGE plpgsql STABLE AS $$ BEGIN INSERT INTO side13 VALUES (1); END $$")
    with pytest.raises(psycopg.errors.FeatureNotSupported, match="INSERT is not allowed in a non-volatile function"):
        run(conn, "SELECT f_write_stable()")                                                             # SPI 가 read-only 로 돌아 DML 은 0A000
    assert q1(conn, "SELECT provolatile FROM pg_proc WHERE proname = 'f_imm'") == "i"


def test_sql_function_inlining_and_plpgsql_plan_caching(conn):
    run(conn, "CREATE FUNCTION double_v(r f13) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT r.v * 2'")
    assert "Output: (v * 2)" in plan(conn, "SELECT double_v(f13) FROM f13", verbose=True)               # 단순 SQL 함수는 인라인된다
    run(conn, """CREATE FUNCTION pl_double(x int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN RETURN x * 2; END $$""")
    assert "Output: pl_double(v)" in plan(conn, "SELECT pl_double(v) FROM f13", verbose=True)             # PL/pgSQL 은 인라인되지 않는다 (호출 비용)
    run(conn, """CREATE FUNCTION pl_lookup(k int) RETURNS int LANGUAGE plpgsql STABLE AS $$ DECLARE r int; BEGIN SELECT v INTO r FROM f13 WHERE id = k; RETURN r; END $$""")
    assert q1(conn, "SELECT pl_lookup(7)") == 7
    run(conn, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
    run(conn, "SELECT pg_stat_statements_reset()")
    run(conn, "SELECT sum(pl_lookup(id)) FROM f13 WHERE id <= 100")
    assert q1(conn, "SELECT calls FROM pg_stat_statements WHERE query LIKE 'SELECT v % FROM f13 WHERE id = k' AND toplevel = false") == 100   # 안의 SQL 은 프리페어드로 캐시돼 100번 실행 (track = all, toplevel = false; INTO 가 빠진 자리에 공백)
    run(conn, "CREATE FUNCTION tbl_rows(n int) RETURNS TABLE (id int, v int) LANGUAGE sql STABLE AS 'SELECT id, v FROM f13 WHERE id <= n'")
    assert q(conn, "SELECT * FROM tbl_rows(2)") == [(1, 1), (2, 2)]                                     # 집합 반환 함수는 FROM 에
    run(conn, "CREATE FUNCTION f_div(a int, b int) RETURNS numeric LANGUAGE sql AS 'SELECT a::numeric / b' STRICT")
    assert q1(conn, "SELECT f_div(1, NULL)") is None                                                    # STRICT: 인자에 NULL 이 있으면 호출하지 않고 NULL


# ---- 프로시저 ----

def test_procedure_transaction_control(db, conn):
    run(conn, "CREATE TABLE p13 (id int)")
    run(conn, """CREATE PROCEDURE batch_insert(n int) LANGUAGE plpgsql AS $$
        BEGIN
            FOR i IN 1..n LOOP
                INSERT INTO p13 VALUES (i);
                IF i % 2 = 0 THEN COMMIT; END IF;                                                      -- 프로시저 안에서 트랜잭션을 끊을 수 있다
            END LOOP;
            RAISE EXCEPTION 'boom after %', n;
        END $$""")
    with pytest.raises(psycopg.errors.RaiseException, match="boom after 5"):
        run(conn, "CALL batch_insert(5)")
    assert q(conn, "SELECT id FROM p13 ORDER BY id") == [(1,), (2,), (3,), (4,)]                       # 4 까지 커밋됐고 5 만 롤백
    c = connect(db, autocommit=False)
    with pytest.raises(psycopg.errors.InvalidTransactionTermination, match="invalid transaction termination"):
        run(c, "CALL batch_insert(2)")                                                                   # 트랜잭션 블록 안의 CALL 은 COMMIT 못 한다 (2D000)
    c.rollback()
    c.close()
    run(conn, "CREATE FUNCTION bad_commit() RETURNS void LANGUAGE plpgsql AS $$ BEGIN COMMIT; END $$")
    with pytest.raises(psycopg.errors.InvalidTransactionTermination):
        run(conn, "SELECT bad_commit()")                                                                 # 함수 안에선 autocommit 이라도 불가 (2D000)
    run(conn, "CREATE PROCEDURE out_proc(IN a int, OUT b int) LANGUAGE plpgsql AS $$ BEGIN b := a * 10; END $$")
    assert q(conn, "CALL out_proc(4, NULL)") == [(40,)]                                                 # OUT 인자는 결과 행으로


# ---- 트리거 ----

def test_row_and_statement_triggers_order_when_and_transition_tables(conn):
    run(conn, "CREATE TABLE t13 (id int PRIMARY KEY, v int, updated_at timestamptz)")
    run(conn, "CREATE TABLE audit13 (seq serial, what text)")
    run(conn, """CREATE FUNCTION trg_log() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO audit13 (what) VALUES (TG_NAME || ':' || TG_WHEN || ':' || TG_LEVEL || ':' || TG_OP || coalesce(':' || NEW.id, ''));
            IF TG_WHEN = 'BEFORE' AND TG_LEVEL = 'ROW' THEN
                NEW.updated_at := now();                                                                 -- BEFORE ROW 만 NEW 를 바꿀 수 있다
                IF NEW.v < 0 THEN RETURN NULL; END IF;                                                   -- NULL 반환 = 이 행을 건너뛴다
            END IF;
            RETURN NEW;
        END $$""")
    run(conn, "CREATE TRIGGER zz_before BEFORE INSERT OR UPDATE ON t13 FOR EACH ROW EXECUTE FUNCTION trg_log()")
    run(conn, "CREATE TRIGGER aa_before BEFORE INSERT OR UPDATE ON t13 FOR EACH ROW EXECUTE FUNCTION trg_log()")
    run(conn, "CREATE TRIGGER after_row AFTER INSERT OR UPDATE ON t13 FOR EACH ROW EXECUTE FUNCTION trg_log()")
    run(conn, "CREATE TRIGGER z_stmt AFTER INSERT ON t13 FOR EACH STATEMENT EXECUTE FUNCTION trg_log()")
    run(conn, "CREATE TRIGGER a_stmt_before BEFORE INSERT ON t13 FOR EACH STATEMENT EXECUTE FUNCTION trg_log()")
    run(conn, "INSERT INTO t13 (id, v) VALUES (1, 10), (2, -1)")
    assert [r[0] for r in q(conn, "SELECT what FROM audit13 ORDER BY seq")] == [
        "a_stmt_before:BEFORE:STATEMENT:INSERT",
        "aa_before:BEFORE:ROW:INSERT:1", "zz_before:BEFORE:ROW:INSERT:1",                                 # 같은 이벤트의 트리거는 이름 알파벳순
        "aa_before:BEFORE:ROW:INSERT:2",                                                                  # id 2 는 aa_before 가 NULL 을 돌려줘 그 뒤 BEFORE/AFTER 가 안 돈다 (행 생략)
        "after_row:AFTER:ROW:INSERT:1",                                                                   # AFTER ROW 는 문장 끝에 몰아서
        "z_stmt:AFTER:STATEMENT:INSERT"]
    assert q(conn, "SELECT id, updated_at IS NOT NULL FROM t13 ORDER BY id") == [(1, True)]            # v<0 행은 삽입되지 않았다
    run(conn, "DELETE FROM audit13")
    run(conn, "CREATE TRIGGER w_row AFTER UPDATE ON t13 FOR EACH ROW WHEN (OLD.v IS DISTINCT FROM NEW.v) EXECUTE FUNCTION trg_log()")   # 조건 트리거
    run(conn, "UPDATE t13 SET v = 10 WHERE id = 1")
    assert q1(conn, "SELECT count(*) FROM audit13 WHERE what LIKE 'w_row%'") == 0
    run(conn, "UPDATE t13 SET v = 11 WHERE id = 1")
    assert q1(conn, "SELECT count(*) FROM audit13 WHERE what LIKE 'w_row%'") == 1
    run(conn, """CREATE FUNCTION trg_tt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO audit13 (what) SELECT 'tt:' || count(*) || ':' || coalesce(sum(v), 0) FROM newrows;
            RETURN NULL;
        END $$""")
    run(conn, "CREATE TRIGGER tt AFTER INSERT ON t13 REFERENCING NEW TABLE AS newrows FOR EACH STATEMENT EXECUTE FUNCTION trg_tt()")   # transition table: 문장 단위로 한 번에
    run(conn, "INSERT INTO t13 (id, v) SELECT i, i FROM generate_series(100, 104) i")
    assert q(conn, "SELECT what FROM audit13 WHERE what LIKE 'tt:%'") == [("tt:5:510",)]
    assert q(conn, "SELECT tgname, tgenabled FROM pg_trigger WHERE tgrelid = 't13'::regclass AND NOT tgisinternal ORDER BY tgname") == [
        ("a_stmt_before", "O"), ("aa_before", "O"), ("after_row", "O"), ("tt", "O"), ("w_row", "O"), ("z_stmt", "O"), ("zz_before", "O")]
    run(conn, "ALTER TABLE t13 DISABLE TRIGGER after_row")
    assert q1(conn, "SELECT tgenabled FROM pg_trigger WHERE tgname = 'after_row'") == "D"
    run(conn, "ALTER TABLE t13 ENABLE TRIGGER after_row")


def test_triggers_and_logical_replication_apply(db, conn):
    if not server_available(SUB_PORT):
        pytest.skip("구독자가 없다")
    from test_12_logical_replication import PUB_CONNINFO
    run(conn, "CREATE TABLE r13 (id int PRIMARY KEY, v int)")
    run(conn, "CREATE PUBLICATION p13 FOR TABLE r13")
    with connect("postgres", port=SUB_PORT) as c:
        run(c, f"CREATE DATABASE {db}")
    sub = connect(db, port=SUB_PORT)
    try:
        run(sub, "CREATE TABLE r13 (id int PRIMARY KEY, v int)")
        run(sub, "CREATE TABLE fired13 (mode text, id int)")
        run(sub, """CREATE FUNCTION trg_fire() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO public.fired13 VALUES (TG_ARGV[0], NEW.id); RETURN NEW; END $$""")   # apply worker 는 search_path 가 비어 있으므로 스키마를 붙여야 한다
        run(sub, "CREATE TRIGGER t_origin AFTER INSERT ON r13 FOR EACH ROW EXECUTE FUNCTION trg_fire('origin')")                   # 기본 ENABLE: session_replication_role = origin 일 때만
        run(sub, "CREATE TRIGGER t_replica AFTER INSERT ON r13 FOR EACH ROW EXECUTE FUNCTION trg_fire('replica')")
        run(sub, "ALTER TABLE r13 ENABLE REPLICA TRIGGER t_replica")                                                                 # replica 모드(apply worker) 에서만
        run(sub, "CREATE TRIGGER t_always AFTER INSERT ON r13 FOR EACH ROW EXECUTE FUNCTION trg_fire('always')")
        run(sub, "ALTER TABLE r13 ENABLE ALWAYS TRIGGER t_always")
        assert q(sub, "SELECT tgname, tgenabled FROM pg_trigger WHERE tgrelid = 'r13'::regclass ORDER BY 1") == [("t_always", "A"), ("t_origin", "O"), ("t_replica", "R")]
        run(sub, f"CREATE SUBSCRIPTION s13 CONNECTION '{PUB_CONNINFO.format(db=db)}' PUBLICATION p13")
        wait_for(lambda: q1(sub, "SELECT count(*) FROM pg_subscription_rel WHERE srsubstate = 'r'") == 1, timeout=60)
        run(conn, "INSERT INTO r13 VALUES (1, 1)")
        wait_for(lambda: q1(sub, "SELECT count(*) FROM r13") == 1, timeout=60)
        time.sleep(0.5)
        assert q(sub, "SELECT mode FROM fired13 ORDER BY mode") == [("always",), ("replica",)]        # apply worker 는 session_replication_role = replica 로 돈다: 보통 트리거는 안 뛴다
        run(sub, "INSERT INTO r13 VALUES (2, 2)")                                                      # 구독자에서 직접 넣으면 origin
        assert q(sub, "SELECT mode FROM fired13 WHERE id = 2 ORDER BY mode") == [("always",), ("origin",)]
    finally:
        for (name,) in q(sub, "SELECT subname FROM pg_subscription"):
            run(sub, f"DROP SUBSCRIPTION {name}")
        sub.close()
        with connect("postgres", port=SUB_PORT) as c:
            run(c, f"DROP DATABASE {db} WITH (FORCE)")
        run(conn, "DROP PUBLICATION p13")


def test_event_trigger_catches_ddl(conn):
    run(conn, "CREATE TABLE ddl13 (cmd text, obj text)")
    run(conn, """CREATE FUNCTION ev_log() RETURNS event_trigger LANGUAGE plpgsql AS $$
        DECLARE r record;
        BEGIN
            FOR r IN SELECT * FROM pg_event_trigger_ddl_commands() LOOP
                INSERT INTO ddl13 VALUES (r.command_tag, r.object_identity);
            END LOOP;
        END $$""")
    run(conn, "CREATE EVENT TRIGGER ev13 ON ddl_command_end WHEN TAG IN ('CREATE TABLE', 'ALTER TABLE') EXECUTE FUNCTION ev_log()")
    run(conn, "CREATE TABLE ev_t (id int)")
    run(conn, "ALTER TABLE ev_t ADD COLUMN v int")
    run(conn, "CREATE INDEX ON ev_t (id)")                                                              # TAG 필터 밖
    assert q(conn, "SELECT cmd, obj FROM ddl13 ORDER BY cmd") == [("ALTER TABLE", "public.ev_t"), ("CREATE TABLE", "public.ev_t")]
    run(conn, """CREATE FUNCTION ev_block() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'DROP TABLE is blocked here'; END $$""")
    run(conn, "CREATE EVENT TRIGGER ev13_block ON ddl_command_start WHEN TAG IN ('DROP TABLE') EXECUTE FUNCTION ev_block()")
    with pytest.raises(psycopg.errors.RaiseException, match="DROP TABLE is blocked here"):
        run(conn, "DROP TABLE ev_t")                                                                    # ddl_command_start 에서 막으면 DDL 자체가 실패
    run(conn, "DROP EVENT TRIGGER ev13_block")
    run(conn, "DROP EVENT TRIGGER ev13")


# ---- LISTEN/NOTIFY ----

def test_listen_notify_delivered_at_commit(db, conn):
    listener = connect(db)
    run(listener, "LISTEN ch13")
    sender = connect(db, autocommit=False)
    run(sender, "NOTIFY ch13, 'in-tx'")
    run(sender, "SELECT pg_notify('ch13', 'dup')")
    run(sender, "SELECT pg_notify('ch13', 'dup')")                                                     # 같은 트랜잭션의 같은 (채널, payload) 는 하나로 합쳐진다
    time.sleep(0.3)
    gen = listener.notifies(timeout=0.5)
    assert list(gen) == []                                                                              # 커밋 전엔 전달되지 않는다
    sender.commit()
    got = [(n.channel, n.payload, n.pid == sender.info.backend_pid) for n in listener.notifies(timeout=2, stop_after=2)]
    assert got == [("ch13", "in-tx", True), ("ch13", "dup", True)]
    run(sender, "NOTIFY ch13, 'rolled back'")
    sender.rollback()
    assert list(listener.notifies(timeout=0.5)) == []
    assert q1(listener, "SELECT pg_listening_channels()") == "ch13"
    assert q1(conn, "SELECT pg_notification_queue_usage()") < 0.01                                      # 큐(기본 8GB) 사용률; 리스너가 안 받으면 찬다
    run(listener, "UNLISTEN ch13")
    sender.close()
    listener.close()


# ---- MERGE, ON CONFLICT, RETURNING OLD/NEW ----

def test_merge_vs_on_conflict_and_returning_old_new(conn):
    run(conn, "CREATE TABLE inv (sku text PRIMARY KEY, qty int, note text)")
    run(conn, "INSERT INTO inv VALUES ('a', 1, 'x'), ('b', 2, 'y')")
    r = q(conn, """INSERT INTO inv VALUES ('a', 10, 'new'), ('c', 3, 'z')
                   ON CONFLICT (sku) DO UPDATE SET qty = inv.qty + EXCLUDED.qty
                   RETURNING sku, old.qty AS old_qty, new.qty AS new_qty, (old.sku IS NULL) AS inserted""")   # 18+: RETURNING 에서 OLD/NEW
    assert sorted(r) == [("a", 1, 11, False), ("c", None, 3, True)]
    run(conn, "CREATE TABLE delta (sku text, qty int)")
    run(conn, "INSERT INTO delta VALUES ('a', -11), ('b', 5), ('b', 1), ('d', 4)")
    with pytest.raises(psycopg.errors.CardinalityViolation, match="MERGE command cannot affect row a second time"):
        run(conn, """MERGE INTO inv i USING delta d ON i.sku = d.sku
                     WHEN MATCHED THEN UPDATE SET qty = i.qty + d.qty
                     WHEN NOT MATCHED THEN INSERT VALUES (d.sku, d.qty, 'merged')""")                 # 소스 두 행이 같은 target 행에 매치되면 오류 (ON CONFLICT 도 같은 제약)
    run(conn, "DELETE FROM delta WHERE sku = 'b' AND qty = 1")
    r = rows(conn, """MERGE INTO inv i USING delta d ON i.sku = d.sku
                      WHEN MATCHED AND i.qty + d.qty <= 0 THEN DELETE
                      WHEN MATCHED THEN UPDATE SET qty = i.qty + d.qty
                      WHEN NOT MATCHED THEN INSERT VALUES (d.sku, d.qty, 'merged')
                      WHEN NOT MATCHED BY SOURCE THEN UPDATE SET note = 'untouched'                       -- 17+
                      RETURNING merge_action() AS action, d.sku AS src, i.sku, old.qty AS old_qty, new.qty AS new_qty""")
    assert sorted((x["action"], x["sku"]) for x in r) == [("DELETE", "a"), ("INSERT", "d"), ("UPDATE", "b"), ("UPDATE", "c")]
    assert q(conn, "SELECT sku, qty, note FROM inv ORDER BY sku") == [("b", 7, "y"), ("c", 3, "untouched"), ("d", 4, "merged")]
    with pytest.raises(psycopg.errors.UniqueViolation):
        run(conn, "INSERT INTO inv VALUES ('b', 0, '')")                                                 # MERGE 는 동시 INSERT 경쟁을 막지 않는다; 단일 키 upsert 는 ON CONFLICT
    run(conn, "INSERT INTO inv VALUES ('b', 0, '') ON CONFLICT DO NOTHING")


def test_cte_materialization_and_lateral(conn):
    p = plan(conn, "WITH c AS (SELECT * FROM f13) SELECT * FROM c WHERE id = 5")
    assert "CTE Scan" not in p and "Index Scan using f13_pkey" in p                                     # 12+: 한 번 참조되는 CTE 는 인라인돼 조건이 밀려 들어간다
    p = plan(conn, "WITH c AS MATERIALIZED (SELECT * FROM f13) SELECT * FROM c WHERE id = 5")
    assert "CTE Scan on c" in p and "Seq Scan on f13" in p                                              # MATERIALIZED: 최적화 경계 (전체를 만들고 거른다)
    p = plan(conn, "WITH c AS (SELECT * FROM f13) SELECT * FROM c WHERE id = 5 UNION ALL SELECT * FROM c WHERE id = 6")
    assert "CTE Scan on c" in p                                                                         # 두 번 참조되면 기본이 materialize
    p = plan(conn, "WITH c AS (SELECT * FROM f13 WHERE v = f_count()::int) SELECT * FROM c WHERE id = 5")
    assert "CTE Scan on c" in p                                                                         # VOLATILE 함수가 있으면 인라인하지 않는다 (한 번만 평가 보장)
    run(conn, "CREATE TABLE grp (g int PRIMARY KEY)")
    run(conn, "INSERT INTO grp VALUES (1), (2)")
    r = q(conn, """SELECT g.g, top.id, top.v FROM grp g
                   LEFT JOIN LATERAL (SELECT id, v FROM f13 WHERE v % 2 = g.g % 2 ORDER BY id DESC LIMIT 2) top ON true
                   ORDER BY g.g, top.id DESC""")
    assert r == [(1, 9999, 9999), (1, 9997, 9997), (2, 10000, 10000), (2, 9998, 9998)]                 # LATERAL: 왼쪽 행마다 서브쿼리 (그룹별 top-N)
    assert "Nested Loop" in plan(conn, "SELECT * FROM grp g, LATERAL (SELECT id FROM f13 WHERE v % 2 = g.g % 2 ORDER BY id DESC LIMIT 2) s")   # LIMIT 이 있으면 행마다 다시 실행 (Nested Loop)
    assert "Hash Join" in plan(conn, "SELECT * FROM grp g, LATERAL (SELECT id FROM f13 WHERE id = g.g) s")   # 단순 상관 조건은 보통 조인으로 평탄화된다
