"""notes/15-data-engineering.md 의 증거. 대량 적재 4종 비교, 인덱스 나중에/UNLOGGED, 멱등 upsert, SKIP LOCKED 큐와 bloat, 큰 테이블 마이그레이션(ADD COLUMN DEFAULT, NOT VALID, 배치 DELETE vs 파티션 DROP), Debezium 체크리스트, pg_stat_statements 루틴, 다른 주제가 보는 카탈로그를 확인한다."""
import threading
import time

import psycopg
import pytest

from conftest import PASSWORD, connect, q, q1, rows, run, wait_for

N = 5000


def timed(fn):
    t = time.perf_counter()
    fn()
    return time.perf_counter() - t


def wal_for(conn, fn):
    a = q1(conn, "SELECT pg_current_wal_lsn()")
    fn()
    return int(q1(conn, "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), %s)", (a,)))


# ---- 대량 적재 ----

def test_bulk_load_methods(db, conn):
    run(conn, "CREATE TABLE load (id int, v text, ts timestamptz DEFAULT now())")
    data = [(i, f"v{i}") for i in range(N)]
    def single_autocommit():
        with connect(db) as c:
            for r in data:
                c.execute("INSERT INTO load (id, v) VALUES (%s, %s)", r)                                 # 행마다 트랜잭션 = 행마다 WAL fsync
    def single_one_tx():
        with connect(db, autocommit=False) as c:
            for r in data:
                c.execute("INSERT INTO load (id, v) VALUES (%s, %s)", r)
            c.commit()
    def many():
        with connect(db, autocommit=False) as c:
            c.cursor().executemany("INSERT INTO load (id, v) VALUES (%s, %s)", data)                     # psycopg 3: 내부적으로 pipeline + prepared
            c.commit()
    def pipeline():
        with connect(db, autocommit=False) as c, c.pipeline():
            cur = c.cursor()
            for r in data:
                cur.execute("INSERT INTO load (id, v) VALUES (%s, %s)", r)                                # 응답을 기다리지 않고 보낸다 (왕복 제거)
            c.commit()
    def copy():
        with connect(db) as c, c.cursor().copy("COPY load (id, v) FROM STDIN") as cp:
            for r in data:
                cp.write_row(r)                                                                            # 한 스트림, 파싱/플래닝 없음
    t = {name: timed(fn) for name, fn in [("single_autocommit", single_autocommit), ("single_one_tx", single_one_tx), ("executemany", many), ("pipeline", pipeline), ("copy", copy)]}
    assert q1(conn, "SELECT count(*) FROM load") == N * 5
    assert t["copy"] < t["executemany"] < t["single_one_tx"] < t["single_autocommit"]                     # 빠른 순: COPY < executemany/pipeline < 한 트랜잭션의 단건 < autocommit 단건
    assert t["single_autocommit"] > 3 * t["single_one_tx"] and t["copy"] * 5 < t["single_one_tx"]
    assert abs(t["pipeline"] - t["executemany"]) < max(t["pipeline"], t["executemany"])                   # 둘은 같은 기법
    run(conn, "TRUNCATE load")
    w_copy = wal_for(conn, copy)
    run(conn, "TRUNCATE load")
    w_single = wal_for(conn, single_one_tx)
    assert w_copy < w_single                                                                               # COPY 는 페이지 단위로 묶어 WAL 도 적다


def test_index_after_load_and_unlogged(conn):
    big = "SELECT i, md5(i::text) FROM generate_series(1, 200000) i"
    run(conn, "CREATE TABLE with_idx (id int, h text)")
    run(conn, "CREATE INDEX with_idx_h ON with_idx (h)")
    t_with = timed(lambda: run(conn, f"INSERT INTO with_idx {big}"))                                      # 인덱스를 행마다 갱신
    run(conn, "CREATE TABLE no_idx (id int, h text)")
    t_without = timed(lambda: run(conn, f"INSERT INTO no_idx {big}")) + timed(lambda: run(conn, "CREATE INDEX no_idx_h ON no_idx (h)"))   # 적재 뒤 정렬해서 한 번에
    assert t_without < t_with
    run(conn, "CREATE UNLOGGED TABLE ul (id int, h text)")
    w_ul = wal_for(conn, lambda: run(conn, f"INSERT INTO ul {big}"))
    run(conn, "CREATE TABLE lg (id int, h text)")
    w_lg = wal_for(conn, lambda: run(conn, f"INSERT INTO lg {big}"))
    assert w_ul < w_lg / 50                                                                                # UNLOGGED: WAL 거의 없음 (크래시 때 비워진다, 복제 안 됨)
    size = q1(conn, "SELECT pg_relation_size('ul')")
    w_set = wal_for(conn, lambda: run(conn, "ALTER TABLE ul SET LOGGED"))
    assert w_set > size                                                                                    # LOGGED 로 바꾸는 순간 테이블 전체가 WAL 로 (스테이징은 UNLOGGED, 최종본은 LOGGED)
    assert q1(conn, "SELECT relpersistence FROM pg_class WHERE relname = 'ul'") == "p"


def test_idempotent_upsert_skips_unchanged_rows(conn):
    run(conn, "CREATE TABLE dim (k int PRIMARY KEY, a int, b text)")
    batch = [(i, i, f"b{i}") for i in range(1000)]
    sql = """INSERT INTO dim (k, a, b) VALUES (%s, %s, %s)
             ON CONFLICT (k) DO UPDATE SET a = EXCLUDED.a, b = EXCLUDED.b
             WHERE (dim.a, dim.b) IS DISTINCT FROM (EXCLUDED.a, EXCLUDED.b)"""                            # 같은 값이면 UPDATE 를 건너뛴다 (죽은 튜플/WAL/트리거 절약)
    conn.cursor().executemany(sql, batch)
    run(conn, "SELECT pg_stat_force_next_flush()")
    run(conn, "SELECT 1")
    first = rows(conn, "SELECT n_tup_ins, n_tup_upd, n_dead_tup FROM pg_stat_user_tables WHERE relname = 'dim'")[0]
    xmaxs = q(conn, "SELECT xmax FROM dim ORDER BY k LIMIT 3")
    conn.cursor().executemany(sql, batch)                                                                  # 같은 배치 재실행 (재시도/재처리)
    run(conn, "SELECT pg_stat_force_next_flush()")
    run(conn, "SELECT 1")
    second = rows(conn, "SELECT n_tup_ins, n_tup_upd, n_dead_tup FROM pg_stat_user_tables WHERE relname = 'dim'")[0]
    assert first == {"n_tup_ins": 1000, "n_tup_upd": 0, "n_dead_tup": 0} and second == first              # 멱등: 두 번째는 아무것도 안 바꿨다
    assert xmaxs == [("0",)] * 3 and q(conn, "SELECT xmax FROM dim ORDER BY k LIMIT 3") != xmaxs            # 그래도 충돌 행은 잠근다 (xmax 에 잠금 기록 → 페이지는 더티)
    batch[0] = (0, 99, "changed")
    conn.cursor().executemany(sql, batch)
    run(conn, "SELECT pg_stat_force_next_flush()")
    run(conn, "SELECT 1")
    assert q(conn, "SELECT n_tup_upd, n_dead_tup FROM pg_stat_user_tables WHERE relname = 'dim'") == [(1, 1)]   # 바뀐 한 행만


# ---- 큐 ----

def test_queue_skip_locked_and_bloat(db, conn):
    run(conn, "CREATE TABLE jobs (id serial PRIMARY KEY, state text DEFAULT 'todo', payload text) WITH (fillfactor = 50)")   # 큐 테이블은 fillfactor 를 낮춰 HOT 여유를 둔다
    run(conn, "INSERT INTO jobs (payload) SELECT 'p' || i FROM generate_series(1, 1000) i")
    w1 = connect(db, autocommit=False)
    w2 = connect(db, autocommit=False)
    j1 = q1(w1, "SELECT id FROM jobs WHERE state = 'todo' ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1")
    j2 = q1(w2, "SELECT id FROM jobs WHERE state = 'todo' ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1")
    assert (j1, j2) == (1, 2)                                                                               # 잠긴 행은 건너뛰고 다음 행 (두 워커가 다른 일을 집는다)
    w3 = connect(db, autocommit=False)
    with pytest.raises(psycopg.errors.LockNotAvailable):
        q1(w3, "SELECT id FROM jobs WHERE id = 1 FOR UPDATE NOWAIT")                                       # 55P03: 기다리지 않고 실패
    w3.rollback()
    w3.close()
    run(w1, "UPDATE jobs SET state = 'done' WHERE id = %s", (j1,))
    w1.commit()
    w2.rollback()                                                                                           # 워커 2 가 죽으면 행이 다시 풀린다
    assert q1(conn, "SELECT id FROM jobs WHERE state = 'todo' ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1") == 2
    w1.close()
    w2.close()
    pages = lambda: q1(conn, "SELECT pg_relation_size('jobs') / 8192")
    hot = lambda: (run(conn, "SELECT pg_stat_force_next_flush()"), run(conn, "SELECT 1"), q(conn, "SELECT n_tup_upd, n_tup_hot_upd FROM pg_stat_user_tables WHERE relname = 'jobs'")[0])[2]
    run(conn, "ALTER TABLE jobs SET (autovacuum_enabled = false)")
    def churn():
        for _ in range(5):
            run(conn, "UPDATE jobs SET state = 'done' WHERE state = 'todo'")
            run(conn, "UPDATE jobs SET state = 'todo'")                                                    # 큐 테이블은 UPDATE 가 많다
    p0 = pages()
    churn()
    upd, hot_upd = hot()
    assert hot_upd > upd * 0.95 and pages() <= p0 + 2                                                      # fillfactor 50 + state 에 인덱스 없음: HOT 갱신 + 페이지 안 pruning 으로 크기가 안 자란다
    run(conn, "CREATE INDEX jobs_state ON jobs (state)")                                                   # 큐는 보통 state 로 찾으니 인덱스를 걸고 싶다 → 바뀌는 열에 인덱스 = HOT 불가
    p1 = pages()
    churn()
    assert hot()[1] == hot_upd and pages() > p1 * 3                                                        # 새 버전이 새 페이지로 가고 인덱스 항목도 늘어난다 (bloat)
    p2 = pages()
    run(conn, "ALTER TABLE jobs SET (autovacuum_enabled = true)")
    wait_for(lambda: q1(conn, "SELECT n_dead_tup FROM pg_stat_user_tables WHERE relname = 'jobs'") < 100, timeout=60, what="autovacuum")   # autovacuum_naptime 5s
    assert pages() == p2                                                                                   # VACUUM 은 공간을 재사용 가능하게 할 뿐 파일을 줄이지 않는다 (VACUUM FULL/pg_repack, 또는 처리된 행을 지우는 대신 파티션 DROP)


# ---- 마이그레이션 ----

def test_add_column_default_not_valid_and_delete_vs_drop_partition(conn):
    run(conn, "CREATE TABLE mig (id int PRIMARY KEY, v int)")
    run(conn, "INSERT INTO mig SELECT i, i FROM generate_series(1, 200000) i")
    node = q1(conn, "SELECT pg_relation_filenode('mig')")
    t_const = timed(lambda: run(conn, "ALTER TABLE mig ADD COLUMN c1 int NOT NULL DEFAULT 0"))
    assert q1(conn, "SELECT pg_relation_filenode('mig')") == node and t_const < 0.5                        # 11+: 상수 DEFAULT 는 카탈로그에만 (attmissingval), 재작성 없음
    assert q(conn, "SELECT atthasmissing, attmissingval FROM pg_attribute WHERE attrelid = 'mig'::regclass AND attname = 'c1'") == [(True, "{0}")]
    run(conn, "ALTER TABLE mig ADD COLUMN c2 timestamptz DEFAULT clock_timestamp()")
    assert q1(conn, "SELECT pg_relation_filenode('mig')") != node                                           # VOLATILE DEFAULT 는 행마다 값이 달라 테이블 재작성 (긴 ACCESS EXCLUSIVE)
    run(conn, "ALTER TABLE mig ADD CONSTRAINT v_pos CHECK (v > 0) NOT VALID")                               # 기존 행 검사 없이 즉시 (새 행만 검사)
    assert q1(conn, "SELECT convalidated FROM pg_constraint WHERE conname = 'v_pos'") is False
    with pytest.raises(psycopg.errors.CheckViolation):
        run(conn, "INSERT INTO mig (id, v) VALUES (0, -1)")
    run(conn, "ALTER TABLE mig VALIDATE CONSTRAINT v_pos")                                                  # 나중에 SHARE UPDATE EXCLUSIVE 로 전체 검사 (쓰기를 막지 않음)
    assert q1(conn, "SELECT convalidated FROM pg_constraint WHERE conname = 'v_pos'") is True
    run(conn, "CREATE TABLE ref (id int PRIMARY KEY)")
    run(conn, "INSERT INTO ref SELECT i FROM generate_series(1, 200000) i")
    run(conn, "ALTER TABLE mig ADD CONSTRAINT fk FOREIGN KEY (v) REFERENCES ref (id) NOT VALID")
    run(conn, "ALTER TABLE mig VALIDATE CONSTRAINT fk")
    size = q1(conn, "SELECT pg_relation_size('mig')")
    deleted = 0
    while True:
        n = run(conn, "DELETE FROM mig WHERE ctid = ANY(ARRAY(SELECT ctid FROM mig WHERE id <= 100000 LIMIT 20000))").rowcount   # 배치 DELETE: 짧은 트랜잭션, 잠금/WAL 분산
        deleted += n
        if n == 0:
            break
    assert deleted == 100000 and q1(conn, "SELECT pg_relation_size('mig')") == size                       # 지워도 파일은 그대로 (VACUUM 뒤에도 끝부분만 잘린다)
    run(conn, "CREATE TABLE ev (id int, d date) PARTITION BY RANGE (d)")
    run(conn, "CREATE TABLE ev_old PARTITION OF ev FOR VALUES FROM ('2024-01-01') TO ('2024-02-01')")
    run(conn, "CREATE TABLE ev_new PARTITION OF ev FOR VALUES FROM ('2024-02-01') TO ('2024-03-01')")
    run(conn, "INSERT INTO ev SELECT i, '2024-01-15' FROM generate_series(1, 100000) i")
    run(conn, "INSERT INTO ev SELECT i, '2024-02-15' FROM generate_series(1, 1000) i")
    before = q1(conn, "SELECT pg_total_relation_size('ev_old')")
    t_drop = timed(lambda: run(conn, "DROP TABLE ev_old"))                                                  # 파티션 DROP: 즉시, 공간 반환, 죽은 튜플 없음
    assert t_drop < 0.5 and before > 3_000_000 and q1(conn, "SELECT count(*) FROM ev") == 1000


# ---- Debezium 체크리스트 ----

def test_debezium_checklist(db, admin, conn):
    assert q1(conn, "SHOW wal_level") == "logical"                                                         # 1. wal_level = logical (재시작 필요)
    s = dict(q(conn, "SELECT name, setting::int FROM pg_settings WHERE name IN ('max_replication_slots', 'max_wal_senders')"))
    used = q1(conn, "SELECT count(*) FROM pg_replication_slots")
    assert s["max_replication_slots"] - used >= 1 and s["max_wal_senders"] >= 2                            # 2. 슬롯/센더 여유 (커넥터 하나 = 슬롯 1 + 센더 1)
    assert q(conn, "SELECT setting, unit FROM pg_settings WHERE name = 'max_slot_wal_keep_size'") == [("1024", "MB")]   # 3. 커넥터가 멈춰도 디스크가 안 차게 상한
    run(admin, "CREATE ROLE dbz REPLICATION LOGIN PASSWORD 'dbz-pw'")                                     # 4. REPLICATION + LOGIN 역할
    try:
        run(conn, "CREATE TABLE cdc_ok (id int PRIMARY KEY, v text)")
        run(conn, "CREATE TABLE cdc_nokey (a int, v text)")
        run(conn, "GRANT SELECT ON ALL TABLES IN SCHEMA public TO dbz")                                    # 5. 초기 스냅샷용 SELECT
        run(conn, "CREATE PUBLICATION dbz_publication FOR TABLE cdc_ok, cdc_nokey")                         # 6. publication (커넥터가 만들게 하려면 CREATE 권한, 보통 미리 만든다)
        nokey = q(conn, """SELECT c.relname FROM pg_publication_tables pt JOIN pg_class c ON c.relname = pt.tablename AND c.relnamespace = pt.schemaname::regnamespace
                           WHERE pt.pubname = 'dbz_publication' AND c.relreplident = 'd' AND NOT EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary)""")
        assert nokey == [("cdc_nokey",)]                                                                    # 7. PK 없는 테이블: UPDATE/DELETE 가 막힌다 → REPLICA IDENTITY FULL
        run(conn, "ALTER TABLE cdc_nokey REPLICA IDENTITY FULL")
        with connect(db, user="dbz", password="dbz-pw", replication="database") as r:                     # 8. 커넥터가 하는 일: 복제 프로토콜로 슬롯 생성
            sysid, tli, xlogpos, dbname = q(r, "IDENTIFY_SYSTEM")[0]
            slot = rows(r, "CREATE_REPLICATION_SLOT debezium LOGICAL pgoutput")[0]
            assert slot["slot_name"] == "debezium" and slot["output_plugin"] == "pgoutput" and slot["consistent_point"] and slot["snapshot_name"]   # snapshot_name 으로 스냅샷과 스트림을 잇는다
        assert q(conn, "SELECT plugin, active, database FROM pg_replication_slots WHERE slot_name = 'debezium'") == [("pgoutput", False, db)]
        run(conn, "INSERT INTO cdc_ok VALUES (1, 'a')")
        run(conn, "UPDATE cdc_nokey SET v = 'x' WHERE false")
        run(conn, "SELECT pg_logical_emit_message(false, 'heartbeat', 'dbz', true)")                        # 9. heartbeat: 변경 없는 DB 에서도 LSN 전진 (heartbeat.interval.ms / heartbeat.action.query). flush=true 가 없으면 WAL 버퍼에만 있어 디코딩이 못 본다
        msgs = q(conn, "SELECT substr(encode(data, 'escape'), 1, 1) FROM pg_logical_slot_get_binary_changes('debezium', NULL, NULL, 'proto_version', '1', 'publication_names', 'dbz_publication', 'messages', 'true')")
        assert [m[0] for m in msgs] == ["B", "R", "I", "C", "M"]                                            # 커넥터가 받는 스트림 (M = 논리 메시지)
        lag = q1(conn, "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) FROM pg_replication_slots WHERE slot_name = 'debezium'")
        assert lag < 1_000_000                                                                              # 10. 모니터링: 슬롯 lag (커넥터가 멈추면 자란다) 와 pg_stat_replication
        dbz = connect(db, user="dbz", password="dbz-pw")
        assert q1(dbz, "SELECT count(*) FROM cdc_ok") == 1                                                  # 스냅샷 읽기 가능
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            run(dbz, "CREATE PUBLICATION p2 FOR TABLE cdc_ok")                                              # DB CREATE 권한이 없으면 커넥터가 publication 을 못 만든다
        dbz.close()
    finally:
        run(conn, "SELECT pg_drop_replication_slot('debezium') FROM pg_replication_slots WHERE slot_name = 'debezium'")   # 11. 커넥터를 지울 땐 슬롯도 지운다 (안 지우면 WAL 이 쌓인다)
        run(conn, "DROP PUBLICATION IF EXISTS dbz_publication")
        run(conn, "DROP OWNED BY dbz")
        run(admin, "DROP ROLE dbz")


# ---- 느린 쿼리 루틴, 카탈로그 ----

def test_slow_query_routine(conn):
    run(conn, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
    run(conn, "CREATE TABLE evt (id int, user_id int, v text)")
    run(conn, "INSERT INTO evt SELECT i, i % 1000, 'x' FROM generate_series(1, 300000) i")
    run(conn, "ANALYZE evt")
    run(conn, "SELECT pg_stat_statements_reset()")
    for u in range(20):
        q1(conn, "SELECT count(*) FROM evt WHERE user_id = %s", (u,))                                       # 앱이 자주 날리는 쿼리 (인덱스 없음)
    q1(conn, "SELECT max(id) FROM evt")
    top = rows(conn, """SELECT query, calls, round(total_exec_time::numeric, 1) AS total_ms, round(mean_exec_time::numeric, 2) AS mean_ms,
                               shared_blks_hit + shared_blks_read AS blks
                        FROM pg_stat_statements WHERE query LIKE 'SELECT%evt%' ORDER BY total_exec_time DESC LIMIT 1""")[0]
    assert top["query"] == "SELECT count(*) FROM evt WHERE user_id = $1" and top["calls"] == 20              # 1. 총 시간 순으로 범인 찾기 (정규화된 텍스트)
    plan = "\n".join(r[0] for r in q(conn, "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*) FROM evt WHERE user_id = 7"))
    assert "Seq Scan on evt" in plan and "Rows Removed by Filter" in plan                                  # 2. EXPLAIN ANALYZE 로 왜 느린지
    run(conn, "CREATE INDEX CONCURRENTLY evt_user ON evt (user_id)")                                      # 3. 고치기 (운영 중엔 CONCURRENTLY)
    plan = "\n".join(r[0] for r in q(conn, "EXPLAIN (COSTS OFF) SELECT count(*) FROM evt WHERE user_id = 7"))
    assert "evt_user" in plan
    before_mean = top["mean_ms"]
    run(conn, "SELECT pg_stat_statements_reset()")
    for u in range(20):
        q1(conn, "SELECT count(*) FROM evt WHERE user_id = %s", (u,))
    after = rows(conn, "SELECT round(mean_exec_time::numeric, 2) AS mean_ms, shared_blks_hit + shared_blks_read AS blks FROM pg_stat_statements WHERE query = 'SELECT count(*) FROM evt WHERE user_id = $1'")[0]
    assert after["mean_ms"] < before_mean / 5 and after["blks"] < top["blks"] / 10                          # 4. 같은 queryid 로 전후 비교
    assert q1(conn, "SELECT dealloc FROM pg_stat_statements_info") >= 0                                     # pg_stat_statements.max(5000) 넘으면 적게 쓰인 항목부터 버린다


def test_catalog_views_other_tools_read(conn):
    run(conn, "CREATE TABLE cat15 (id int PRIMARY KEY, name text NOT NULL, amt numeric(10, 2))")
    run(conn, "COMMENT ON COLUMN cat15.amt IS 'KRW'")
    assert q(conn, "SELECT column_name, data_type, is_nullable, numeric_precision, numeric_scale FROM information_schema.columns WHERE table_name = 'cat15' ORDER BY ordinal_position") == [
        ("id", "integer", "NO", 32, 0), ("name", "text", "NO", None, None), ("amt", "numeric", "YES", 10, 2)]   # Trino/dbt/Debezium 스키마 조회가 읽는 표준 뷰
    assert q(conn, "SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull, col_description(a.attrelid, a.attnum) FROM pg_attribute a WHERE a.attrelid = 'cat15'::regclass AND a.attnum > 0 ORDER BY a.attnum") == [
        ("id", "integer", True, None), ("name", "text", True, None), ("amt", "numeric(10,2)", False, "KRW")]   # 같은 정보의 원본 (pg_catalog: 빠르고 PG 전용 정보까지)
    assert "pg_attribute" in q1(conn, "SELECT pg_get_viewdef('information_schema.columns'::regclass)")
    assert q1(conn, "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'cat15'") == 1
    assert q1(conn, "SELECT obj_description('cat15'::regclass) IS NULL")
    assert q(conn, "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'cat15'::regclass AND contype = 'p'") == [("cat15_pkey", "PRIMARY KEY (id)")]   # Debezium 이 키 열을 찾는 곳
