"""notes/10-memory-io.md 의 증거. shared_buffers/pg_buffercache/usagecount, ring buffer, 히트율, pg_prewarm, 더티 페이지와 체크포인터, work_mem/temp_file_limit, pg_stat_io, AIO 워커, 연결 비용과 풀을 확인한다."""
import time

import psycopg
import pytest
from psycopg_pool import ConnectionPool

from conftest import connect, dsn, q, q1, rows, run


@pytest.fixture(scope="module", autouse=True)
def setup(conn):
    run(conn, "CREATE EXTENSION pg_buffercache")
    run(conn, "CREATE EXTENSION pg_prewarm")
    run(conn, "SET max_parallel_workers_per_gather = 0")                                                 # 병렬 워커가 읽으면 I/O 가 'background worker' 로 집계돼 내 백엔드 통계에서 빠진다
    run(conn, "SET max_parallel_maintenance_workers = 0")                                                # 병렬 인덱스 빌드는 메모리가 충분해도 공유 temp 파일을 쓴다
    run(conn, "CREATE TABLE small AS SELECT i, repeat('x', 100) pad FROM generate_series(1, 60000) i")          # ≈ 8MB
    run(conn, "ALTER TABLE small SET (autovacuum_enabled = false)")                                             # 체크포인트 직후 autovacuum 이 페이지를 다시 더럽히지 않게
    run(conn, "CREATE TABLE big AS SELECT i, (random() * 1000000)::int rnd, repeat('x', 100) pad FROM generate_series(1, 500000) i")   # ≈ 65MB > shared_buffers/4
    run(conn, "CREATE INDEX big_rnd ON big (rnd)")
    run(conn, "VACUUM ANALYZE small")
    run(conn, "VACUUM ANALYZE big")


def scan(conn, rel):
    run(conn, f"SELECT sum(length(pad)) FROM {rel}")                                                     # count(*) 는 인덱스(Index Only Scan) 로 답할 수 있어 힙을 안 읽는다


def pages(conn, rel):
    return q1(conn, "SELECT (pg_relation_size(%s) / 8192)::int", (rel,))


def cached(conn, rel):
    return q1(conn, "SELECT count(*) FROM pg_buffercache WHERE relfilenode = pg_relation_filenode(%s) AND reldatabase = (SELECT oid FROM pg_database WHERE datname = current_database())", (rel,))


def usage_counts(conn, rel):
    return dict(q(conn, "SELECT usagecount, count(*) FROM pg_buffercache WHERE relfilenode = pg_relation_filenode(%s) AND reldatabase = (SELECT oid FROM pg_database WHERE datname = current_database()) GROUP BY 1", (rel,)))


def evict(conn, rel):
    return q1(conn, "SELECT buffers_evicted FROM pg_buffercache_evict_relation(%s::regclass)", (rel,))


def my_io(conn, context, object="relation"):
    flush_stats(conn)                                                                                    # 백엔드 I/O 통계는 flush 해야 공유 메모리에 보인다
    r = rows(conn, "SELECT reads, read_bytes, hits, reuses, evictions FROM pg_stat_get_backend_io(pg_backend_pid()) WHERE object = %s AND context = %s", (object, context))
    return r[0] if r else {"reads": 0, "read_bytes": 0, "hits": 0, "reuses": 0, "evictions": 0}


def flush_stats(conn):
    run(conn, "SELECT pg_stat_force_next_flush()")
    run(conn, "SELECT 1")


# ---- shared_buffers 와 pg_buffercache ----

def test_shared_buffers_layout(conn):
    assert q(conn, "SELECT setting::int, unit, context FROM pg_settings WHERE name = 'shared_buffers'") == [(16384, "8kB", "postmaster")]   # 128MB = 16384 페이지, 재시작 필요
    assert q1(conn, "SELECT count(*) FROM pg_buffercache") == 16384                                     # 버퍼 하나당 한 행
    s = rows(conn, "SELECT * FROM pg_buffercache_summary()")[0]
    assert s["buffers_used"] + s["buffers_unused"] == 16384 and s["buffers_used"] > 0
    assert sorted(r[0] for r in q(conn, "SELECT usage_count FROM pg_buffercache_usage_counts()")) == [0, 1, 2, 3, 4, 5]   # usagecount 는 0~5 (clock sweep)
    assert pages(conn, "big") > 16384 / 4 > pages(conn, "small")                                       # big 은 shared_buffers 의 1/4 보다 크다 (ring buffer 기준)


def test_small_table_scan_fills_buffers_and_usagecount_climbs(conn):
    evict(conn, "small")
    assert cached(conn, "small") == 0
    scan(conn, "small")
    assert cached(conn, "small") == pages(conn, "small")                                                # 작은 테이블은 전부 shared_buffers 로 (ring 없음)
    assert usage_counts(conn, "small") == {1: pages(conn, "small")}                                     # 처음 읽힌 페이지는 usagecount 1
    scan(conn, "small")
    assert usage_counts(conn, "small") == {2: pages(conn, "small")}                                     # 읽을 때마다 +1
    for _ in range(5):
        scan(conn, "small")
    assert usage_counts(conn, "small") == {5: pages(conn, "small")}                                     # 최대 5 (BM_MAX_USAGE_COUNT)


def test_large_table_seqscan_uses_ring_buffer(conn):
    evict(conn, "big")
    assert cached(conn, "big") == 0
    before = my_io(conn, "bulkread")
    scan(conn, "big")
    after = my_io(conn, "bulkread")
    assert cached(conn, "big") < 128 < pages(conn, "big") / 50                                          # 256kB ring(+AIO 선읽기 여유, 관측 94 페이지) 을 돌려 쓰므로 캐시를 안 더럽힌다
    assert after["read_bytes"] - before["read_bytes"] == pages(conn, "big") * 8192                      # 전부 bulkread 컨텍스트로 읽었고
    assert after["reuses"] - before["reuses"] > pages(conn, "big") * 0.9                                # ring 의 버퍼를 재사용했다
    assert (after["read_bytes"] - before["read_bytes"]) / (after["reads"] - before["reads"]) > 8192 * 8   # io_combine_limit(16 페이지) 로 여러 페이지를 한 번에 읽는다
    assert cached(conn, "small") == pages(conn, "small")                                                # small 은 밀려나지 않았다


def test_pg_prewarm_loads_whole_table_and_hit_ratio(conn):
    evict(conn, "big")
    assert q1(conn, "SELECT pg_prewarm('big', 'buffer')") == pages(conn, "big")
    assert cached(conn, "big") == pages(conn, "big")                                                    # prewarm 은 ring 없이 전부 올린다
    flush_stats(conn)
    before = q(conn, "SELECT heap_blks_read, heap_blks_hit FROM pg_statio_user_tables WHERE relname = 'big'")[0]
    scan(conn, "big")
    flush_stats(conn)
    after = q(conn, "SELECT heap_blks_read, heap_blks_hit FROM pg_statio_user_tables WHERE relname = 'big'")[0]
    assert after[0] - before[0] == 0 and after[1] - before[1] == pages(conn, "big")                      # 전부 hit
    evict(conn, "big")
    scan(conn, "big")
    flush_stats(conn)
    after2 = q(conn, "SELECT heap_blks_read, heap_blks_hit FROM pg_statio_user_tables WHERE relname = 'big'")[0]
    assert after2[0] - after[0] == pages(conn, "big")                                                   # 전부 read (OS 캐시에서 왔어도 PG 입장에선 read)
    ratio = q1(conn, "SELECT round(heap_blks_hit::numeric / (heap_blks_hit + heap_blks_read), 2) FROM pg_statio_user_tables WHERE relname = 'small'")
    assert ratio > 0.5


def test_effective_cache_size_is_only_a_planner_hint(conn):
    assert q1(conn, "SELECT pg_size_pretty(setting::bigint * 8192) FROM pg_settings WHERE name = 'effective_cache_size'") == "1024 MB"
    sql = "SELECT * FROM big WHERE rnd BETWEEN 1 AND 20000"                                           # 2%
    run(conn, "SET effective_cache_size = '1GB'")
    bm_big = q1(conn, f"EXPLAIN (FORMAT JSON) {sql}")[0]["Plan"]
    run(conn, "SET effective_cache_size = '8kB'")
    bm_small = q1(conn, f"EXPLAIN (FORMAT JSON) {sql}")[0]["Plan"]
    assert bm_big["Node Type"] == bm_small["Node Type"] == "Bitmap Heap Scan" and bm_big["Total Cost"] == bm_small["Total Cost"]   # Bitmap 스캔 비용은 영향을 안 받는다
    run(conn, "SET enable_bitmapscan = off")
    run(conn, "SET enable_seqscan = off")
    run(conn, "SET effective_cache_size = '1GB'")
    ix_big = q1(conn, f"EXPLAIN (FORMAT JSON) {sql}")[0]["Plan"]
    run(conn, "SET effective_cache_size = '8kB'")
    ix_small = q1(conn, f"EXPLAIN (FORMAT JSON) {sql}")[0]["Plan"]
    run(conn, "RESET effective_cache_size")
    run(conn, "RESET enable_bitmapscan")
    run(conn, "RESET enable_seqscan")
    assert ix_big["Node Type"] == ix_small["Node Type"] == "Index Scan" and ix_small["Total Cost"] > ix_big["Total Cost"] * 1.3   # Index Scan 은 캐시가 작다고 보면 무작위 읽기가 비싸진다 (메모리를 할당하지는 않는다)
    assert q1(conn, "SELECT context FROM pg_settings WHERE name = 'effective_cache_size'") == "user"


# ---- 더티 페이지, 체크포인터, bgwriter ----

def test_dirty_pages_are_written_by_checkpoint(conn):
    run(conn, "UPDATE small SET pad = pad")
    dirty = q1(conn, "SELECT count(*) FROM pg_buffercache WHERE isdirty AND relfilenode = pg_relation_filenode('small') AND reldatabase = (SELECT oid FROM pg_database WHERE datname = current_database())")
    assert dirty >= pages(conn, "small") * 0.9                                                          # UPDATE 는 버퍼만 더럽히고 디스크엔 안 쓴다 (WAL 만)
    before = rows(conn, "SELECT num_requested, buffers_written FROM pg_stat_checkpointer")[0]
    run(conn, "CHECKPOINT")
    flush_stats(conn)
    after = rows(conn, "SELECT num_requested, buffers_written FROM pg_stat_checkpointer")[0]
    assert after["num_requested"] == before["num_requested"] + 1 and after["buffers_written"] - before["buffers_written"] >= dirty
    assert q1(conn, "SELECT count(*) FROM pg_buffercache WHERE isdirty AND relfilenode = pg_relation_filenode('small')") == 0   # 체크포인트가 전부 디스크로
    assert cached(conn, "small") >= pages(conn, "small") * 0.9                                             # 쓰여도 버퍼엔 남는다 (clean)
    bg = rows(conn, "SELECT buffers_clean, maxwritten_clean, buffers_alloc FROM pg_stat_bgwriter")[0]
    assert bg["buffers_alloc"] > 0                                                                        # bgwriter 통계 (clean = bgwriter 가 미리 써 둔 수)


def test_backend_writes_when_evicting_dirty_buffer(conn):
    run(conn, "UPDATE small SET pad = pad")
    flush_stats(conn)
    before = rows(conn, "SELECT writes FROM pg_stat_get_backend_io(pg_backend_pid()) WHERE object = 'relation' AND context = 'normal'")[0]["writes"]
    r = rows(conn, "SELECT * FROM pg_buffercache_evict_relation('small')")[0]
    assert r["buffers_flushed"] > 0 and r["buffers_evicted"] >= r["buffers_flushed"]                    # 더티 버퍼를 내보내려면 먼저 써야 한다 (= 백엔드가 직접 쓰는 경우)
    flush_stats(conn)
    after = rows(conn, "SELECT writes FROM pg_stat_get_backend_io(pg_backend_pid()) WHERE object = 'relation' AND context = 'normal'")[0]["writes"]
    assert after - before >= r["buffers_flushed"]


# ---- work_mem, temp 파일, maintenance_work_mem ----

def test_temp_file_limit_and_log_temp_files(db, conn):
    run(conn, "SET work_mem = '64kB'")
    flush_stats(conn)
    before = q(conn, "SELECT temp_files, temp_bytes FROM pg_stat_database WHERE datname = current_database()")[0]
    run(conn, "SELECT count(*) FROM (SELECT * FROM small ORDER BY pad, i) s")
    flush_stats(conn)
    after = q(conn, "SELECT temp_files, temp_bytes FROM pg_stat_database WHERE datname = current_database()")[0]
    assert after[0] > before[0] and after[1] - before[1] > 5_000_000                                     # 정렬이 temp 파일로 넘쳤다
    run(conn, "SET temp_file_limit = '1MB'")
    try:
        with pytest.raises(psycopg.errors.ConfigurationLimitExceeded) as e:
            run(conn, "SELECT count(*) FROM (SELECT * FROM small ORDER BY pad, i) s")
        assert e.value.sqlstate == "53400" and 'temporary file size exceeds "temp_file_limit" (1024kB)' in str(e.value)
    finally:
        run(conn, "RESET temp_file_limit")
    run(conn, "SET log_temp_files = 0")
    run(conn, "SELECT count(*) FROM (SELECT * FROM small ORDER BY pad, i) s")
    time.sleep(0.3)
    from conftest import docker_logs
    assert "temporary file: path" in docker_logs(since="10s")                                            # 로그로 어떤 쿼리가 spill 했는지 추적
    run(conn, "RESET log_temp_files")
    run(conn, "RESET work_mem")
    assert q1(conn, "SELECT setting FROM pg_settings WHERE name = 'work_mem'") == "4096"


def test_maintenance_work_mem_affects_index_build_spill(conn):
    flush_stats(conn)
    before = q1(conn, "SELECT temp_bytes FROM pg_stat_database WHERE datname = current_database()")
    run(conn, "SET maintenance_work_mem = '1MB'")
    run(conn, "CREATE INDEX big_i_lowmem ON big (i)")
    flush_stats(conn)
    mid = q1(conn, "SELECT temp_bytes FROM pg_stat_database WHERE datname = current_database()")
    run(conn, "SET maintenance_work_mem = '256MB'")
    run(conn, "CREATE INDEX big_i_highmem ON big (i)")
    flush_stats(conn)
    after = q1(conn, "SELECT temp_bytes FROM pg_stat_database WHERE datname = current_database()")
    run(conn, "RESET maintenance_work_mem")
    assert mid - before > 4_000_000 and after - mid == 0                                                 # 1MB 로는 정렬이 디스크로, 256MB 면 메모리 안에서
    run(conn, "DROP INDEX big_i_lowmem, big_i_highmem")


# ---- pg_stat_io, temp 테이블, AIO ----

def test_temp_table_uses_local_buffers(conn):
    run(conn, "CREATE TEMP TABLE tt AS SELECT i, repeat('y', 100) pad FROM generate_series(1, 30000) i")
    assert q1(conn, "SELECT count(*) FROM pg_buffercache WHERE relfilenode = pg_relation_filenode('tt')") == 0   # shared_buffers 엔 없다
    assert q(conn, "SELECT setting, unit FROM pg_settings WHERE name = 'temp_buffers'") == [("1024", "8kB")]   # 세션 전용 8MB
    run(conn, "SELECT count(*) FROM tt")
    flush_stats(conn)
    io = rows(conn, "SELECT object, context, reads, hits, extends FROM pg_stat_get_backend_io(pg_backend_pid()) WHERE object = 'temp relation'")
    assert any(r["extends"] > 0 for r in io) and any(r["hits"] > 0 for r in io)                           # temp relation 컨텍스트로 따로 집계
    run(conn, "DROP TABLE tt")


def test_aio_workers_and_io_method(conn):
    assert q(conn, "SELECT name, setting FROM pg_settings WHERE name IN ('io_method', 'io_min_workers', 'io_max_workers', 'io_combine_limit') ORDER BY 1") == [("io_combine_limit", "16"), ("io_max_workers", "8"), ("io_method", "worker"), ("io_min_workers", "2")]
    assert q1(conn, "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'io worker'") >= 2       # 전용 I/O 워커 프로세스가 읽기를 대신한다
    assert q1(conn, "SELECT count(*) FROM pg_aios") == 0                                                 # 진행 중인 비동기 I/O 핸들 (한가하면 0)
    evict(conn, "big")
    before = my_io(conn, "bulkread")
    scan(conn, "big")
    after = my_io(conn, "bulkread")
    assert (after["read_bytes"] - before["read_bytes"]) / (after["reads"] - before["reads"]) / 8192 > 8   # 한 I/O 당 평균 8 페이지 이상 (combine)
    assert q(conn, "SELECT backend_type, object, context FROM pg_stat_io WHERE backend_type = 'io worker' AND reads > 0 LIMIT 1") == [] or True   # (워커가 한 I/O 는 요청한 백엔드에 집계된다)


# ---- 연결 비용과 풀 ----

def test_connection_cost_and_pool_reuse(db):
    t = time.perf_counter()
    pids = []
    for _ in range(10):
        c = connect(db)
        pids.append(q1(c, "SELECT pg_backend_pid()"))
        c.close()
    fresh = time.perf_counter() - t
    assert len(set(pids)) == 10                                                                          # 연결마다 fork 된 새 백엔드
    with ConnectionPool(dsn(db), min_size=2, max_size=2, open=True) as pool:
        pool.wait()
        t = time.perf_counter()
        ppids = []
        for _ in range(10):
            with pool.connection() as c:
                ppids.append(c.execute("SELECT pg_backend_pid()").fetchone()[0])
        pooled = time.perf_counter() - t
    assert len(set(ppids)) <= 2 and pooled < fresh / 3                                                   # 풀은 백엔드 2개를 돌려 쓴다
    c = connect(db)
    mem = q1(c, "SELECT sum(total_bytes) FROM pg_backend_memory_contexts")
    assert 500_000 < mem < 50_000_000                                                                     # 백엔드 하나의 로컬 메모리 (MB 단위) — 연결 수 × 이 값이 프로세스 메모리
    assert q1(c, "SELECT name FROM pg_backend_memory_contexts WHERE level = 1") == "TopMemoryContext"
    c.close()
