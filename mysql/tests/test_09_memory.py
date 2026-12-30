"""notes/09-memory.md 의 증거. 버퍼 풀(크기/청크/온라인 리사이즈, LRU midpoint 와 innodb_old_blocks_time, INNODB_BUFFER_PAGE/POOL_STATS, 덤프/로드,
change buffer, adaptive hash index, 더티 페이지 flush), 스레드 모델(연결당 스레드, thread cache, 백그라운드 스레드, mysqlslap),
임시 테이블(TempTable → 디스크, 세션 임시 테이블스페이스, 명시적 TEMPORARY TABLE), 세션 메모리(sort/join buffer) 와 performance_schema 메모리 계측."""
import re
import subprocess
import time
from collections import Counter

import pytest
from mysql.connector import errors

from conftest import CONTAINER, PASSWORD, connect, docker_exec, docker_logs, q, q1, rows, run, status, var, wait_for

MB = 1024 * 1024


def bp(conn, db, table):
    """버퍼 풀에 올라와 있는 테이블의 페이지 수 / old sublist 수 / AHI 해시된 수."""
    r = rows(conn, "SELECT count(*) n, coalesce(sum(IS_OLD = 'YES'), 0) old, coalesce(sum(IS_HASHED = 'YES'), 0) hashed "
                   "FROM information_schema.INNODB_BUFFER_PAGE WHERE TABLE_NAME = %s", (f"`{db}`.`{table}`",))[0]
    return {k: int(v) for k, v in r.items()}


def pool(conn):
    return rows(conn, "SELECT POOL_SIZE, FREE_BUFFERS, DATABASE_PAGES, OLD_DATABASE_PAGES, MODIFIED_DATABASE_PAGES, PAGES_MADE_YOUNG, PAGES_NOT_MADE_YOUNG, HIT_RATE "
                      "FROM information_schema.INNODB_BUFFER_POOL_STATS")[0]


def session_counters(conn, sql):
    run(conn, "FLUSH STATUS")
    q(conn, sql)
    return {r[0]: int(r[1]) for r in q(conn, "SHOW SESSION STATUS WHERE Variable_name IN ('Created_tmp_tables', 'Created_tmp_disk_tables', 'Created_tmp_files', 'Sort_merge_passes', 'Sort_rows')")}


def scan(conn, table):
    q(conn, f"SELECT sum(length(pad)) FROM {table}")


def evict_all(conn):
    """old_blocks_time=0 으로 큰 테이블을 두 번 훑어 버퍼 풀을 big 으로 채운다 (다른 테이블은 밀려난다)."""
    run(conn, "SET GLOBAL innodb_old_blocks_time = 0")
    try:
        scan(conn, "big")
        scan(conn, "big")
    finally:
        run(conn, "SET GLOBAL innodb_old_blocks_time = 1000")


@pytest.fixture(scope="module")
def tables(conn, db):
    run(conn, "SET SESSION cte_max_recursion_depth = 10000000")
    run(conn, "CREATE TABLE hot (id INT PRIMARY KEY AUTO_INCREMENT, pad CHAR(200) NOT NULL)")
    run(conn, "INSERT INTO hot (pad) WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM x WHERE n < 50000) SELECT repeat('h', 200) FROM x")      # ~12MB
    run(conn, "CREATE TABLE big (id INT PRIMARY KEY AUTO_INCREMENT, pad CHAR(240) NOT NULL)")
    for _ in range(8):                                                                                                                            # ~450MB > 256MB 풀
        run(conn, "INSERT INTO big (pad) WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM x WHERE n < 200000) SELECT repeat('b', 240) FROM x")
    run(conn, "CREATE TABLE g (k INT, v VARCHAR(100))")
    run(conn, "INSERT INTO g WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM x WHERE n < 200000) SELECT n % 100000, repeat('g', 100) FROM x")
    return db


def test_defaults_and_pool_stats(conn):
    g = {n: var(conn, n, "GLOBAL") for n in ("innodb_buffer_pool_size", "innodb_buffer_pool_instances", "innodb_buffer_pool_chunk_size", "innodb_old_blocks_pct",
                                              "innodb_old_blocks_time", "innodb_adaptive_hash_index", "innodb_change_buffering", "innodb_max_dirty_pages_pct",
                                              "innodb_io_capacity", "innodb_page_cleaners", "thread_handling", "thread_cache_size", "internal_tmp_mem_storage_engine",
                                              "temptable_max_ram", "tmp_table_size", "sort_buffer_size", "join_buffer_size", "innodb_read_io_threads")}
    assert g["innodb_buffer_pool_size"] == 256 * MB and g["innodb_buffer_pool_instances"] == 1 and g["innodb_buffer_pool_chunk_size"] == 128 * MB
    assert (g["innodb_old_blocks_pct"], g["innodb_old_blocks_time"]) == (37, 1000)                                                      # old sublist 37%, 1초 안 재접근은 young 승격 안 함
    assert g["innodb_adaptive_hash_index"] == 0 and g["innodb_change_buffering"] == "all"                                               # AHI 는 기본 OFF (8.4+)
    assert (g["innodb_max_dirty_pages_pct"], g["innodb_io_capacity"], g["innodb_page_cleaners"]) == (90.0, 10000, 1)
    assert (g["thread_handling"], g["thread_cache_size"]) == ("one-thread-per-connection", 10)
    assert (g["internal_tmp_mem_storage_engine"], g["temptable_max_ram"], g["tmp_table_size"]) == ("TempTable", 1024 * MB, 16 * MB)
    assert (g["sort_buffer_size"], g["join_buffer_size"]) == (256 * 1024, 256 * 1024)
    p = pool(conn)
    assert p["POOL_SIZE"] == 16383 and status(conn, "Innodb_buffer_pool_pages_total") == 16384                                            # 256MB / 16KB
    assert p["FREE_BUFFERS"] + p["DATABASE_PAGES"] + status(conn, "Innodb_buffer_pool_pages_misc") >= 16383
    assert 0 < status(conn, "Innodb_buffer_pool_reads") < status(conn, "Innodb_buffer_pool_read_requests")                              # reads = 디스크에서 읽은 것
    assert q1(conn, "SELECT count(*) FROM performance_schema.threads WHERE NAME = 'thread/innodb/io_read_thread'") == g["innodb_read_io_threads"]


def test_full_scan_of_a_huge_table_does_not_evict_young_pages(conn, tables):
    db = tables
    for _ in range(3):
        scan(conn, "hot")
        time.sleep(1.2)                                                                                                                   # old_blocks_time(1초) 뒤 재접근해야 young 이 된다
    hot = bp(conn, db, "hot")
    assert hot["n"] >= 740 and hot["old"] == 0
    p0, r0 = pool(conn), status(conn, "Innodb_buffer_pool_reads")
    scan(conn, "big")                                                                                                                     # 풀보다 큰 테이블 풀스캔
    p1 = pool(conn)
    assert p1["PAGES_NOT_MADE_YOUNG"] - p0["PAGES_NOT_MADE_YOUNG"] > 20000 and p1["PAGES_MADE_YOUNG"] - p0["PAGES_MADE_YOUNG"] < 100    # 스캔 페이지는 old 에 머물다 나간다
    assert bp(conn, db, "hot") == hot and p1["FREE_BUFFERS"] <= 1                                                                        # hot 은 그대로, 풀은 꽉 참
    r1 = status(conn, "Innodb_buffer_pool_reads")
    scan(conn, "hot")
    assert status(conn, "Innodb_buffer_pool_reads") == r1                                                                                 # 디스크 읽기 0
    evict_all(conn)                                                                                                                       # old_blocks_time = 0 이면 스캔 페이지가 바로 young
    assert bp(conn, db, "hot")["n"] == 0
    r2 = status(conn, "Innodb_buffer_pool_reads")
    scan(conn, "hot")
    assert status(conn, "Innodb_buffer_pool_reads") - r2 > 50                                                                             # 다시 디스크에서 (read-ahead 가 나머지를 채운다)
    run(conn, "CREATE TABLE warm (id INT PRIMARY KEY AUTO_INCREMENT, pad CHAR(200) NOT NULL)")
    run(conn, "INSERT INTO warm (pad) WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM x WHERE n < 20000) SELECT repeat('w', 200) FROM x")
    evict_all(conn)
    for _ in range(3):
        scan(conn, "warm")                                                                                                                # 1초 안에 세 번 읽어도
    w = bp(conn, db, "warm")
    assert w["n"] > 250 and w["old"] == w["n"]                                                                                            # 전부 old 그대로 → 다음 스캔에 밀려난다


def test_buffer_page_by_table_and_dump_load(conn, tables):
    db = tables
    top = q(conn, "SELECT TABLE_NAME, count(*) FROM information_schema.INNODB_BUFFER_PAGE GROUP BY TABLE_NAME ORDER BY 2 DESC LIMIT 1")[0]
    assert top[0] == f"`{db}`.`big`" and top[1] > 14000
    hot_space = q1(conn, "SELECT SPACE FROM information_schema.INNODB_TABLES WHERE NAME = %s", (f"{db}/hot",))
    run(conn, "SET GLOBAL innodb_buffer_pool_dump_now = ON")
    assert "completed" in wait_for(lambda: "completed" in status(conn, "Innodb_buffer_pool_dump_status") and status(conn, "Innodb_buffer_pool_dump_status"), 30, what="dump")
    lines = docker_exec("cat", "/var/lib/mysql/ib_buffer_pool").stdout.split()
    assert all(re.fullmatch(r"\d+,\d+", l) for l in lines) and 3500 <= len(lines) <= 4200                                                  # "space_id,page_no", dump_pct 25% → 16383 의 1/4
    by_space = Counter(l.split(",")[0] for l in lines)
    assert by_space[str(hot_space)] >= bp(conn, db, "hot")["n"]                                                                           # 최근 쓴(young) 페이지부터 담긴다
    run(conn, "SET GLOBAL innodb_buffer_pool_load_now = ON")
    assert "completed" in wait_for(lambda: "completed" in status(conn, "Innodb_buffer_pool_load_status") and status(conn, "Innodb_buffer_pool_load_status"), 60, what="load")


def test_change_buffer_defers_random_secondary_index_inserts(conn, tables):
    db = tables
    run(conn, "CREATE TABLE cb (id INT PRIMARY KEY AUTO_INCREMENT, r INT NOT NULL, pad CHAR(100) NOT NULL, INDEX (r))")
    for _ in range(4):
        run(conn, "INSERT INTO cb (r, pad) WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM x WHERE n < 250000) SELECT floor(rand() * 1000000000), repeat('c', 100) FROM x")
    ins = "INSERT INTO cb (r, pad) WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM x WHERE n < 20000) SELECT floor(rand() * 1000000000), repeat('c', 100) FROM x"
    metric = lambda: q1(conn, "SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME = 'ibuf_merges_insert'")
    evict_all(conn)
    assert bp(conn, db, "cb")["n"] == 0
    m0, r0 = metric(), status(conn, "Innodb_buffer_pool_reads")
    run(conn, ins)                                                                                                                        # 보조 인덱스 페이지가 풀에 없으면 변경을 change buffer 에 적어 둔다
    with_ibuf = status(conn, "Innodb_buffer_pool_reads") - r0
    assert with_ibuf < 300 and metric() > m0
    assert re.search(r"Ibuf: size \d+, free list len \d+, seg size \d+, [1-9]\d* merges", q(conn, "SHOW ENGINE INNODB STATUS")[0][2])
    run(conn, "SET GLOBAL innodb_change_buffering = none")
    try:
        evict_all(conn)
        r0 = status(conn, "Innodb_buffer_pool_reads")
        run(conn, ins)                                                                                                                    # 끄면 인덱스 페이지를 전부 읽어 와야 한다
        without = status(conn, "Innodb_buffer_pool_reads") - r0
    finally:
        run(conn, "SET GLOBAL innodb_change_buffering = all")
    assert without > 500 and without > 3 * with_ibuf


def test_adaptive_hash_index_is_off_by_default(conn, tables):
    db = tables
    searches = lambda: q1(conn, "SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME = 'adaptive_hash_searches'")
    s0 = searches()
    for i in range(500):
        q(conn, "SELECT pad FROM hot WHERE id = %s", (i % 100 + 1,))
    assert searches() == s0 and bp(conn, db, "hot")["hashed"] == 0                                                                        # OFF: 해시 검색 0
    run(conn, "SET GLOBAL innodb_adaptive_hash_index = ON")
    try:
        for i in range(3000):
            q(conn, "SELECT pad FROM hot WHERE id = %s", (i % 500 + 1,))                                                                 # 같은 페이지를 반복 조회하면 해시 엔트리가 만들어진다
        assert searches() > s0 and bp(conn, db, "hot")["hashed"] > 0
        assert re.search(r"[\d.]+ hash searches/s, [\d.]+ non-hash searches/s", q(conn, "SHOW ENGINE INNODB STATUS")[0][2])
    finally:
        run(conn, "SET GLOBAL innodb_adaptive_hash_index = OFF")
    assert bp(conn, db, "hot")["hashed"] == 0                                                                                             # 끄면 해시 테이블을 버린다


def test_dirty_pages_are_flushed_by_page_cleaner(conn, tables):
    run(conn, "CREATE TABLE d (id INT PRIMARY KEY AUTO_INCREMENT, pad CHAR(200) NOT NULL)")
    run(conn, "INSERT INTO d (pad) WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM x WHERE n < 50000) SELECT repeat('d', 200) FROM x")
    assert status(conn, "Innodb_buffer_pool_pages_dirty") > 100                                                                            # 커밋해도 페이지는 메모리에서만 바뀐다 (redo 가 지킨다)
    assert q1(conn, "SELECT count(*) FROM performance_schema.threads WHERE NAME = 'thread/innodb/page_flush_coordinator_thread'") == 1
    run(conn, "SET GLOBAL innodb_max_dirty_pages_pct = 0")
    try:
        assert wait_for(lambda: status(conn, "Innodb_buffer_pool_pages_dirty") < 5 and (status(conn, "Innodb_buffer_pool_pages_dirty"), True), 60, what="flush")[1]
    finally:
        run(conn, "SET GLOBAL innodb_max_dirty_pages_pct = 90")
    assert q1(conn, "SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME = 'buffer_flush_adaptive_total_pages'") > 0


def test_buffer_pool_resize_online_in_chunks(conn):
    done = lambda: "Completed" in status(conn, "Innodb_buffer_pool_resize_status") and status(conn, "Innodb_buffer_pool_resize_status")
    run(conn, "SET GLOBAL innodb_buffer_pool_size = 384 * 1024 * 1024")
    try:
        wait_for(done, 60, what="resize")
        assert pool(conn)["POOL_SIZE"] == 24575 and var(conn, "innodb_buffer_pool_size", "GLOBAL") == 384 * MB
        assert "Completed to resize buffer pool from 268435456 to 402653184" in docker_logs(tail=200)
        cur = conn.cursor()
        cur.execute("SET GLOBAL innodb_buffer_pool_size = 300 * 1024 * 1024")                                                             # 청크(128MB) 배수가 아니면
        assert [w[1] for w in q(conn, "SHOW WARNINGS")] in ([1292], [1210])                                                                # 경고(값 절삭 또는 chunk 메시지) 와 함께 올림
        cur.close()
        assert var(conn, "innodb_buffer_pool_size", "GLOBAL") == 384 * MB
        wait_for(lambda: "Nothing to do" in status(conn, "Innodb_buffer_pool_resize_status") or done(), 30, what="noop resize")
    finally:
        run(conn, "SET GLOBAL innodb_buffer_pool_size = 256 * 1024 * 1024")
        wait_for(done, 60, what="resize back")
    assert pool(conn)["POOL_SIZE"] == 16383


def test_one_thread_per_connection_and_thread_cache(conn):
    assert q(conn, "SELECT NAME, TYPE FROM performance_schema.threads WHERE PROCESSLIST_ID = CONNECTION_ID()") == [("thread/sql/one_connection", "FOREGROUND")]
    for _ in range(3):
        connect().close()
    created0, cached0 = status(conn, "Threads_created"), status(conn, "Threads_cached")
    for _ in range(5):
        connect().close()                                                                                                                 # 캐시된 스레드를 재사용
    assert status(conn, "Threads_created") == created0
    cs = [connect() for _ in range(15)]
    assert status(conn, "Threads_created") - created0 >= 15 - cached0                                                                     # 캐시를 넘는 동시 접속은 새 스레드
    for c in cs:
        c.close()
    assert wait_for(lambda: status(conn, "Threads_cached") == 10, 10, what="thread cache") and status(conn, "Threads_cached") == 10      # thread_cache_size 만큼만 남긴다
    created1 = status(conn, "Threads_created")
    cs = [connect() for _ in range(10)]
    assert status(conn, "Threads_created") == created1
    for c in cs:
        c.close()
    with pytest.raises(errors.DatabaseError, match="1721.*not dynamically installable"):
        run(conn, "INSTALL PLUGIN thread_pool SONAME 'thread_pool.so'")                                                                  # 커뮤니티 26.10 에도 .so 는 있지만 기동 옵션으로만
    names = {r[0] for r in q(conn, "SELECT DISTINCT NAME FROM performance_schema.threads WHERE TYPE = 'BACKGROUND'")}
    assert {"thread/innodb/page_flush_coordinator_thread", "thread/innodb/log_writer_thread", "thread/innodb/log_flusher_thread", "thread/innodb/srv_purge_thread",
            "thread/innodb/io_read_thread", "thread/innodb/io_write_thread", "thread/innodb/buf_dump_thread", "thread/sql/main"} <= names


def test_mysqlslap_shows_connection_cost(conn, tables):
    def slap(*extra):
        c0 = status(conn, "Connections")
        r = docker_exec("mysqlslap", "-uroot", f"-p{PASSWORD}", "--concurrency=10", "--iterations=3", "--number-of-queries=300", "--query=SELECT 1", f"--create-schema={tables}", *extra)
        avg = float(re.search(r"Average number of seconds to run all queries: ([\d.]+)", r.stdout).group(1))
        return avg, status(conn, "Connections") - c0
    keep_avg, keep_conns = slap()
    detach_avg, detach_conns = slap("--detach=1")                                                                                       # 쿼리마다 끊고 다시 접속
    assert keep_conns < 60 and detach_conns >= 300
    assert detach_avg > keep_avg


def test_internal_temp_tables_spill_from_temptable_to_innodb(conn, tables):
    assert "Aggregate using temporary table" in q(conn, "EXPLAIN FORMAT=TREE SELECT k, count(*), max(v) FROM g GROUP BY k")[0][0]
    c = session_counters(conn, "SELECT k, count(*) FROM g GROUP BY k")
    assert (c["Created_tmp_tables"], c["Created_tmp_disk_tables"]) == (1, 0)                                                            # 16MB 안이면 TempTable(메모리)
    c = session_counters(conn, "SELECT k, count(*), max(v) FROM g GROUP BY k")
    assert (c["Created_tmp_tables"], c["Created_tmp_disk_tables"]) == (1, 1)                                                            # VARCHAR(100) 10만 그룹은 16MB 를 넘는다
    spaces = lambda: {r["PURPOSE"]: r for r in rows(conn, "SELECT PATH, SIZE, PURPOSE FROM information_schema.INNODB_SESSION_TEMP_TABLESPACES WHERE ID = CONNECTION_ID()")}
    before = spaces().get("INTRINSIC", {}).get("SIZE", 0)                                                                                # 위 쿼리가 이미 넘쳐 늘려 두었을 수 있다 (파일은 줄지 않는다)
    run(conn, "SET SESSION tmp_table_size = 1024 * 1024")
    try:
        c = session_counters(conn, "SELECT k, count(*), max(v) FROM g GROUP BY k")
    finally:
        run(conn, "SET SESSION tmp_table_size = DEFAULT")
    assert (c["Created_tmp_tables"], c["Created_tmp_disk_tables"]) == (1, 1)                                                            # 넘치면 InnoDB 세션 임시 테이블스페이스로
    sp = spaces()["INTRINSIC"]
    assert sp["PATH"].startswith("./#innodb_temp/temp_") and sp["SIZE"] >= before and sp["SIZE"] > 10 * MB
    assert q1(conn, "SELECT HIGH_NUMBER_OF_BYTES_USED FROM performance_schema.memory_summary_global_by_event_name WHERE EVENT_NAME = 'memory/temptable/physical_ram'") > MB


def test_explicit_temporary_table_is_session_private(conn, tables):
    db = tables
    other = connect(db)
    try:
        run(conn, "CREATE TEMPORARY TABLE tt (id INT PRIMARY KEY, v VARCHAR(10))")
        run(conn, "INSERT INTO tt VALUES (1, 'x')")
        with pytest.raises(errors.ProgrammingError, match="1146.*doesn't exist"):
            q(other, "SELECT * FROM tt")                                                                                                  # 다른 세션엔 없다
        run(conn, "CREATE TEMPORARY TABLE g (x INT)")
        assert q1(conn, "SELECT count(*) FROM g") == 0 and q1(other, "SELECT count(*) FROM g") == 200000                                 # 같은 이름이면 임시 테이블이 가린다
        run(conn, "DROP TEMPORARY TABLE g")
        assert q1(conn, "SELECT count(*) FROM g") == 200000
        assert q1(conn, "SELECT count(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'tt'", (db,)) == 0       # 데이터 사전에 없다
        assert "USER" in {r[0] for r in q(conn, "SELECT PURPOSE FROM information_schema.INNODB_SESSION_TEMP_TABLESPACES WHERE ID = CONNECTION_ID()")}
        assert q1(conn, "SELECT count(*) FROM information_schema.INNODB_TEMP_TABLE_INFO WHERE NAME LIKE '#sql%'") >= 1
        assert q(conn, "SHOW CREATE TABLE tt")[0][1].startswith("CREATE TEMPORARY TABLE")
    finally:
        other.close()
        run(conn, "DROP TEMPORARY TABLE IF EXISTS tt")


def test_sort_and_join_buffers_decide_disk_passes(conn, tables):
    sql = "SELECT * FROM g ORDER BY v, k LIMIT 1 OFFSET 199999"
    run(conn, "SET SESSION sort_buffer_size = 32768")
    small = session_counters(conn, sql)
    run(conn, "SET SESSION sort_buffer_size = 8 * 1024 * 1024")
    large = session_counters(conn, sql)
    run(conn, "SET SESSION sort_buffer_size = DEFAULT")
    assert small["Sort_rows"] == large["Sort_rows"] == 200000
    assert small["Sort_merge_passes"] > 100 and large["Sort_merge_passes"] <= 1                                                          # 버퍼가 작으면 디스크 머지 패스
    run(conn, "SET SESSION sort_buffer_size = 1")
    assert var(conn, "sort_buffer_size") == 32768                                                                                        # 최솟값으로 조정
    run(conn, "SET SESSION sort_buffer_size = DEFAULT")
    join = "SELECT count(*) FROM g a JOIN g b ON a.v = b.v AND a.k = b.k"
    run(conn, "SET SESSION join_buffer_size = 128 * 1024")
    small = session_counters(conn, join)
    run(conn, "SET SESSION join_buffer_size = 64 * 1024 * 1024")
    large = session_counters(conn, join)
    run(conn, "SET SESSION join_buffer_size = DEFAULT")
    assert small["Created_tmp_files"] > 100 and large["Created_tmp_files"] == 0                                                          # 해시 조인이 join_buffer 를 넘치면 청크 파일


def test_memory_instrumentation(conn):
    top = q(conn, "SELECT event_name FROM sys.memory_global_by_current_bytes LIMIT 1")[0][0]
    assert top == "memory/innodb/buf_buf_pool"
    total = q1(conn, "SELECT sum(CURRENT_NUMBER_OF_BYTES_USED) FROM performance_schema.memory_summary_global_by_event_name")
    assert total > 256 * MB
    mine = q1(conn, "SELECT sum(CURRENT_NUMBER_OF_BYTES_USED) FROM performance_schema.memory_summary_by_thread_by_event_name "
                    "WHERE THREAD_ID = (SELECT THREAD_ID FROM performance_schema.threads WHERE PROCESSLIST_ID = CONNECTION_ID())")
    assert 0 < mine < 64 * MB
    assert q1(conn, "SELECT count(*) FROM sys.memory_by_thread_by_current_bytes WHERE user LIKE 'root@%'") >= 1
