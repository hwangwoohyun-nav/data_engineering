"""notes/07-explain.md 의 증거. EXPLAIN 읽기, 스캔/조인 선택, pg_stats 와 추정 오차, 확장 통계, work_mem spill, 병렬, plan cache, auto_explain, pg_stat_statements 를 확인한다."""
import time

import pytest

from conftest import CONTAINER, connect, docker_logs, q, q1, rows, run, wait_for


@pytest.fixture(scope="module", autouse=True)
def setup(conn):
    run(conn, "CREATE EXTENSION pg_stat_statements")                                           # 뷰/함수는 DB 마다 CREATE EXTENSION (preload 는 서버 전역)
    run(conn, "CREATE TABLE big (id int PRIMARY KEY, grp int, rnd int, city int, zip int, pad text)")
    run(conn, """INSERT INTO big SELECT i, i % 10, (random() * 1000000)::int, i % 100, (i % 100) * 10, repeat('x', 50)
                 FROM generate_series(1, 200000) i""")                                        # city 와 zip 은 완전히 종속
    run(conn, "CREATE INDEX big_grp ON big (grp); CREATE INDEX big_rnd ON big (rnd)")
    run(conn, "CREATE TABLE small (grp int PRIMARY KEY, name text)")
    run(conn, "INSERT INTO small SELECT i, 'g' || i FROM generate_series(0, 9) i")
    run(conn, "VACUUM ANALYZE big"); run(conn, "VACUUM ANALYZE small")                      # 한 문자열의 여러 문장은 암시적 트랜잭션 블록이라 VACUUM 불가


def explain(conn, sql, **opts):
    o = ", ".join(f"{k} {str(v).lower()}" for k, v in opts.items())
    return "\n".join(r[0] for r in q(conn, f"EXPLAIN ({o}) {sql}" if o else f"EXPLAIN {sql}"))


def pj(conn, sql, analyze=True):
    opts = "ANALYZE, FORMAT JSON, BUFFERS, TIMING OFF" if analyze else "FORMAT JSON"
    return q1(conn, f"EXPLAIN ({opts}) {sql}")[0]["Plan"]


def walk(node):
    yield node
    for c in node.get("Plans", []):
        yield from walk(c)


def node_types(plan):
    return [n["Node Type"] for n in walk(plan)]


# ---- EXPLAIN 읽기 ----

def test_explain_cost_rows_width_and_actuals(conn):
    p = pj(conn, "SELECT * FROM big WHERE grp = 3", analyze=False)
    assert p["Node Type"] == "Bitmap Heap Scan" and p["Startup Cost"] > 0 and p["Total Cost"] > p["Startup Cost"]   # cost = (첫 행까지)..(전체), 단위는 seq_page_cost
    assert 19000 < p["Plan Rows"] < 21000 and p["Plan Width"] > 60                              # 추정 행 수(통계) 와 행 폭(바이트)
    p = pj(conn, "SELECT * FROM big WHERE grp = 3")
    assert p["Actual Rows"] == 20000 and p["Actual Loops"] == 1                                 # ANALYZE: 실제 실행
    assert p["Shared Hit Blocks"] + p["Shared Read Blocks"] > 1000                              # BUFFERS: 읽은 페이지 (hit = 캐시, read = 디스크/OS)
    assert set(node_types(p)) == {"Bitmap Heap Scan", "Bitmap Index Scan"}
    txt = explain(conn, "SELECT * FROM big WHERE grp = 3 AND pad = 'y'", analyze=True, costs=False, timing=False)
    assert "Filter: (pad = 'y'::text)" in txt and "Rows Removed by Filter: 20000" in txt         # 인덱스로 못 거른 조건은 힙에서 Filter (버린 행 수가 보인다)
    txt = explain(conn, "SELECT * FROM big WHERE grp = 3 AND rnd < 1000", analyze=True, costs=False, timing=False)
    assert "BitmapAnd" in txt and "Bitmap Index Scan on big_rnd" in txt and "Bitmap Index Scan on big_grp" in txt   # 인덱스 둘을 비트맵으로 AND


def test_estimate_without_statistics(conn):
    run(conn, "CREATE TABLE fresh (id int, v int)")
    run(conn, "INSERT INTO fresh SELECT i, i FROM generate_series(1, 5) i")
    p = pj(conn, "SELECT * FROM fresh", analyze=False)
    assert 2000 < p["Plan Rows"] < 2600                                                          # 통계가 없으면 "10 페이지" 로 가정 → (int,int) 약 2260 행
    assert q1(conn, "SELECT reltuples FROM pg_class WHERE relname = 'fresh'") == -1
    run(conn, "ANALYZE fresh")
    assert pj(conn, "SELECT * FROM fresh", analyze=False)["Plan Rows"] == 5
    assert q1(conn, "SELECT reltuples FROM pg_class WHERE relname = 'fresh'") == 5


# ---- 조인 3종 ----

def test_join_methods(conn):
    p = pj(conn, "SELECT * FROM big b JOIN small s ON s.grp = b.grp WHERE b.id = 5", analyze=False)
    assert p["Node Type"] == "Nested Loop" and "Index Scan" in node_types(p)                      # 외부 1행 × 인덱스/작은 내부
    p = pj(conn, "SELECT * FROM big b JOIN small s ON s.grp = b.grp WHERE b.id < 50", analyze=False)
    assert p["Node Type"] == "Hash Join"                                                          # 외부 49행이면 벌써 Hash (10행 해시 테이블은 거의 공짜)
    p = pj(conn, "SELECT count(*) FROM big b JOIN small s ON s.grp = b.grp", analyze=False)
    assert "Hash Join" in node_types(p) and "Hash" in node_types(p)                               # 큰 입력: 작은 쪽으로 해시 테이블
    run(conn, "SET enable_hashjoin = off")
    p = pj(conn, "SELECT count(*) FROM big b JOIN small s ON s.grp = b.grp", analyze=False)
    assert "Merge Join" in node_types(p) and ("Sort" in node_types(p) or "Index Scan" in node_types(p) or "Index Only Scan" in node_types(p))   # 양쪽을 조인 키로 정렬해 병합
    run(conn, "RESET enable_hashjoin")
    run(conn, "SET enable_hashjoin = off; SET enable_mergejoin = off")
    p = pj(conn, "SELECT * FROM big b JOIN small s ON s.grp = b.grp WHERE b.id < 50")
    nl = [n for n in walk(p) if n["Node Type"] == "Nested Loop"][0]
    inner = nl["Plans"][1]
    assert inner["Actual Loops"] == 49 and inner["Actual Rows"] == 1                             # 내부는 외부 행마다 한 번씩 (loops), rows 는 loop 당 평균
    run(conn, "RESET enable_hashjoin; RESET enable_mergejoin")


# ---- 통계 ----

def test_pg_stats_contents(conn):
    st = {r["attname"]: r for r in rows(conn, "SELECT attname, n_distinct, null_frac, most_common_vals::text AS mcv, most_common_freqs AS mcf, histogram_bounds::text AS hist, correlation FROM pg_stats WHERE tablename = 'big'")}
    assert st["id"]["n_distinct"] == -1 and st["id"]["mcv"] is None and st["id"]["hist"].startswith("{") and st["id"]["correlation"] == 1   # 전부 다름: 히스토그램만, 음수 = 전체 행 대비 비율
    assert st["grp"]["n_distinct"] == 10 and len(st["grp"]["mcf"]) == 10 and abs(sum(st["grp"]["mcf"]) - 1) < 0.01   # 10개 값: 전부 MCV(각 10%)
    assert st["pad"]["n_distinct"] == 1 and st["pad"]["null_frac"] == 0
    assert abs(st["rnd"]["correlation"]) < 0.05
    assert q1(conn, "SHOW default_statistics_target") == "100"                                   # 표본 300 × 100 = 30000 행, 히스토그램 100 구간
    assert len(st["id"]["hist"].split(",")) == 101
    run(conn, "ALTER TABLE big ALTER id SET STATISTICS 500; ANALYZE big (id)")
    assert len(q1(conn, "SELECT histogram_bounds::text FROM pg_stats WHERE tablename = 'big' AND attname = 'id'").split(",")) == 501
    run(conn, "ALTER TABLE big ALTER id SET STATISTICS -1; ANALYZE big (id)")


def test_correlated_columns_and_extended_statistics(conn):
    p = pj(conn, "SELECT * FROM big WHERE city = 7 AND zip = 70")
    assert p["Actual Rows"] == 2000 and p["Plan Rows"] < 100                                    # 독립 가정: 1% × 1% = 0.01% → 20행 추정 (실제 2000)
    run(conn, "CREATE STATISTICS big_city_zip (dependencies, ndistinct, mcv) ON city, zip FROM big; ANALYZE big")
    p = pj(conn, "SELECT * FROM big WHERE city = 7 AND zip = 70")
    assert 1800 < p["Plan Rows"] < 2200                                                          # 함수 종속(city → zip) 을 알고 보정
    dep = q1(conn, "SELECT dependencies::text FROM pg_stats_ext WHERE statistics_name = 'big_city_zip'")
    assert dep.count('"degree": 1.000000') == 2                                                   # city → zip, zip → city 둘 다 완전 종속
    p = pj(conn, "SELECT city, zip, count(*) FROM big GROUP BY city, zip")
    assert 90 < p["Plan Rows"] < 110                                                             # ndistinct: 100 × 100 = 10000 이 아니라 100


# ---- work_mem 과 spill ----

def test_work_mem_sort_and_hash_spill(conn):
    run(conn, "SET work_mem = '64kB'")
    assert "Index Scan using big_rnd" in explain(conn, "SELECT * FROM big ORDER BY rnd", analyze=False)   # 정렬이 비싸지니 인덱스 순서 읽기로 피한다
    txt = explain(conn, "SELECT * FROM big ORDER BY city, rnd", analyze=True, costs=False, timing=False)
    assert "Sort Method: external merge  Disk:" in txt                                            # 메모리에 안 들어가면 temp 파일로 병합 정렬
    run(conn, "SET enable_mergejoin = off; SET enable_nestloop = off; SET max_parallel_workers_per_gather = 0")
    txt = explain(conn, "SELECT count(*) FROM big b JOIN big c ON c.rnd = b.rnd", analyze=True, costs=False, timing=False)
    assert "Batches: 32" in txt and "temp written=" in txt                                        # 해시 테이블도 여러 batch 로 쪼개 temp 파일을 오간다
    run(conn, "RESET enable_mergejoin; RESET enable_nestloop; RESET max_parallel_workers_per_gather")
    run(conn, "SET work_mem = '256MB'")
    txt = explain(conn, "SELECT * FROM big ORDER BY city, rnd", analyze=True, costs=False, timing=False)
    assert "Sort Method: quicksort  Memory:" in txt
    run(conn, "RESET work_mem")
    tmp = q1(conn, "SELECT temp_files FROM pg_stat_database WHERE datname = current_database()")
    assert tmp > 0                                                                                # pg_stat_database.temp_files/temp_bytes 로 spill 을 감시


def test_parallel_query(conn):
    assert "Gather" not in node_types(pj(conn, "SELECT count(*) FROM big WHERE pad = 'y'"))    # 19MB 테이블: parallel_setup_cost 1000 때문에 단일 프로세스가 더 싸다고 본다
    run(conn, "SET parallel_setup_cost = 10")
    p = pj(conn, "SELECT count(*) FROM big WHERE pad = 'y'")
    assert node_types(p) == ["Aggregate", "Gather", "Seq Scan"] and p["Plans"][0]["Plans"][0]["Parallel Aware"] is True   # JSON 은 "Parallel Seq Scan" 대신 Parallel Aware 플래그. 추정 1행이라 Partial/Finalize 없이 Gather 위에 Aggregate
    g = [n for n in walk(p) if n["Node Type"] == "Gather"][0]
    assert g["Workers Planned"] == 1 and g["Workers Launched"] == 1                             # 테이블 크기에 따라 워커 수 (min_parallel_table_scan_size 8MB 기준)
    run(conn, "SET max_parallel_workers_per_gather = 0")
    assert "Gather" not in node_types(pj(conn, "SELECT count(*) FROM big WHERE pad = 'y'"))
    run(conn, "RESET max_parallel_workers_per_gather; RESET parallel_setup_cost")


# ---- plan cache, 비용 파라미터 ----

def test_prepared_statement_custom_then_generic_plan(conn):
    run(conn, "PREPARE p07 (int) AS SELECT count(*) FROM big WHERE grp = $1")
    for i in range(5):
        q(conn, "EXECUTE p07(%s)" % i)
    assert q(conn, "SELECT custom_plans, generic_plans FROM pg_prepared_statements WHERE name = 'p07'") == [(5, 0)]
    q(conn, "EXECUTE p07(5)")
    assert q(conn, "SELECT custom_plans, generic_plans FROM pg_prepared_statements WHERE name = 'p07'") == [(5, 1)]   # 6번째: 평균 custom 비용과 비교해 generic 채택
    assert "$1" in explain(conn, "EXECUTE p07(5)")                                                # generic plan 은 파라미터 값을 모른 채 세운 계획
    run(conn, "SET plan_cache_mode = force_custom_plan")
    assert "$1" not in explain(conn, "EXECUTE p07(5)") and "grp = 5" in explain(conn, "EXECUTE p07(5)")
    run(conn, "RESET plan_cache_mode; DEALLOCATE p07")


def test_cost_parameters_change_plan(conn):
    sql = "SELECT * FROM big WHERE rnd BETWEEN 1 AND 20000"                                    # 2%
    run(conn, "SET random_page_cost = 4")
    assert pj(conn, sql, analyze=False)["Node Type"] == "Bitmap Heap Scan"                     # 무작위 읽기가 비싸다고 보면 bitmap 으로 순차화
    run(conn, "SET random_page_cost = 1.1")
    assert pj(conn, sql, analyze=False)["Node Type"] == "Bitmap Heap Scan"                     # 1.1(흔한 SSD 권장값) 로도 아직 bitmap
    run(conn, "SET random_page_cost = 1.0")                                                      # 순차 = 무작위 (전부 캐시 전제)
    assert pj(conn, sql, analyze=False)["Node Type"] == "Index Scan"
    run(conn, "RESET random_page_cost")
    assert q(conn, "SELECT name, setting FROM pg_settings WHERE name IN ('seq_page_cost','random_page_cost','cpu_tuple_cost','effective_cache_size') ORDER BY 1") == \
        [("cpu_tuple_cost", "0.01"), ("effective_cache_size", "131072"), ("random_page_cost", "4"), ("seq_page_cost", "1")]   # effective_cache_size 1GB = 131072 × 8kB


# ---- 관찰: auto_explain, pg_stat_statements ----

def test_auto_explain_logs_plan(conn):
    run(conn, "SET auto_explain.log_min_duration = 0; SET auto_explain.log_analyze = on")
    q(conn, "SELECT count(*) FROM big WHERE grp = 4 /* learn-07-auto */")
    run(conn, "RESET auto_explain.log_min_duration")
    logs = wait_for(lambda: (l := docker_logs(CONTAINER, since="10s")) if "learn-07-auto" in docker_logs(CONTAINER, since="10s") else None, timeout=10)
    assert "duration:" in logs and "Query Text: SELECT count(*) FROM big WHERE grp = 4" in logs and "big_grp" in logs and "actual" in logs


def test_pg_stat_statements_normalizes_queries(conn):
    run(conn, "SELECT pg_stat_statements_reset()")
    for i in range(3):
        q(conn, f"SELECT count(*) FROM big WHERE grp = {i} AND pad = 'x' /* learn-07-pss */")
    q(conn, "SELECT count(*) FROM big WHERE grp = %s AND pad = 'x' /* learn-07-pss */", (7,))
    r = rows(conn, "SELECT queryid, query, calls, mean_exec_time, rows, shared_blks_hit + shared_blks_read AS blks FROM pg_stat_statements WHERE query LIKE '%learn-07-pss%' ORDER BY calls DESC")
    assert [x["calls"] for x in r] == [3, 1] and r[0]["query"] == r[1]["query"] and r[0]["queryid"] != r[1]["queryid"]   # 상수는 $n 으로 정규화돼 리터럴 3회가 한 줄, 바인딩한 1회는 텍스트는 같아도 queryid 가 다르다 (Const vs Param)
    assert "grp = $1 AND pad = $2" in r[0]["query"]
    assert r[0]["rows"] == 3 and r[0]["mean_exec_time"] > 0 and r[0]["blks"] > 0
    assert q1(conn, "SHOW compute_query_id") == "on" and q1(conn, "SELECT queryid IS NOT NULL FROM pg_stat_statements LIMIT 1")
