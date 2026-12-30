"""notes/06-explain.md 의 증거. EXPLAIN 형식(전통/TREE/JSON v2/ANALYZE), access type, 조인(nested loop vs hash join), 힌트, 서브쿼리
(semi-join materialization, derived merge), 히스토그램, 통계 없는 새 테이블의 추정, 정렬/임시 테이블, optimizer trace 와 비용 모델,
prepared statement 의 실행마다 재최적화(플랜 캐시 없음), EXPLAIN FOR CONNECTION."""
import json
import threading
import time

import pytest

from conftest import connect, q, q1, rows, run, var

S = lambda n: f"(WITH RECURSIVE x(seq) AS (SELECT 1 UNION ALL SELECT seq + 1 FROM x WHERE seq < {n}) SELECT seq FROM x) sq"  # noqa: E731
JOIN = "SELECT * FROM ord o JOIN cust c ON c.id = o.cust_id WHERE o.created = '2026-03-01'"


def ex(conn, sql):
    return rows(conn, "EXPLAIN FORMAT=TRADITIONAL " + sql)


def ex1(conn, sql):
    return ex(conn, sql)[0]


def tree(conn, sql):
    return q(conn, "EXPLAIN FORMAT=TREE " + sql)[0][0]


def handler(conn, sql):
    """FLUSH STATUS 뒤 실행하고 0 이 아닌 Handler_*/Sort_*/Created_tmp* 세션 카운터를 돌려준다."""
    run(conn, "FLUSH STATUS")
    q(conn, sql)
    out = {}
    for like in ("Handler_read%", "Sort_%", "Created_tmp%"):
        out.update({k: int(v) for k, v in q(conn, f"SHOW SESSION STATUS LIKE '{like}'") if int(v)})
    out["cost"] = float(q1(conn, "SHOW SESSION STATUS LIKE 'Last_query_cost'", ) if False else q(conn, "SHOW SESSION STATUS LIKE 'Last_query_cost'")[0][1])
    return out


@pytest.fixture(scope="module", autouse=True)
def data(conn):
    run(conn, "SET SESSION cte_max_recursion_depth = 1000000")
    run(conn, "CREATE TABLE cust (id INT PRIMARY KEY, region VARCHAR(10) NOT NULL, tier INT NOT NULL, INDEX (region))")
    run(conn, f"INSERT INTO cust SELECT seq, elt(seq % 4 + 1, 'kr', 'jp', 'us', 'eu'), seq % 5 FROM {S(10000)}")
    run(conn, "CREATE TABLE ord (id INT PRIMARY KEY AUTO_INCREMENT, cust_id INT NOT NULL, amount INT NOT NULL, status VARCHAR(10) NOT NULL, "
              "created DATE NOT NULL, INDEX (cust_id), INDEX (created))")
    run(conn, f"INSERT INTO ord (cust_id, amount, status, created) SELECT seq % 10000 + 1, seq % 1000, if(seq % 100 = 0, 'refund', 'paid'), "
              f"date_add('2026-01-01', INTERVAL seq % 365 DAY) FROM {S(200000)}")
    run(conn, "CREATE TABLE noidx (id INT PRIMARY KEY, v INT NOT NULL)")
    run(conn, f"INSERT INTO noidx SELECT seq, seq % 100 FROM {S(50000)}")
    run(conn, "ANALYZE TABLE cust, ord, noidx")


def test_explain_formats(conn):
    assert var(conn, "explain_format") == "TREE" and var(conn, "explain_json_format_version") == 2
    trad = ex(conn, JOIN)
    assert [(r["table"], r["type"], r["key"], r["ref"]) for r in trad] == [("o", "ref", "created", "const"), ("c", "eq_ref", "PRIMARY", f"{conn.database}.o.cust_id")]
    t = tree(conn, JOIN)
    assert "-> Nested loop inner join" in t and "-> Index lookup on o using created (created = DATE'2026-03-01')" in t
    assert "-> Single-row index lookup on c using PRIMARY (id = o.cust_id)" in t
    j = json.loads(q(conn, "EXPLAIN FORMAT=JSON " + JOIN)[0][0])
    assert j["json_schema_version"] == "2.1" and j["query_plan"]["join_algorithm"] == "nested_loop"       # v2: 실행 트리 그대로
    assert [i["index_access_type"] for i in j["query_plan"]["inputs"]] == ["index_lookup", "index_lookup"]
    cost = j["query_plan"]["estimated_total_cost"]
    run(conn, "SET SESSION explain_json_format_version = 1")
    j1 = json.loads(q(conn, "EXPLAIN FORMAT=JSON " + JOIN)[0][0])
    run(conn, "SET SESSION explain_json_format_version = 2")
    assert float(j1["query_block"]["cost_info"]["query_cost"]) == pytest.approx(cost, abs=0.1)              # v1: query_block/cost_info
    an = q(conn, "EXPLAIN ANALYZE " + JOIN)[0][0]
    assert "(actual time=" in an and "rows=548 loops=1)" in an and "loops=548)" in an                       # 실측: 안쪽 룩업이 548 번
    run(conn, "FLUSH STATUS")
    q(conn, JOIN)
    assert float(q(conn, "SHOW SESSION STATUS LIKE 'Last_query_cost'")[0][1]) == pytest.approx(cost, abs=0.1)


def test_access_types(conn):
    assert ex1(conn, "SELECT * FROM cust WHERE id = 5")["type"] == "const"                                   # PK/유니크 등가: 최적화 단계에서 읽는다
    assert [r["type"] for r in ex(conn, "SELECT * FROM ord o JOIN cust c ON c.id = o.cust_id WHERE o.id < 100")] == ["range", "eq_ref"]
    assert ex1(conn, "SELECT * FROM cust WHERE region = 'kr'")["type"] == "ref"
    r = ex1(conn, "SELECT * FROM ord WHERE created BETWEEN '2026-01-01' AND '2026-01-10'")
    assert r["type"] == "range" and r["Extra"] == "Using index condition"
    r = ex1(conn, "SELECT id FROM cust")
    assert r["type"] == "index" and r["key"] == "region" and r["Extra"] == "Using index"                      # 인덱스 풀스캔 (PK 가 들어 있어 커버링)
    r = ex1(conn, "SELECT * FROM noidx WHERE v = 5")
    assert r["type"] == "ALL" and r["filtered"] == 10.0                                                      # 인덱스 없는 열 등가의 기본 선택도 10%


def test_nested_loop_vs_hash_join(conn):
    sw = var(conn, "optimizer_switch")
    assert "hash_join=on" in sw and "block_nested_loop=on" in sw                                             # 플래그는 둘 다 남아 있지만 실제로 끄는 건 block_nested_loop
    assert "Using join buffer (hash join)" in ex(conn, "SELECT count(*) FROM ord o JOIN noidx n ON n.v = o.amount % 100")[1]["Extra"]
    run(conn, "SET SESSION optimizer_switch = 'hash_join=off'")
    assert "Using join buffer (hash join)" in ex(conn, "SELECT count(*) FROM ord o JOIN noidx n ON n.v = o.amount % 100")[1]["Extra"]   # hash_join 플래그는 효과 없음
    run(conn, "SET SESSION optimizer_switch = 'hash_join=on,block_nested_loop=off'")
    assert ex(conn, "SELECT count(*) FROM ord o JOIN noidx n ON n.v = o.amount % 100")[1]["Extra"] in (None, "Using where")             # 조인 버퍼 없이 nested loop
    run(conn, "SET SESSION optimizer_switch = 'block_nested_loop=on'")
    t = tree(conn, "SELECT count(*) FROM ord o JOIN noidx n ON n.v = o.amount % 100")
    assert "-> Inner hash join (n.v = (o.amount % 100))" in t and "-> Hash\n" in t and "-> Table scan on n" in t   # 작은 쪽(n) 으로 해시를 만든다
    h = handler(conn, JOIN)
    assert h["Handler_read_key"] == 549 and h["Handler_read_next"] == 548                                    # 외부 1 + 내부 548 번 키 탐색
    assert q1(conn, "SELECT count(*) FROM ord o JOIN cust c ON c.id = o.cust_id WHERE o.created = '2026-03-01'") == 548


def test_hints_change_join_order_index_and_session_vars(conn):
    assert [r["table"] for r in ex(conn, JOIN)] == ["o", "c"]
    hinted = ex(conn, JOIN.replace("SELECT *", "SELECT /*+ JOIN_ORDER(c, o) */ *"))
    assert [(r["table"], r["type"]) for r in hinted] == [("c", "ALL"), ("o", "ref")]                         # 순서를 강제하면 cust 풀스캔 + ord ref
    assert ex1(conn, "SELECT /*+ NO_INDEX(cust region) */ * FROM cust WHERE region = 'kr'")["type"] == "ALL"
    r = ex1(conn, "SELECT * FROM ord o WHERE created = '2026-03-01' AND cust_id = 7")
    assert r["type"] == "index_merge" and r["key"] == "cust_id,created" and "intersect(" in r["Extra"]       # 기본: 두 인덱스 교집합
    assert ex1(conn, "SELECT /*+ INDEX(o cust_id) */ * FROM ord o WHERE created = '2026-03-01' AND cust_id = 7")["key"] == "cust_id"   # 힌트로 하나만
    assert q1(conn, "SELECT /*+ SET_VAR(sort_buffer_size = 1048576) */ @@sort_buffer_size") == 1048576
    assert var(conn, "sort_buffer_size") == 262144                                                           # 그 문장에서만


def test_subquery_semijoin_and_derived_merge(conn):
    plan = ex(conn, "SELECT * FROM cust WHERE id IN (SELECT cust_id FROM ord WHERE amount = 999)")
    assert [(r["select_type"], r["table"]) for r in plan] == [("SIMPLE", "cust"), ("SIMPLE", "<subquery2>"), ("MATERIALIZED", "ord")]
    assert plan[1]["key"] == "<auto_distinct_key>"                                                           # 서브쿼리를 중복 제거해 물질화하고 조인
    assert "-> Materialize with deduplication" in tree(conn, "SELECT * FROM cust WHERE id IN (SELECT cust_id FROM ord WHERE amount = 999)")
    merged = ex(conn, "SELECT * FROM (SELECT * FROM cust WHERE region = 'kr') d WHERE tier = 1")
    assert len(merged) == 1 and merged[0]["select_type"] == "SIMPLE" and merged[0]["key"] == "region"         # derived 가 바깥 쿼리에 합쳐진다
    grouped = ex(conn, "SELECT * FROM (SELECT region, count(*) n FROM cust GROUP BY region) d WHERE n > 1")
    assert [r["select_type"] for r in grouped] == ["PRIMARY", "DERIVED"]                                     # GROUP BY 가 있으면 합칠 수 없다
    run(conn, "SET SESSION optimizer_switch = 'derived_merge=off'")
    assert [r["select_type"] for r in ex(conn, "SELECT * FROM (SELECT * FROM cust WHERE region = 'kr') d WHERE tier = 1")] == ["PRIMARY", "DERIVED"]
    run(conn, "SET SESSION optimizer_switch = 'derived_merge=on'")


def test_histogram_fixes_selectivity_of_non_indexed_column(conn, db):
    sql = "SELECT * FROM ord o JOIN cust c ON c.id = o.cust_id WHERE c.region = 'kr' AND o.status = 'refund'"
    assert ex1(conn, "SELECT * FROM ord WHERE status = 'refund'")["filtered"] == 10.0                        # 모르면 10%
    assert ex(conn, sql)[1]["filtered"] == 10.0
    run(conn, "ANALYZE TABLE ord UPDATE HISTOGRAM ON status WITH 8 BUCKETS")
    h = rows(conn, 'SELECT HISTOGRAM->>\'$."histogram-type"\' t, JSON_LENGTH(HISTOGRAM->\'$.buckets\') n, HISTOGRAM->>\'$."sampling-rate"\' s '
                   'FROM information_schema.COLUMN_STATISTICS WHERE SCHEMA_NAME = %s AND TABLE_NAME = \'ord\'', (db,))[0]
    assert h["t"] == "singleton" and h["n"] == 2 and 0 < float(h["s"]) < 1                                    # 값 2 개 → singleton 버킷 2 개, 샘플링
    assert ex1(conn, "SELECT * FROM ord WHERE status = 'refund'")["filtered"] == 1.0                         # 실제 1%
    assert ex(conn, sql)[1]["filtered"] == 1.0
    run(conn, "ANALYZE TABLE ord DROP HISTOGRAM ON status")
    assert ex1(conn, "SELECT * FROM ord WHERE status = 'refund'")["filtered"] == 10.0


def test_estimates_on_a_fresh_table_without_statistics(conn, db):
    run(conn, "CREATE TABLE fresh (id INT PRIMARY KEY, v INT, INDEX (v)) STATS_AUTO_RECALC = 0")                # 자동 재계산을 꺼서 "통계 없음" 을 고정
    assert q1(conn, "SELECT n_rows FROM mysql.innodb_table_stats WHERE database_name = %s AND table_name = 'fresh'", (db,)) == 0
    assert ex1(conn, "SELECT * FROM fresh WHERE v = 1")["rows"] == 1                                         # 빈 테이블도 0 이 아니라 1
    run(conn, f"INSERT INTO fresh SELECT seq, seq % 10 FROM {S(5000)}")
    assert q1(conn, "SELECT n_rows FROM mysql.innodb_table_stats WHERE database_name = %s AND table_name = 'fresh'", (db,)) == 0
    assert ex1(conn, "SELECT * FROM fresh")["rows"] == 5000                                                  # 풀스캔 행 수는 통계 없이도 엔진이 세어 준다
    assert ex1(conn, "SELECT * FROM fresh WHERE v = 1")["rows"] == 500                                       # 상수 등가는 index dive 로 실제 범위를 잰다
    plan = ex(conn, "SELECT * FROM fresh f JOIN fresh g ON g.v = f.v")
    assert (plan[1]["type"], plan[1]["rows"]) == ("ref", 5000)                                               # 상수가 아닌 ref 는 통계(n_diff) 가 필요 → 없으면 전부
    run(conn, "ANALYZE TABLE fresh")
    plan = ex(conn, "SELECT * FROM fresh f JOIN fresh g ON g.v = f.v")
    assert (plan[1]["type"], plan[1]["rows"]) == ("ref", 500)


def test_sort_limit_and_temporary(conn):
    assert ex1(conn, "SELECT * FROM ord ORDER BY amount LIMIT 5")["Extra"] == "Using filesort"
    h = handler(conn, "SELECT * FROM ord ORDER BY amount LIMIT 5")
    assert h["Sort_rows"] == 5 and h["Sort_scan"] == 1                                                       # LIMIT 은 상위 5 개만 유지 (priority queue)
    h = handler(conn, "SELECT * FROM ord ORDER BY amount")
    assert h["Sort_rows"] == 200000
    assert "Sort: ord.amount" in tree(conn, "SELECT * FROM ord ORDER BY amount") and "Sort: ord.amount, limit input to 5 row(s) per chunk" in tree(conn, "SELECT * FROM ord ORDER BY amount LIMIT 5")
    assert ex1(conn, "SELECT * FROM ord WHERE created = '2026-03-01' ORDER BY created")["Extra"] is None       # 인덱스 순서면 정렬 없음
    sql = "SELECT region, count(*) n FROM cust GROUP BY region ORDER BY n DESC"
    assert ex1(conn, sql)["Extra"] == "Using index; Using temporary; Using filesort"
    assert "-> Group aggregate" in tree(conn, sql) and "-> Sort:" in tree(conn, sql)                           # 실제로는 인덱스 순 집계 + 결과 정렬
    assert "Created_tmp_tables" not in handler(conn, sql)                                                    # 임시 테이블은 안 만들었다 (전통 EXPLAIN 의 표시는 근사)
    sql = "SELECT tier, count(*) n FROM cust GROUP BY tier ORDER BY n DESC"
    assert "-> Table scan on <temporary>" in tree(conn, sql) and "-> Aggregate using temporary table" in tree(conn, sql)
    assert handler(conn, sql)["Created_tmp_tables"] == 1                                                     # 인덱스 없는 열 GROUP BY 는 진짜 임시 테이블


def test_optimizer_trace_and_cost_model(conn):
    run(conn, "SET SESSION optimizer_trace = 'enabled=on'")
    q(conn, "SELECT * FROM ord WHERE created = '2026-03-01' AND amount = 5")
    tr = json.loads(q(conn, "SELECT TRACE FROM information_schema.OPTIMIZER_TRACE")[0][0])
    run(conn, "SET SESSION optimizer_trace = 'enabled=off'")
    assert [list(s)[0] for s in tr["steps"]] == ["join_preparation", "join_optimization", "join_execution"]
    jo = [s for s in tr["steps"] if "join_optimization" in s][0]["join_optimization"]["steps"]
    names = [list(s)[0] for s in jo]
    assert names[:5] == ["condition_processing", "substitute_generated_columns", "table_dependencies", "ref_optimizer_key_uses", "rows_estimation"]
    ra = [s for s in jo if "rows_estimation" in s][0]["rows_estimation"][0]["range_analysis"]
    assert ra["table_scan"]["rows"] > 190000 and ra["table_scan"]["cost"] > 19000
    chosen = ra["chosen_range_access_summary"]
    assert chosen["chosen"] is True and chosen["range_access_plan"]["index"] == "created" and chosen["rows_for_plan"] == 548
    assert chosen["cost_for_plan"] < ra["table_scan"]["cost"] / 50                                             # 비용으로 고른다
    alt = ra["analyzing_range_alternatives"]["range_scan_alternatives"][0]
    assert alt["index_dives_for_eq_ranges"] is True and alt["in_memory"] == 1                                 # 등가 범위는 index dive, 버퍼 풀에 있으면 메모리 비용
    costs = {r[0]: (r[1], r[2]) for r in q(conn, "SELECT cost_name, cost_value, default_value FROM mysql.server_cost")}
    assert costs["row_evaluate_cost"] == (None, 0.1) and costs["key_compare_cost"] == (None, 0.05)             # NULL = 기본값 사용
    eng = {r[0]: (r[1], r[2]) for r in q(conn, "SELECT cost_name, cost_value, default_value FROM mysql.engine_cost")}
    assert eng["io_block_read_cost"] == (None, 1.0) and eng["memory_block_read_cost"] == (None, 0.25)
    assert var(conn, "eq_range_index_dive_limit") == 200 and var(conn, "optimizer_search_depth") == 62


def test_prepared_statement_is_reoptimized_every_execution(conn):
    run(conn, "PREPARE p FROM 'SELECT * FROM ord WHERE created BETWEEN ? AND ?'")
    run(conn, "SET @x = '2026-01-01', @y = '2026-01-02'")
    narrow = handler(conn, "EXECUTE p USING @x, @y")
    run(conn, "SET @x = '2026-01-01', @y = '2026-12-31'")
    wide = handler(conn, "EXECUTE p USING @x, @y")
    run(conn, "DEALLOCATE PREPARE p")
    assert "Handler_read_next" in narrow and "Handler_read_rnd_next" not in narrow                            # 좁은 범위: 인덱스 range
    assert wide["Handler_read_rnd_next"] > 200000 and "Handler_read_next" not in wide                         # 넓은 범위: 풀스캔 → 같은 문장이 다른 플랜
    assert wide["cost"] > 20 * narrow["cost"]
    cur = conn.cursor(prepared=True)                                                                          # 커넥터 prepared 커서(COM_STMT_PREPARE) 도 같다
    run(conn, "FLUSH STATUS")
    cur.execute("SELECT sum(amount) FROM ord WHERE created BETWEEN ? AND ?", ("2026-01-01", "2026-12-31"))
    assert cur.fetchall()[0][0] > 0
    assert int(q(conn, "SHOW SESSION STATUS LIKE 'Handler_read_rnd_next'")[0][1]) > 200000
    cur.close()


def test_explain_for_connection(conn, db):
    other = connect(db)
    th = threading.Thread(target=lambda: q(other, "SELECT sleep(3), count(*) FROM ord o JOIN cust c ON c.id = o.cust_id"))
    th.start()
    try:
        time.sleep(0.5)
        plan = ex(conn, f"FOR CONNECTION {other.connection_id}")                                              # 실행 중인 문장의 플랜을 밖에서 본다
        assert [(r["table"], r["type"]) for r in plan] == [("c", "index"), ("o", "ref")]
    finally:
        th.join()
        other.close()
