"""notes/08-explain-stats.md 의 증거. 쿼리가 Tez 를 타는지, 통계만으로 답하는지, 계획이 어떻게 생겼는지."""
import pytest

from conftest import describe_formatted, hs2_path, run


def explain(conn, sql, mode=""):
    return "\n".join(r[0] for r in run(conn, f"EXPLAIN {mode} {sql}"))


@pytest.fixture(scope="module", autouse=True)
def data(hive, db):
    run(hive, f"CREATE TABLE {db}.t (id INT, v STRING, region STRING) STORED AS ORC")
    run(hive, f"INSERT INTO {db}.t SELECT pos, concat('v', pos), CASE WHEN pos % 2 = 0 THEN 'kr' ELSE 'jp' END FROM (SELECT posexplode(split(space(99), ' ')) AS (pos, x)) s")
    run(hive, f"CREATE TABLE {db}.m STORED AS ORC AS SELECT * FROM {db}.t")
    run(hive, f"ALTER TABLE {db}.m SET TBLPROPERTIES ('EXTERNAL' = 'FALSE')")      # 진짜 managed (01장: CREATE TABLE 은 EXTERNAL 로 번역된다)


def test_simple_select_is_a_fetch_task_without_tez(conn):
    assert run(conn, "SET hive.fetch.task.conversion") == [("hive.fetch.task.conversion=more",)]
    plan = explain(conn, "SELECT id, v FROM t WHERE id < 10 LIMIT 5")
    assert "Fetch Operator" in plan and "Map 1" not in plan and "Vertex" not in plan      # 단순 SELECT/필터/LIMIT 는 HS2 가 직접 읽는다
    run(conn, "SET hive.fetch.task.conversion=none")
    plan = explain(conn, "SELECT id, v FROM t WHERE id < 10 LIMIT 5")
    assert "Map 1" in plan                                                                    # 같은 쿼리가 Tez DAG 가 된다
    run(conn, "RESET")                                                                        # 세션 설정 전부 기본값으로
    assert run(conn, "SET hive.fetch.task.conversion") == [("hive.fetch.task.conversion=more",)]


def test_insert_autogathers_stats_and_managed_count_star_is_answered_from_them(conn):
    for t in ("t", "m"):
        info = describe_formatted(conn, t)
        assert info["params"]["numRows"] == "100" and info["params"]["numFiles"] == "1"
        assert '\\"BASIC_STATS\\":\\"true\\"' in info["params"]["COLUMN_STATS_ACCURATE"]     # 기본/열 통계가 정확하다는 표시
    assert run(conn, "SET hive.compute.query.using.stats") == [("hive.compute.query.using.stats=true",)]
    plan = explain(conn, "SELECT count(*), max(id), min(id) FROM m")
    assert "TableScan" not in plan and plan.rstrip().endswith("Fetch Operator\n    limit:1")   # managed: 메타스토어 통계로 답한다
    assert run(conn, "SELECT count(*), max(id), min(id) FROM m") == [(100, 99, 0)]
    plan = explain(conn, "SELECT count(*) FROM t")
    assert "TableScan [TS_0]" in plan and "Map 1" in plan                                    # external(번역된 테이블 포함): 파일이 바뀔 수 있으니 항상 센다


def test_stats_become_stale_after_load_and_hive_scans_again(conn, staging):
    run(conn, "CREATE TABLE t_text (id INT, v STRING)")
    run(conn, "ALTER TABLE t_text SET TBLPROPERTIES ('EXTERNAL' = 'FALSE')")
    run(conn, "INSERT INTO t_text VALUES (1, 'a')")
    assert "TableScan" not in explain(conn, "SELECT count(*) FROM t_text")
    (staging / "more.txt").write_text("2\x01b\n3\x01c\n")
    run(conn, f"LOAD DATA LOCAL INPATH '{hs2_path('more.txt')}' INTO TABLE t_text")
    params = describe_formatted(conn, "t_text")["params"]
    assert params["numRows"] == "1" and "COLUMN_STATS_ACCURATE" not in params                 # LOAD 는 행 수를 모른다 → 부정확 표시
    assert "TableScan" in explain(conn, "SELECT count(*) FROM t_text")                        # 그래서 다시 센다
    assert run(conn, "SELECT count(*) FROM t_text") == [(3,)]
    run(conn, "ANALYZE TABLE t_text COMPUTE STATISTICS")
    params = describe_formatted(conn, "t_text")["params"]
    assert params["numRows"] == "3" and "COLUMN_STATS_ACCURATE" in params
    assert "TableScan" not in explain(conn, "SELECT count(*) FROM t_text")


def test_column_stats_and_describe_formatted_column(conn):
    run(conn, "ANALYZE TABLE t COMPUTE STATISTICS FOR COLUMNS id, region")
    stats = dict(r[:2] for r in run(conn, "DESCRIBE FORMATTED t id"))                        # (항목, 값) 세로 목록
    assert stats["col_name"] == "id" and stats["data_type"] == "int"
    assert stats["min"] == "0" and stats["max"] == "99" and stats["num_nulls"] == "0"
    assert 90 <= int(stats["distinct_count"]) <= 110                                          # HLL 근사
    assert dict(r[:2] for r in run(conn, "DESCRIBE FORMATTED t region"))["distinct_count"] == "2"


def test_explain_shows_row_estimates_from_stats_and_cbo(conn):
    plan = explain(conn, "SELECT region, count(*) FROM t WHERE id < 50 GROUP BY region")
    assert "Plan optimized by CBO." in plan
    assert "TableScan [TS_0] (rows=100 width=" in plan                                       # 통계에서 온 추정치
    assert "Filter Operator [FIL_" in plan and "(rows=51 width=" in plan                       # id < 50 → 약 절반 (min/max 로 추정)
    cbo = explain(conn, "SELECT region, count(*) FROM t WHERE id < 50 GROUP BY region", "CBO")
    assert "CBO PLAN:" in cbo and "HiveAggregate" in cbo and "HiveFilter" in cbo and "HiveTableScan" in cbo   # Calcite 논리 계획
    run(conn, "SET hive.cbo.enable=false")
    assert not explain(conn, "SELECT region, count(*) FROM t GROUP BY region").startswith("Plan optimized by CBO.")   # 끄면 그 줄이 없다


def test_explain_analyze_reports_actual_rows(conn):
    plan = explain(conn, "SELECT region, count(*) FROM t WHERE id < 50 GROUP BY region", "ANALYZE")
    assert "TableScan [TS_0] (rows=100/100 width=" in plan                                   # 추정/실제
    assert "Filter Operator [FIL_9] (rows=51/50 width=" in plan                                # 추정 51, 실제 50
    assert "(rows=2/2 width=" in plan                                                          # group by 결과 2행


def test_predicate_pushdown_into_orc_scan(conn):
    run(conn, "SET hive.explain.user=false")                                                   # 고전 형식(STAGE PLANS)에만 filterExpr 가 보인다
    plan = explain(conn, "SELECT v FROM t WHERE id = 7 AND region = 'jp'")
    assert "filterExpr: ((id = 7) and (region = 'jp'))" in plan                             # TableScan 에 필터가 붙는다 (ORC 가 stripe/row group 을 건너뛴다)
    assert "predicate: ((id = 7) and (region = 'jp'))" in plan                              # 그래도 Filter Operator 는 남는다 (ORC 는 블록 단위로만 거른다)
    run(conn, "SET hive.optimize.ppd=false")
    plan = explain(conn, "SELECT v FROM t WHERE id = 7 AND region = 'jp'")
    assert "filterExpr:" not in plan and "predicate:" in plan                                # 끄면 전부 읽고 나서 거른다


def test_vectorization_and_explain_vectorization(conn):
    assert run(conn, "SET hive.vectorized.execution.enabled") == [("hive.vectorized.execution.enabled=true",)]
    plan = explain(conn, "SELECT region, count(*) FROM t GROUP BY region", "VECTORIZATION")
    assert "Execution mode: vectorized" in plan and "enabledConditionsMet:" in plan
    assert "Execution mode: vectorized" in plan and "inputFileFormats: org.apache.hadoop.hive.ql.io.orc.OrcInputFormat" in plan
    plan = explain(conn, "SELECT region, count(*) FROM t GROUP BY region")
    assert "Map 1 [SIMPLE_EDGE] vectorized" in plan and "Reducer 2 vectorized" in plan


def test_set_v_lists_everything_and_set_is_session_scoped(conn, hive):
    run(conn, "SET hive.exec.reducers.max=7")
    assert run(conn, "SET hive.exec.reducers.max") == [("hive.exec.reducers.max=7",)]
    assert run(hive, "SET hive.exec.reducers.max") == [("hive.exec.reducers.max=1009",)]      # 다른 세션(공용 연결)은 그대로
    all_settings = run(conn, "SET -v")
    assert len(all_settings) > 1000 and any(r[0].startswith("hive.exec.reducers.max=7") for r in all_settings)
    assert run(conn, "SET hive.notaproperty") == [("hive.notaproperty is undefined",)]
