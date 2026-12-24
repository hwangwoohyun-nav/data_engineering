"""notes/06-query-plan.md 의 증거. CBO 통계가 어디서 오고, 추정 행 수(cardinality)가 어떻게 바뀌며, 프로파일로 실제 실행을 어떻게 보나."""
import re
import time

import pytest

from conftest import rows, scalar, sql, wait_for

ANSI = re.compile(r"\x1b\[[0-9;]*m")


def plan(conn, query, level=""):
    return "\n".join(r[0] for r in sql(conn, f"EXPLAIN {level} {query}"))


def lines(text, pattern):
    return [line.strip() for line in text.splitlines() if re.search(pattern, line)]


def cardinality(conn, query):
    return int(re.search(r"cardinality=(\d+)", plan(conn, query))[1])


@pytest.fixture(scope="module", autouse=True)
def tables(conn, db):
    sql(conn, "CREATE TABLE big (id INT, k INT, v INT) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2")
    sql(conn, "CREATE TABLE small (k INT, name VARCHAR(10)) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 2")


def test_statistics_are_collected_on_first_load(conn, db):
    assert rows(conn, f"SHOW STATS META WHERE `Database` = '{db}'") == []
    sql(conn, "INSERT INTO big SELECT generate_series, generate_series % 100, generate_series FROM TABLE(generate_series(1, 200000))")
    sql(conn, "INSERT INTO small SELECT generate_series, concat('n', generate_series) FROM TABLE(generate_series(1, 100))")
    assert scalar(conn, "ADMIN SHOW FRONTEND CONFIG LIKE 'enable_statistic_collect_on_first_load'", ) == "enable_statistic_collect_on_first_load"
    meta = {r["Table"]: (r["Type"], r["Properties"]) for r in rows(conn, f"SHOW STATS META WHERE `Database` = '{db}'")}
    assert meta == {"big": ("FULL", "{full_once_times=1}"), "small": ("FULL", "{full_once_times=1}")}   # 첫 적재 직후 FULL 통계가 이미 있다
    st = rows(conn, "SELECT column_name, row_count, null_count, min, max, hll_cardinality(ndv) AS ndv FROM _statistics_.column_statistics WHERE table_name = %s AND column_name = 'k'", (f"{db}.big",))
    assert st[0] == {"column_name": "k", "row_count": 200000, "null_count": 0, "min": "0", "max": "99", "ndv": 100}


def test_cardinality_estimate_is_rows_over_ndv(conn, db):
    assert cardinality(conn, "SELECT sum(v) FROM big WHERE k = 5") == 2000           # 200000 / ndv 100
    assert cardinality(conn, "SELECT sum(v) FROM big WHERE k < 10") == 20202          # min/max 로 범위 선택도 추정
    costs = plan(conn, "SELECT sum(v) FROM big WHERE k = 5", "COSTS")
    assert lines(costs, r"column statistics") and lines(costs, r"ESTIMATE")          # COSTS 는 노드마다 열 통계 [min, max, null, size, ndv]
    logical = plan(conn, "SELECT sum(v) FROM big WHERE k = 5", "LOGICAL")
    assert "Estimates: {row: 2000" in logical and len(logical.splitlines()) < len(costs.splitlines())


def test_skew_needs_a_histogram(conn, db):
    sql(conn, "INSERT INTO big SELECT generate_series, 5, generate_series FROM TABLE(generate_series(200001, 400000))")   # k=5 만 20만 행 추가 (치우침)
    assert cardinality(conn, "SELECT sum(v) FROM big WHERE k = 5") == 4000           # 행 수는 400000 으로 반영됐지만 균등 가정(1/ndv) 그대로
    sql(conn, "ANALYZE TABLE big WITH SYNC MODE")
    assert cardinality(conn, "SELECT sum(v) FROM big WHERE k = 5") == 4000           # 기본 통계를 다시 모아도 분포는 모른다
    sql(conn, "ANALYZE TABLE big UPDATE HISTOGRAM ON k WITH SYNC MODE")
    est = cardinality(conn, "SELECT sum(v) FROM big WHERE k = 5")
    assert 150000 < est < 250000                                                      # 히스토그램(MCV) 으로 실제(202000)에 가깝게
    h = rows(conn, "SELECT column_name, mcv FROM _statistics_.histogram_statistics WHERE table_name = %s", (f"{db}.big",))
    assert h[0]["column_name"] == "k" and '["5","' in h[0]["mcv"]                     # most common values 에 5 가 있다


def test_predicates_propagate_through_join_and_small_side_builds(conn, db):
    p = plan(conn, "SELECT s.name, sum(b.v) FROM big b JOIN small s ON b.k = s.k WHERE s.k < 10 GROUP BY s.name")
    assert "join op: INNER JOIN (BUCKET_SHUFFLE(S))" in p
    assert len(lines(p, r"PREDICATES: .*k < 10")) == 2                                 # s.k < 10 이 등호 조인을 타고 big 쪽 스캔에도 붙는다
    # EXPLAIN 은 조인의 오른쪽(build) 입력을 "|----N:EXCHANGE" 로 그린다. 그 EXCHANGE 가 small 스캔 프래그먼트에서 온다
    build_id = re.search(r"\|----(\d+):EXCHANGE", p)[1]
    frag = p[p.index(f"EXCHANGE ID: {build_id.zfill(2)}"):]
    assert "TABLE: small" in frag.split("PLAN FRAGMENT")[0]
    p2 = plan(conn, "SELECT s.name, sum(b.v) FROM small s JOIN big b ON b.k = s.k GROUP BY s.name")
    build2 = re.search(r"\|----(\d+):EXCHANGE", p2)[1]
    assert "TABLE: small" in p2[p2.index(f"EXCHANGE ID: {build2.zfill(2)}"):].split("PLAN FRAGMENT")[0]   # 쓴 순서와 무관하게 작은 쪽이 build
    assert "group by: 2: k" in p                                                       # 조인 전에 k 로 먼저 집계(pre-aggregation) 해 조인 입력을 줄인다


def test_runtime_filters_only_in_verbose(conn, db):
    q = "SELECT count(*) FROM big b JOIN small s ON b.k = s.k WHERE s.k < 10"
    assert "runtime filter" not in plan(conn, q)
    v = plan(conn, q, "VERBOSE")
    assert lines(v, r"build runtime filters") and lines(v, r"filter_id = 0, build_expr = \(4: k\)")
    assert lines(v, r"filter_id = 0, probe_expr = \(2: k\)")                           # small 의 k 집합을 big 스캔에 내려보낸다


def test_query_profile(conn, db):
    q = "SELECT s.name, sum(b.v) FROM big b JOIN small s ON b.k = s.k GROUP BY s.name"
    sql(conn, "SET enable_profile = true")
    try:
        sql(conn, q)
    finally:
        sql(conn, "SET enable_profile = false")
    entry = wait_for(lambda: next((p for p in rows(conn, "SHOW PROFILELIST LIMIT 20") if p["Statement"].startswith(q[:50]) and p["State"] == "Finished"), None),
                     timeout=30, what="프로파일 등록")
    text = ANSI.sub("", "\n".join(r[0] for r in sql(conn, f"ANALYZE PROFILE FROM '{entry['QueryId']}'")))
    assert text.startswith("Summary") and f"QueryId: {entry['QueryId']}" in text and "State: Finished" in text
    assert "Top Most Time-consuming Nodes:" in text and "OLAP_SCAN (id=0)" in text
    assert "HASH_JOIN (id=6) [BUCKET_SHUFFLE(S), INNER JOIN]" in text
    assert re.search(r"OutputRows: 99", text)                                          # 실제 행 수 (추정이 아니라 실측)
    assert "enable_profile: false -> true" in text                                     # 기본값과 다른 세션 변수를 적어 준다


def test_pipeline_parallelism_defaults(conn):
    assert scalar(conn, "SELECT @@pipeline_dop") == 0                                   # 0 = 자동 (BE 코어 수 / 2)
    assert scalar(conn, "SELECT @@enable_pipeline_engine") == 1
    assert scalar(conn, "SELECT @@parallel_fragment_exec_instance_num") == 1           # 파이프라인 엔진에서는 dop 가 병렬도를 정한다
