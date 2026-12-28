"""notes/10-query-execution.md 의 증거. EXPLAIN 네 종류, PREWHERE, query_log, 설정의 계층과 제한, 메모리/스레드, 집계 함수 결합자와 근사 함수, 쿼리 캐시, KILL QUERY."""
import threading
import time
import uuid

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import cmd, flush_logs, get_client, q, q1, query_log, run

S = {"async_insert": 0}
Q = "SELECT url, count() AS c, avg(dur) FROM h WHERE dur > 990 GROUP BY url ORDER BY c DESC LIMIT 3"


def explain(ch, kind, sql, **settings):
    """clickhouse-connect 는 EXPLAIN AST 결과의 타입 헤더를 Native 로 못 읽으므로 raw TSV 로 받는다."""
    return ch.raw_query(f"EXPLAIN {kind} {sql}", settings=settings or None, fmt="TSVRaw").decode()


def run_null(ch, sql, **settings):
    """FORMAT Null 로 결과 없이 돌리고(클라이언트가 FORMAT Native 를 덧붙이지 못하게 command 사용) query_id 를 돌려준다."""
    qid = str(uuid.uuid4())
    ch.command(sql + " FORMAT Null", settings={**settings, "query_id": qid})
    return qid


def err_code(fn):
    with pytest.raises(DatabaseError) as err:
        fn()
    return int(str(err.value).split("Code: ")[1].split(".")[0])


@pytest.fixture(scope="module")
def h(ch):
    cmd(ch, "CREATE TABLE h (ts DateTime, uid UInt32, url String, dur UInt32, big String) ORDER BY (uid, ts)")
    cmd(ch, "INSERT INTO h SELECT toDateTime('2024-01-01') + number, number % 100000, concat('/p/', toString(number % 1000)), number % 1000, repeat('x', 200) FROM numbers(2000000)", max_insert_threads=1, **S)
    cmd(ch, "OPTIMIZE TABLE h FINAL")
    return "h"


def test_explain_has_four_levels(ch, db, h):
    assert explain(ch, "AST", Q).startswith("SelectWithUnionQuery")
    assert "WHERE greater(dur, 990)" in explain(ch, "SYNTAX", Q)                                   # 재작성된 SQL
    plan = explain(ch, "PLAN", Q)
    assert plan.index("Limit") < plan.index("Sorting") < plan.index("Aggregating") < plan.index("ReadFromMergeTree")   # 위가 출력, 아래가 읽기
    assert f"ReadFromMergeTree ({db}.h)" in plan and "Prewhere filter column:  dur > 990" in plan
    assert "Bucket top-K: 3 descending" in plan                                                    # ORDER BY count LIMIT 3 이 집계 단계로 내려간다
    pipeline = explain(ch, "PIPELINE", Q, max_threads=2)
    assert "AggregatingTransform × 2" in pipeline and "MergingSortedTransform 2 → 1" in pipeline  # 스레드 수만큼 병렬 스트림
    assert q(ch, "EXPLAIN ESTIMATE " + Q) == [(db, "h", 1, 2000000, 245)]                        # (parts, rows, marks)


def test_prewhere_reads_filter_columns_first(ch, h):
    sql = "SELECT count(), max(length(big)) FROM h WHERE dur > 995"
    with_pw, without = run(ch, sql).summary, run(ch, sql, optimize_move_to_prewhere=0).summary
    assert int(without["read_bytes"]) > 2 * int(with_pw["read_bytes"])                            # dur 로 먼저 거르고 big 은 통과한 행만 읽는다
    plan = explain(ch, "PLAN", "SELECT url FROM h WHERE dur > 990 AND big != ''")
    assert "Prewhere filter column:  big.size != 0 AND dur > 990" in plan                        # 옵티마이저가 자동으로 옮긴다


def test_query_log_records_everything_about_a_query(ch, db, h):
    r = run(ch, Q, log_comment="learn-10")
    ql = query_log(ch, r.query_id)
    assert ql["type"] == "QueryFinish" and ql["query_kind"] == "Select" and ql["result_rows"] == 3
    assert ql["read_rows"] == 2000000 and ql["tables"] == [f"{db}.h"] and sorted(ql["columns"]) == [f"{db}.h.dur", f"{db}.h.url"]
    assert ql["log_comment"] == "learn-10" and ql["Settings"]["log_comment"] == "learn-10"       # 바뀐 설정만 Settings 맵에
    assert "max_threads" not in ql["Settings"]
    assert ql["ProfileEvents"]["SelectedMarks"] == 245 and ql["ProfileEvents"]["SelectedParts"] == 1
    assert ql["memory_usage"] > 0 and ql["query_duration_ms"] >= 0


def test_settings_layers_and_readonly(ch, db, h):
    assert q(ch, "SELECT value, changed FROM system.settings WHERE name = 'max_threads'") == [("auto(48)", 0)]
    assert q1(ch, "SELECT getSetting('max_threads')", max_threads=4) == 4                           # 쿼리별(HTTP 파라미터)
    cmd(ch, "SET max_threads = 8")                                                                 # 세션(clickhouse-connect 는 session_id 를 써서 유지)
    try:
        assert q1(ch, "SELECT getSetting('max_threads')") == 8
        assert q1(ch, "SELECT getSetting('max_threads') SETTINGS max_threads = 3") == 3              # 쿼리 SETTINGS 절이 세션을 이긴다
        assert q1(ch, "SELECT getSetting('max_threads')", max_threads=2) == 2
    finally:
        cmd(ch, "SET max_threads = 48")
    ro = get_client(database=db, readonly=1)
    assert err_code(lambda: q(ro, "INSERT INTO h VALUES (now(), 1, 'x', 1, 'y')")) == 164          # readonly=1: 쓰기 금지
    assert q1(ro, "SELECT getSetting('max_threads')", max_threads=2) == 2                           # HTTP 에선 readonly=1 이어도 설정 변경은 허용(readonly=2 와 같게 다룬다)
    assert err_code(lambda: q(ch, "SELECT 1", no_such_setting=1)) == 115                           # 모르는 설정은 오류


def test_resource_limits_throw_or_break(ch, h):
    assert err_code(lambda: q(ch, "SELECT sum(length(g)) FROM (SELECT uid, groupArray(big) AS g FROM h GROUP BY uid)", max_memory_usage=50_000_000)) == 241
    assert err_code(lambda: q(ch, "SELECT count() FROM h WHERE dur = 1", max_rows_to_read=1000, use_query_condition_cache=0)) == 158
    assert q1(ch, "SELECT count() FROM h WHERE dur = 1", max_rows_to_read=1000, read_overflow_mode="break", use_query_condition_cache=0) < 2000   # 읽은 만큼만의 부분 결과
    assert err_code(lambda: q(ch, "SELECT count() FROM numbers(10000000000) WHERE number % 7 = 1", max_execution_time=1)) == 159
    assert err_code(lambda: q(ch, "SELECT number FROM numbers(10)", max_result_rows=5)) == 396
    assert len(q(ch, "SELECT number FROM numbers(10)", max_result_rows=5, result_overflow_mode="break")) == 10   # break 는 블록 단위라 10행이 그대로 온다


def test_external_group_by_spills_to_disk(ch, h):
    sql = "SELECT count() FROM (SELECT uid, url, count() FROM h GROUP BY uid, url)"
    in_memory = run(ch, sql)
    spilled = run(ch, sql, max_bytes_before_external_group_by=10_000_000, max_bytes_ratio_before_external_group_by=0)
    assert in_memory.result_rows == spilled.result_rows == [(100000,)]
    ev = query_log(ch, spilled.query_id)["ProfileEvents"]
    assert ev["ExternalAggregationWritePart"] > 10 and ev["ExternalAggregationMerge"] >= 1
    assert "ExternalAggregationWritePart" not in query_log(ch, in_memory.query_id)["ProfileEvents"]


def test_max_threads_trades_memory_for_speed(ch, h):
    sql = "SELECT uid, count() FROM h GROUP BY uid"
    one = query_log(ch, run_null(ch, sql, max_threads=1))
    eight = query_log(ch, run_null(ch, sql, max_threads=8))
    assert len(one["thread_ids"]) == 1 and len(eight["thread_ids"]) == 9                           # 주 스레드 + 8
    assert eight["memory_usage"] > 2 * one["memory_usage"]                                         # 스레드마다 해시 테이블


def test_combinators_and_approximate_functions(ch, h):
    assert q(ch, "SELECT countIf(dur > 990), sumIf(dur, uid = 1), avgIf(dur, url = '/p/1') FROM h") == [(18000, 20, 1.0)]
    assert q(ch, "SELECT sumArray([1, 2, 3]), uniqArray([1, 1, 2]), groupArrayIf(number, number % 2 = 0) FROM numbers(5)") == [(30, 2, [0, 2, 4])]
    assert q1(ch, "SELECT uniqMerge(s) FROM (SELECT uniqState(uid) AS s FROM h GROUP BY url)") == q1(ch, "SELECT uniq(uid) FROM h")   # -State 를 다시 합쳐도 같은 추정
    assert q1(ch, "SELECT finalizeAggregation(uniqState(number)) FROM numbers(10)") == 10
    exact, u, comb, hll = (q1(ch, f"SELECT {f}(uid) FROM h") for f in ["uniqExact", "uniq", "uniqCombined", "uniqHLL12"])
    assert exact == 100000 and all(abs(v - exact) / exact < 0.02 for v in [u, comb, hll])        # 근사 함수는 2% 안
    approx, exact_q = q(ch, "SELECT quantile(0.5)(dur), quantileExact(0.5)(dur) FROM h")[0]
    assert exact_q == 500 and abs(approx - 500) < 10                                               # 기본 quantile 은 표본(reservoir) 기반 근사라 어긋날 수 있다 (우연히 같을 수도)
    assert q(ch, "SELECT toTypeName(quantile(0.5)(dur)), toTypeName(quantileExact(0.5)(dur)) FROM h") == [("Float64", "UInt32")]
    assert q(ch, "SELECT argMax(url, dur), topK(1)(url) FROM h")[0][0] == "/p/999"
    assert q(ch, "SELECT uid % 2 AS p, url = '/p/1' AS u, count() FROM h GROUP BY ROLLUP(p, u) ORDER BY p, u") == [(0, 0, 1000000), (0, 0, 1000000), (0, 0, 2000000), (1, 0, 998000), (1, 0, 1000000), (1, 1, 2000)]


def test_query_cache_is_opt_in_and_skips_nondeterministic(ch, h):
    sql = "SELECT count() FROM h WHERE dur = 7"
    cmd(ch, "SYSTEM DROP QUERY CACHE")
    first = run(ch, sql, use_query_cache=1, use_query_condition_cache=0)
    second = run(ch, sql, use_query_cache=1, use_query_condition_cache=0)
    assert first.result_rows == second.result_rows
    assert query_log(ch, first.query_id)["read_rows"] == 2000000 and query_log(ch, first.query_id)["ProfileEvents"]["QueryCacheMisses"] == 1
    assert query_log(ch, second.query_id)["read_rows"] == 1 and query_log(ch, second.query_id)["ProfileEvents"]["QueryCacheHits"] == 1
    assert q1(ch, "SELECT count() FROM system.query_cache WHERE query LIKE '%dur = 7%'") == 1
    assert err_code(lambda: q(ch, "SELECT now(), count() FROM h", use_query_cache=1)) == 704       # now() 가 있으면 기본은 오류


def test_kill_query(ch, db, h):
    marker = f"learn-10-slow-{uuid.uuid4().hex[:8]}"
    ended = {}

    def slow():
        try:
            get_client(database=db).query(f"SELECT count() FROM numbers(100000000000) WHERE sleepEachRow(0.1) = 0 SETTINGS max_block_size = 1 /* {marker} */")
        except DatabaseError as e:
            ended["error"] = str(e)

    th = threading.Thread(target=slow)
    th.start()
    time.sleep(1.5)
    assert q(ch, f"SELECT is_cancelled FROM system.processes WHERE query LIKE '%{marker}%' AND query NOT LIKE '%system.processes%'") == [(0,)]
    killed = q(ch, f"KILL QUERY WHERE query LIKE '%{marker}%' AND query NOT LIKE '%KILL%' SYNC")
    assert len(killed) == 1 and killed[0][0] == "finished"
    th.join(10)
    assert "Code: 394" in ended["error"]                                                           # QUERY_WAS_CANCELLED
    flush_logs(ch)
    assert q(ch, f"SELECT type, exception_code FROM system.query_log WHERE query LIKE '%{marker}%' AND query NOT LIKE '%KILL%' AND query NOT LIKE '%system.%' AND type != 'QueryStart'") == [("ExceptionWhileProcessing", 394)]
