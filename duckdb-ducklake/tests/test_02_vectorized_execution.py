"""notes/02-vectorized-execution.md 의 증거. 벡터 2048 행, 청크 단위로 흐르는 결과, 프로파일 JSON, 스레드 병렬, Python UDF 비용, late materialization."""
from __future__ import annotations

import os

import duckdb
import pyarrow.compute as pc
import pytest
from duckdb import sqltypes as T

from conftest import elapsed, explain, one, operators, profile, q

VECTOR = 2048
ROW_GROUP = 122_880


@pytest.fixture
def big(con):
    con.execute("create table t as select i, i % 1000 as k, random() as f from range(5000000) r(i)")
    return con


def test_vector_is_2048_rows(big):
    """실행기는 2,048 행 벡터(DataChunk) 단위로 흐른다. fetch_df_chunk 는 벡터 단위, arrow UDF 는 벡터 하나씩 받는다."""
    res = big.execute("select * from t limit 10000")
    assert len(res.fetch_df_chunk()) == VECTOR
    assert len(res.fetch_df_chunk(2)) == 2 * VECTOR
    big.complete()

    calls: list[int] = []
    def add1(x):
        calls.append(len(x))
        return pc.add(x, 1)
    big.create_function("add1", add1, [T.BIGINT], T.BIGINT, type="arrow")
    assert one(big, "select sum(add1(i)) from t where i < 1000000") == 500_000_500_000
    assert max(calls) == VECTOR and sum(calls) == 1_000_000
    assert len(calls) == -(-1_000_000 // VECTOR)              # 489: 필터를 통과한 행을 다시 2048 씩 묶는다 (마지막 조각은 작다)
    assert min(calls) < VECTOR


def test_profile_json_structure(big):
    """EXPLAIN ANALYZE + enable_profiling=json: io/operator/optimizer/planner/... 섹션. 연산자 노드마다 type·intermediate_rows·timing·extra_info."""
    prof = profile(big, "select k, sum(f) from t where i > 100 group by k")
    assert {"io", "operator", "optimizer", "physical_planner", "planner", "query", "system"} <= set(prof)
    scan, = operators(prof, "TABLE_SCAN")
    assert scan["extra_info"]["Filters"] == "(i > 100)"                # 필터가 스캔까지 내려갔다
    assert scan["extra_info"]["Projections"] == ["k", "f"]            # 필요한 열만 (i 는 필터용으로 읽되 위로 안 올린다)
    assert scan["intermediate_rows"] == 4_999_899
    agg, = operators(prof, "GROUP_BY")
    assert agg["type"] == "PERFECT_HASH_GROUP_BY"                      # 작은 정수 범위 그룹키는 perfect hash
    assert agg["intermediate_rows"] == 1000
    assert all(isinstance(n["timing"], float) for n in operators(prof))
    assert "late_materialization" in prof["optimizer"] and "filter_pushdown" in prof["optimizer"]
    assert {r[0] for r in q(big, "select name from duckdb_optimizers()")} >= {"filter_pushdown", "late_materialization", "join_order"}


def test_threads_parallelize_per_row_group(big):
    """병렬 단위는 row group. 5M 행(41 row group) 집계는 스레드를 늘리면 빨라지고, 한 row group 만 읽는 쿼리는 그대로다."""
    assert one(big, "select current_setting('threads')") == os.cpu_count()
    def run_agg():
        big.execute("select count(*) from (select k, count(*), sum(f) from t group by k)").fetchall()
    def run_small():
        big.execute("select count(*) from t where i < 100000 and k = 3").fetchall()
    big.execute("set threads = 1"); t1 = elapsed(run_agg, 5); s1 = elapsed(run_small, 5)
    big.execute("set threads = 16"); t16 = elapsed(run_agg, 5); s16 = elapsed(run_small, 5)
    assert t1 / t16 > 2, (t1, t16)
    assert s1 < 0.01 and s16 < 0.01 and s1 / s16 < 2, (s1, s16)       # 한 row group 은 한 스레드가 처리한다
    assert one(big, "select count(distinct row_group_id) from pragma_storage_info('t')") == -(-5_000_000 // ROW_GROUP)


def test_python_udf_cost(big):
    """Python UDF 는 행마다(native) 또는 벡터마다(arrow) 파이썬으로 나간다. 사칙연산은 SQL 이 10 배 이상 빠르다. 2.0 타입은 duckdb.sqltypes."""
    with pytest.raises(AttributeError):
        duckdb.typing                                                   # 1.x 의 duckdb.typing 은 없다
    seen: list[str] = []
    def add1_native(x):
        seen.append(type(x).__name__)
        return x + 1
    big.create_function("add1_native", add1_native, [T.BIGINT], T.BIGINT)       # 기본 type=native
    big.create_function("add1_arrow", lambda x: pc.add(x, 1), [T.BIGINT], T.BIGINT, type="arrow")
    sub = "from t where i < 1000000"
    t_sql = elapsed(lambda: big.execute(f"select sum(i + 1) {sub}").fetchall(), 3)
    t_native = elapsed(lambda: big.execute(f"select sum(add1_native(i)) {sub}").fetchall(), 3)
    t_arrow = elapsed(lambda: big.execute(f"select sum(add1_arrow(i)) {sub}").fetchall(), 3)
    assert set(seen) == {"int"} and len(seen) >= 1_000_000             # 행마다 파이썬 int 하나
    assert t_native / t_sql > 3 and t_arrow / t_sql > 3, (t_sql, t_native, t_arrow)
    assert t_native < 1 and t_arrow < 1
    assert one(big, f"select sum(add1_native(i)) {sub}") == one(big, f"select sum(add1_arrow(i)) {sub}") == 500_000_500_000
    assert q(big, "select function_type from duckdb_functions() where function_name = 'add1_native'") == [("scalar",)]


def test_late_materialization_for_top_n(big):
    """SELECT * ... ORDER BY f LIMIT 5: 정렬 열만 읽어 Top N 을 구한 뒤 rowid 로 나머지 열을 가져온다 (late materialization). 옵티마이저를 끄면 전체 열 정렬."""
    plan = explain(big, "select * from t order by f limit 5")
    assert "Top N" in plan and "rowid = rowid" in plan and "Dynamic Filter" in plan
    big.execute("set disabled_optimizers = 'late_materialization'")
    plan2 = explain(big, "select * from t order by f limit 5")
    assert "rowid" not in plan2 and "Top N" in plan2


def test_streaming_results_as_arrow_batches(big):
    """relation.to_arrow_reader(batch_size) 는 결과를 다 만들지 않고 배치로 흘린다. DB-API 결과에서 arrow 로 빼면 복사가 한 번 더 들어간다는 경고."""
    rd = big.sql("select * from t limit 10000").to_arrow_reader(batch_size=VECTOR)
    sizes = [b.num_rows for b in rd]
    assert sizes[:3] == [VECTOR] * 3 and sum(sizes) == 10000
    with pytest.warns(DeprecationWarning, match="fetch_record_batch\\(\\) is deprecated"):
        rd = big.sql("select * from t limit 10000").fetch_record_batch(rows_per_batch=5000)      # 2.0: to_arrow_reader 로
    assert [b.num_rows for b in rd] == [5000, 5000]
    with pytest.warns(UserWarning, match="extra copy"):
        big.execute("select * from t limit 100").to_arrow_reader()
    big.complete()
    assert big.sql("select * from t limit 10000").to_arrow_table().num_rows == 10000
    with pytest.warns(DeprecationWarning, match="fetch_arrow_table\\(\\) is deprecated"):
        big.sql("select 1").fetch_arrow_table()
