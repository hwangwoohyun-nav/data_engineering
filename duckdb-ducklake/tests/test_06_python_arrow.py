"""notes/06-python-arrow.md 의 증거. replacement scan 과 register, Arrow 로 들어오고 나가는 경로(lazy·zero-copy), 출력 변환 비용, relational API, 트랜잭션/MVCC, 프로세스 간 파일 잠금."""
from __future__ import annotations

import subprocess
import sys
import textwrap
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pytest
from duckdb import ColumnExpression, ConstantExpression

from conftest import elapsed, one, q


def test_replacement_scan_sources_and_register(con):
    """pandas/polars(DataFrame·LazyFrame)/Arrow(Table·Reader) 지역 변수를 FROM 에 그대로. register() 로 이름을 붙이면 프레임과 무관하게 보인다."""
    df = pd.DataFrame({"a": [1, 2, 3], "s": ["x", "y", "z"]})
    pdf = pl.DataFrame({"a": [1, 2, 3], "s": ["x", "y", "z"]})
    lazy = pdf.lazy().filter(pl.col("a") > 1)
    tbl = pa.table({"a": [1, 2, 3]})
    assert con.sql("select sum(a) from df").fetchall() == con.sql("select sum(a) from pdf").fetchall() == con.sql("select sum(a) from tbl").fetchall() == [(6,)]
    assert con.sql("select count(*) from lazy").fetchall() == [(2,)]

    con.register("reg", df)
    assert one(con, "select count(*) from reg") == 3                 # 헬퍼(다른 프레임) 에서도 보인다
    con.unregister("reg")
    with pytest.raises(duckdb.CatalogException):
        one(con, "select count(*) from reg")


def test_arrow_in_is_lazy_and_pandas_numeric_is_zero_copy(con):
    """from_arrow(RecordBatchReader) 는 fetch 때 필요한 만큼만 당긴다. pandas 숫자 열은 numpy 버퍼를 그대로 읽어 50M 행 합계가 수 ms."""
    pulled: list[int] = []
    def gen():
        for k in range(10):
            pulled.append(k)
            yield pa.record_batch({"x": pa.array(range(k * 1000, (k + 1) * 1000))})
    rel = con.from_arrow(pa.RecordBatchReader.from_batches(pa.schema({"x": pa.int64()}), gen()))
    assert pulled == []
    assert rel.limit(5).fetchall() == [(0,), (1,), (2,), (3,), (4,)]
    assert pulled == [0]                                              # 배치 하나만

    big = pd.DataFrame({"a": np.arange(50_000_000)})
    tbl = pa.table({"a": np.arange(50_000_000)})
    with pytest.raises(duckdb.CatalogException, match="Table with name big does not exist"):
        elapsed(lambda: con.sql("select sum(a) from big").fetchall())      # 람다 안의 closure 변수는 replacement scan 이 못 본다
    rel_pd, rel_pa = con.sql("select sum(a) from big"), con.sql("select sum(a) from tbl")
    assert elapsed(lambda: rel_pd.fetchall(), 3) < 0.1
    assert elapsed(lambda: rel_pa.fetchall(), 3) < 0.1


def test_arrow_out_is_a_reader_and_blocks_connection_until_drained(con):
    """2.0: rel.arrow() 는 Table 이 아니라 RecordBatchReader(스트리밍). 다 읽기 전엔 같은 연결로 다른 쿼리를 못 한다."""
    con.execute("create table t as select range i from range(10000)")
    rdr = con.sql("select i from t").arrow()
    assert isinstance(rdr, pa.RecordBatchReader)
    with pytest.raises(duckdb.ResourceInUseException, match="open result; drain or destroy it"):
        con.sql("select 1").fetchall()
    assert rdr.read_all().num_rows == 10000
    assert con.sql("select 1").fetchall() == [(1,)]
    assert isinstance(con.sql("select i from t").to_arrow_table(), pa.Table)
    assert pa.table(con.sql("select i from t")).num_rows == 10000       # __arrow_c_stream__ 프로토콜


def test_output_conversion_costs(con):
    """50M 정수 열을 꺼낼 때: Arrow/polars 는 수십 ms(버퍼 전달), numpy 는 ~0.5 s, pandas DataFrame 은 1 s 넘게 (블록 구성 복사)."""
    tbl = pa.table({"a": np.arange(50_000_000)})
    rel = con.sql("select a from tbl")
    t_arrow = elapsed(lambda: rel.to_arrow_table(), repeat=3)
    t_pl = elapsed(lambda: rel.pl(), repeat=3)
    t_np = elapsed(lambda: rel.fetchnumpy(), repeat=3)
    t_df = elapsed(lambda: rel.df(), repeat=3)
    assert t_arrow < 0.3 and t_pl < 0.3
    assert t_df > 1.5 * t_arrow and t_np > t_arrow, (t_arrow, t_pl, t_np, t_df)      # 머신 부하에 따라 흔들리므로 비율은 느슨하게
    assert isinstance(rel.pl(), pl.DataFrame) and isinstance(rel.fetchnumpy()["a"], np.ndarray)
    out = con.sql("select 1 as a, 'x' as s").df()
    assert str(out.dtypes["s"]) == "str"                              # pandas 3: 문자열은 str dtype (object 아님)


def test_arrow_type_mapping(con):
    schema = con.sql("select now()::timestamp ts, 'x' s, [1, 2] l, {'a': 1} st, 1.5::decimal(10, 2) d, '2020-01-01'::date dt, 1 i").to_arrow_table().schema
    assert schema.field("ts").type == pa.timestamp("us")
    assert schema.field("s").type == pa.string()                      # large_string 아님 (arrow_large_buffer_size=false)
    assert schema.field("l").type == pa.list_(pa.int32())
    assert schema.field("st").type == pa.struct({"a": pa.int32()})
    assert schema.field("d").type == pa.decimal128(10, 2)
    assert schema.field("dt").type == pa.date32() and schema.field("i").type == pa.int32()


def test_relational_api_is_lazy_sql(con):
    """relation 체이닝은 SQL 문자열을 조립한다(sql_query). 실행은 fetch 때. Expression 객체로도 쓴다. sql(query, params=) 로 바인딩."""
    con.execute("create table t as select range as i, range % 3 as k from range(100)")
    rel = con.table("t").filter("i > 10").aggregate("k, count(*) as n", "k").order("k")
    assert 'WHERE (i > 10' in rel.sql_query() and "GROUP BY k" in rel.sql_query() and "ORDER BY k" in rel.sql_query()
    assert (rel.columns, [str(t) for t in rel.types]) == (["k", "n"], ["BIGINT", "BIGINT"])
    assert rel.fetchall() == [(0, 30), (1, 29), (2, 30)]
    con.execute("insert into t values (1000, 0)")
    assert rel.fetchall()[0] == (0, 31)                                # 다시 실행된다
    assert con.table("t").select(ColumnExpression("i") * 2, ConstantExpression(1).alias("one")).limit(2).fetchall() == [(0, 1), (2, 1)]
    assert con.sql("select count(*) from t where i < $n", params={"n": 5}).fetchall() == [(5,)]
    rel.create("agg_t")                                                # 결과를 테이블로
    assert one(con, "select count(*) from agg_t") == 3


def test_cursor_mvcc_and_write_conflict(con):
    """cursor() 는 같은 DB 의 다른 연결(별도 트랜잭션). 커밋 전 변경은 안 보이고, 같은 행을 둘이 고치면 두 번째가 Conflict on update."""
    con.execute("create table t as select range as i, 0 as k from range(10)")
    cur = con.cursor()
    con.execute("begin")
    con.execute("insert into t values (999, 9)")
    assert one(con, "select count(*) from t where i = 999") == 1
    assert one(cur, "select count(*) from t where i = 999") == 0
    con.execute("rollback")

    con.execute("begin"); cur.execute("begin")
    con.execute("update t set k = 7 where i = 1")
    with pytest.raises(duckdb.TransactionException, match="Conflict on update"):
        cur.execute("update t set k = 8 where i = 1")
    con.execute("commit")
    cur.execute("rollback")
    assert one(cur, "select k from t where i = 1") == 7
    assert one(con, "select * from duckdb_connection_count()") >= 2


def test_file_lock_between_processes(tmp_path: Path):
    """파일 DB: 쓰기로 연 프로세스가 있으면 다른 프로세스는 read_only 로도 못 연다. read_only 끼리는 여럿이 열 수 있고 그때 writer 는 거부된다."""
    p = tmp_path / "m.duckdb"
    def other(read_only: bool) -> str:
        code = textwrap.dedent(f"""
            import duckdb
            try:
                c = duckdb.connect({str(p)!r}, read_only={read_only}); print("ok", c.sql("select * from x").fetchall())
            except Exception as e:
                print(type(e).__name__, str(e)[:60])
        """)
        return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True).stdout.strip()

    w = duckdb.connect(str(p)); w.execute("create table x as select 1 as a")
    assert other(True).startswith('IOException IO Error: Could not set lock on file')
    assert other(False).startswith("IOException")
    w.close()
    r = duckdb.connect(str(p), read_only=True)
    assert other(True) == "ok [(1,)]"
    assert other(False).startswith("IOException")
    with pytest.raises(duckdb.InvalidInputException, match='Cannot execute statement of type "CREATE"'):
        r.execute("create table y as select 1")
    r.close()
    with pytest.raises(duckdb.ConnectionException, match="already been closed"):
        r.sql("select 1")
    with duckdb.connect(str(p)) as c:
        assert one(c, "select a from x") == 1
