"""notes/12-other-engines.md 의 증거. 같은 디렉터리를 delta-rs, polars, DuckDB, pandas 가 각자 읽고, polars 가 쓴 것을 delta-rs 가 읽는다."""
import duckdb
import polars as pl
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from conftest import read

DV_TABLE = "tests/fixtures/table-with-dv-small"


@pytest.fixture
def table(tmp_path):
    t = tmp_path / "t"
    write_deltalake(t, pa.table({"id": [1, 2, 3], "city": ["seoul", "busan", "seoul"], "ts": pa.array([1, 2, 3], pa.timestamp("us"))}),
                    partition_by=["city"])
    write_deltalake(t, pa.table({"id": [9], "city": ["jeju"], "ts": pa.array([9], pa.timestamp("us"))}), mode="append")
    return t


@pytest.fixture(scope="module")
def duck():
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")                                 # DuckDB 의 delta 확장 (delta-kernel-rs 기반)
    return con


def test_polars_reads_the_same_table_lazily_with_partition_pruning(table):
    lf = pl.scan_delta(str(table))
    assert dict(lf.collect_schema()) == {"id": pl.Int64, "city": pl.String, "ts": pl.Datetime("us")}   # 파티션 열도 보통 열처럼
    assert lf.sort("id").select("id").collect().to_series().to_list() == [1, 2, 3, 9]
    assert lf.filter(pl.col("city") == "seoul").select("id").collect().to_series().to_list() == [1, 3]
    assert pl.read_delta(str(table), version=0).height == 3                   # 타임 트래블도 된다


def test_duckdb_reads_it_with_sql(table, duck):
    assert duck.execute(f"select id, city from delta_scan('{table}') order by id").fetchall() == [(1, "seoul"), (2, "busan"), (3, "seoul"), (9, "jeju")]
    types = {n: t for n, t, *_ in duck.execute(f"describe select * from delta_scan('{table}')").fetchall()}
    assert types == {"id": "BIGINT", "city": "VARCHAR", "ts": "TIMESTAMP"}


def test_pandas_via_delta_rs(table):
    df = DeltaTable(table).to_pandas().sort_values("id")
    assert df["id"].to_list() == [1, 2, 3, 9] and str(df["ts"].dtype) == "datetime64[us]"


def test_polars_writes_a_table_that_delta_rs_reads(table):
    pl.DataFrame({"id": [10], "city": ["seoul"]}).with_columns(pl.lit(None).cast(pl.Datetime("us")).alias("ts")) \
        .write_delta(str(table), mode="append")
    dt = DeltaTable(table)
    assert dt.version() == 2 and dt.count() == 5
    assert next(iter(dt.history()))["clientVersion"] == "delta-rs.py-1.7.0"   # polars 는 안에서 delta-rs 를 쓴다
    assert read(table).filter(pa.compute.field("id") == 10).column("city").to_pylist() == ["seoul"]


def test_every_engine_honours_deletion_vectors(duck):
    assert pl.read_delta(DV_TABLE).height == 8                                 # 07장: parquet 은 10행
    assert duck.execute(f"select count(*) from delta_scan('{DV_TABLE}')").fetchall() == [(8,)]
    assert DeltaTable(DV_TABLE).count() == 8


def test_string_types_differ_per_engine_but_values_agree(table, duck):
    assert DeltaTable(table).to_pyarrow_table(engine="datafusion").schema.field("city").type == pa.string_view()
    assert pl.scan_delta(str(table)).collect_schema()["city"] == pl.String
    assert duck.execute(f"select typeof(city) from delta_scan('{table}') limit 1").fetchone() == ("VARCHAR",)
    assert sorted(pl.read_delta(str(table))["city"].to_list()) == sorted(read(table).column("city").to_pylist())
