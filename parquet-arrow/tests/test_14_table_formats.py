"""notes/14-table-formats.md 의 증거: Iceberg/Delta/Spark/DuckDB/polars 가 만든 parquet 파일 바닥엔 무엇이 다르고 같은가."""
import glob
import json
import os
import shutil

import duckdb
import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from conftest import pfile
from parquet_bytes import footer, pages

N = 1000


@pytest.fixture(scope="module")
def t() -> pa.Table:
    return pa.table({"id": pa.array(range(N), pa.int64()), "cat": [f"c{i % 5}" for i in range(N)],
                     "v": np.arange(N) / 7.0, "s": pa.array([{"a": i} for i in range(N)])})


@pytest.fixture(scope="module")
def t2() -> pa.Table:
    return pa.table({"id": pa.array(range(N, 2 * N), pa.int64()), "cat": ["x"] * N, "v": [0.0] * N, "s": pa.array([{"a": 0}] * N)})


def field_ids(path) -> list[tuple[str, int | None]]:
    return [(e["name"], e.get("field_id")) for e in footer(open(path, "rb").read()).meta["schema"]]


def test_iceberg_assigns_field_ids_and_keeps_stats_in_manifests(t, t2, tmp_path):
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.expressions import GreaterThanOrEqual
    wh = tmp_path / "iceberg"
    wh.mkdir()
    cat = SqlCatalog("local", uri=f"sqlite:///{wh}/catalog.db", warehouse=f"file://{wh}")
    cat.create_namespace("db")
    tbl = cat.create_table("db.t", schema=t.schema)
    tbl.append(t)
    (f,) = glob.glob(f"{wh}/db/t/data/*.parquet")
    assert field_ids(f) == [("schema", None), ("id", 1), ("cat", 2), ("v", 3), ("s", 4), ("a", 5)]   # 열 이름이 아니라 field_id 가 정체성
    m = pq.read_metadata(f)
    assert m.created_by.startswith("parquet-cpp-arrow version 27") and m.row_group(0).column(0).compression == "ZSTD"   # pyiceberg 는 pyarrow 로 쓴다 (zstd 기본)
    assert m.row_group(0).column(0).statistics.has_min_max
    (task,) = tbl.scan().plan_files()
    df = task.file
    assert df.record_count == N and df.lower_bounds[1] == (0).to_bytes(8, "little") and df.upper_bounds[1] == (N - 1).to_bytes(8, "little")   # manifest 에 field_id 키로 min/max
    assert df.lower_bounds[2] == b"c0" and df.upper_bounds[2] == b"c4" and df.split_offsets == [4]            # row group 시작 offset 도
    tbl.append(t2)
    assert len(list(tbl.scan().plan_files())) == 2
    assert len(list(tbl.scan(row_filter=GreaterThanOrEqual("id", 1500)).plan_files())) == 1                  # 파일 footer 를 열지 않고 manifest 로 프루닝
    assert tbl.scan(row_filter=GreaterThanOrEqual("id", 1500)).to_arrow().num_rows == 500


def test_iceberg_schema_evolution_by_field_id(t, tmp_path):
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.types import IntegerType, StringType
    wh = tmp_path / "iceberg"
    wh.mkdir()
    cat = SqlCatalog("local", uri=f"sqlite:///{wh}/catalog.db", warehouse=f"file://{wh}")
    cat.create_namespace("db")
    tbl = cat.create_table("db.t", schema=t.schema)
    tbl.append(t)
    with tbl.update_schema() as u:
        u.rename_column("v", "value")
    assert [(f.name, f.field_id) for f in tbl.schema().fields] == [("id", 1), ("cat", 2), ("value", 3), ("s", 4)]
    assert tbl.scan(selected_fields=("value",)).to_arrow()["value"][7].as_py() == 1.0       # 파일엔 여전히 'v' 지만 id 3 으로 찾는다 (파일 재작성 없음)
    with tbl.update_schema() as u:
        u.add_column("w", IntegerType())
    assert tbl.scan().to_arrow()["w"].null_count == N                                       # 새 열은 옛 파일에서 null
    with tbl.update_schema() as u:
        u.delete_column("cat")
    with tbl.update_schema() as u:
        u.add_column("cat", StringType())
    assert [(f.name, f.field_id) for f in tbl.schema().fields] == [("id", 1), ("value", 3), ("s", 4), ("w", 6), ("cat", 7)]
    assert tbl.scan().to_arrow()["cat"].null_count == N                                     # 같은 이름으로 다시 만들어도 id 7 ≠ 2: 옛 'cat' 데이터는 안 보인다


def test_delta_keeps_stats_in_json_log_without_field_ids(t, t2, tmp_path):
    from deltalake import DeltaTable, write_deltalake
    path = str(tmp_path / "delta")
    write_deltalake(path, t)
    (f,) = glob.glob(f"{path}/*.parquet")
    assert os.listdir(f"{path}/_delta_log") == ["00000000000000000000.json"]
    assert os.path.basename(f).startswith("part-00000-") and f.endswith(".snappy.parquet")
    m = pq.read_metadata(f)
    assert m.created_by.startswith("delta-rs version") and m.row_group(0).column(0).compression == "SNAPPY"
    assert all(fid is None for _, fid in field_ids(f))                                      # Delta 는 이름 기반 (column mapping 을 켜기 전엔 field_id 없음)
    assert "column_index_offset" in footer(open(f, "rb").read()).meta["row_groups"][0]["columns"][0]   # page index 는 쓴다
    log = [json.loads(line) for line in open(f"{path}/_delta_log/00000000000000000000.json")]
    (add,) = [a["add"] for a in log if "add" in a]
    stats = json.loads(add["stats"])
    assert stats["numRecords"] == N and stats["minValues"]["id"] == 0 and stats["maxValues"]["id"] == N - 1
    assert stats["minValues"]["s"] == {"a": 0} and stats["nullCount"]["cat"] == 0            # 중첩 필드까지 JSON 으로 (footer 통계의 복제)
    (meta,) = [a["metaData"] for a in log if "metaData" in a]
    assert json.loads(meta["schemaString"])["fields"][0] == {"name": "id", "type": "long", "nullable": True, "metadata": {}}
    assert [a["protocol"] for a in log if "protocol" in a] == [{"minReaderVersion": 1, "minWriterVersion": 2}]
    write_deltalake(path, t2, mode="append")
    dt = DeltaTable(path)
    assert dt.version() == 1 and len(dt.file_uris()) == 2
    assert len(dt.file_uris([("id", ">=", 1500)])) == 1                                      # 로그의 stats 로 파일 프루닝
    assert dt.to_pyarrow_dataset().count_rows(filter=pc.field("id") >= 1500) == 500


def test_duckdb_and_polars_writers(t, tmp_path):
    d = str(tmp_path / "duck.parquet")
    duckdb.connect().execute(f"copy (select * from t) to '{d}'")
    m = pq.read_metadata(d)
    assert m.created_by.startswith("DuckDB version v2") and m.format_version == "1.0"
    assert (m.row_group(0).column(0).encodings, m.row_group(0).column(1).encodings) == (("PLAIN",), ("PLAIN_DICTIONARY",))   # 정수는 PLAIN, 문자열만 사전; 옛 enum 이름
    assert m.row_group(0).column(0).compression == "SNAPPY" and m.metadata is None          # ARROW:schema 없음
    fm = footer(open(d, "rb").read()).meta
    assert fm["schema"][0]["name"] == "duckdb_schema" and "column_index_offset" not in fm["row_groups"][0]["columns"][0]   # page index 없음 (옵션)
    assert pq.read_table(d).equals(t)
    p = str(tmp_path / "polars.parquet")
    pl.from_arrow(t).write_parquet(p)
    m = pq.read_metadata(p)
    assert m.created_by.startswith("Polars (python) version 2") and m.format_version == "1.0"
    assert m.row_group(0).column(0).compression == "ZSTD" and m.row_group(0).column(0).encodings == ("PLAIN", "RLE", "RLE_DICTIONARY")
    assert b"ARROW:schema" in m.metadata and "column_index_offset" in footer(open(p, "rb").read()).meta["row_groups"][0]["columns"][0]
    assert pq.read_table(p).schema.field("cat").type == pa.large_string() and not pq.read_table(p).equals(t)   # polars 는 large_string: 값은 같아도 스키마가 다르다
    assert pq.read_table(p).cast(t.schema).equals(t)


spark_available = shutil.which("java") is not None and pytest.importorskip is not None
try:
    import pyspark  # noqa: F401
except ImportError:
    spark_available = False


@pytest.mark.skipif(not spark_available, reason="uv sync --group spark + Java 17 필요")
def test_spark_parquet_mr_writer_and_interop(t, tmp_path):
    from pyspark.sql import SparkSession
    local = os.path.join(os.path.dirname(os.path.dirname(__file__)), ".spark")
    os.makedirs(local, exist_ok=True)
    spark = (SparkSession.builder.master("local[2]").config("spark.driver.memory", "1g").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC").config("spark.local.dir", local)
             .config("spark.driver.extraJavaOptions", "-Dlog4j2.level=error -Duser.timezone=UTC")
             .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC").getOrCreate())   # JVM tz 가 KST 면 naive ts 가 9 시간 밀려 저장된다
    spark.sparkContext.setLogLevel("ERROR")
    try:
        pdf = t.select(["id", "cat", "v"]).to_pandas()
        pdf["ts"] = __import__("pandas").to_datetime(["2024-01-01 00:00:00"] * N, utc=True)   # naive 면 pyspark 가 파이썬 로컬 tz(KST) 로 해석해 9 시간 밀린다
        out = str(tmp_path / "spark_out")
        spark.createDataFrame(pdf).coalesce(1).write.parquet(out)
        (f,) = glob.glob(f"{out}/*.parquet")
        assert os.path.basename(f).startswith("part-00000-") and f.endswith("-c000.snappy.parquet")
        assert {"_SUCCESS", ".part-00000-" + os.path.basename(f)[len("part-00000-"):] + ".crc"} <= set(os.listdir(out))   # _SUCCESS 와 .crc 는 12장 ignore_prefixes 덕에 무시된다
        m = pq.read_metadata(f)
        assert m.created_by.startswith("parquet-mr version 1.16") and m.format_version == "1.0"
        assert set(m.metadata) == {b"org.apache.spark.sql.parquet.row.metadata", b"org.apache.spark.version"}   # ARROW:schema 대신 Spark 스키마 JSON
        assert m.metadata[b"org.apache.spark.version"] == b"4.1.4"
        assert all(fid is None for _, fid in field_ids(f)) and footer(open(f, "rb").read()).meta["schema"][0]["name"] == "spark_schema"
        cols = {m.row_group(0).column(i).path_in_schema: m.row_group(0).column(i) for i in range(m.num_columns)}
        assert set(cols["id"].encodings) == {"BIT_PACKED", "RLE", "PLAIN"} and set(cols["cat"].encodings) == {"PLAIN_DICTIONARY", "BIT_PACKED", "RLE"}   # 순서 비결정
        assert cols["ts"].physical_type == "INT96" and not cols["ts"].statistics.has_min_max   # Spark 기본 INT96 timestamp: min/max 없음 (null_count 만)
        assert "column_index_offset" in footer(open(f, "rb").read()).meta["row_groups"][0]["columns"][0]   # parquet-mr 1.11+ 는 page index 를 쓴다
        assert [p.type for p in pages(open(f, "rb").read(), footer(open(f, "rb").read()).meta["row_groups"][0]["columns"][0]["meta_data"])] == ["DATA_PAGE"]   # v1 페이지
        r = pq.read_table(f)
        assert r.schema.field("ts").type == pa.timestamp("ns") and str(r["ts"][0]) == "2024-01-01 00:00:00"   # pyarrow 는 INT96 을 ns 로 읽는다
        # pyarrow 파일을 Spark 가 읽을 때
        pq.write_table(pa.table({"ts": pa.array([__import__("datetime").datetime(2024, 1, 1)], pa.timestamp("ns"))}), tmp_path / "ns.parquet")
        with pytest.raises(Exception, match="PARQUET_TYPE_ILLEGAL.*TIMESTAMP\\(NANOS"):
            spark.read.parquet(str(tmp_path / "ns.parquet")).collect()                     # ns 는 못 읽는다
        pq.write_table(pa.table({"ts": pa.array([__import__("datetime").datetime(2024, 1, 1)], pa.timestamp("ns")),
                                 "u8": pa.array([255], pa.uint8()), "u64": pa.array([2**64 - 1], pa.uint64())}),
                       tmp_path / "us.parquet", coerce_timestamps="us")
        rows = spark.read.parquet(str(tmp_path / "us.parquet"))
        assert dict(rows.dtypes) == {"ts": "timestamp_ntz", "u8": "smallint", "u64": "decimal(20,0)"}   # naive ts(isAdjustedToUTC=false) 는 TIMESTAMP_NTZ, unsigned 는 한 단계 넓은 타입
        pq.write_table(pa.table({"ts": pa.array([__import__("datetime").datetime(2024, 1, 1)], pa.timestamp("us", "UTC"))}), tmp_path / "utc.parquet")
        assert dict(spark.read.parquet(str(tmp_path / "utc.parquet")).dtypes) == {"ts": "timestamp"}   # tz 를 붙여야 Spark 의 TIMESTAMP(= LTZ)
        assert rows.collect()[0]["u64"] == 2**64 - 1
        for kw in ({}, {"use_compliant_nested_type": False}):
            pq.write_table(pa.table({"l": pa.array([[1, 2]])}), tmp_path / "l.parquet", **kw)
            assert spark.read.parquet(str(tmp_path / "l.parquet")).collect()[0]["l"] == [1, 2]   # element/item 둘 다 읽는다
        plan = spark.read.parquet(out).filter("id > 990")._jdf.queryExecution().executedPlan().toString()
        assert "PushedFilters: [IsNotNull(id), GreaterThan(id,990)]" in plan
        big = pa.table({"id": np.arange(2_000_000), "v": np.random.default_rng(0).random(2_000_000)})
        spark.createDataFrame(big.to_pandas()).coalesce(1).write.option("parquet.block.size", 4 * 1024 * 1024).parquet(str(tmp_path / "big"))
        (bf,) = glob.glob(f"{tmp_path}/big/*.parquet")
        bm = pq.read_metadata(bf)
        assert bm.num_row_groups == 6 and bm.row_group(0).num_rows == 347_096                 # 행 수가 아니라 바이트(block.size) 로 row group 을 자른다
        assert spark.read.parquet(str(tmp_path / "big")).filter("id = 5").count() == 1
    finally:
        spark.stop()
