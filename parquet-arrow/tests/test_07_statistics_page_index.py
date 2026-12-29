"""notes/07-statistics-page-index.md 의 증거: column chunk 통계와 page index 가 어디에 어떻게 저장되는가."""
import datetime as dt

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from conftest import pfile, read, tracked, write
from parquet_bytes import column_index, footer, offset_index, pages


def chunk(data: bytes, col: str, rg: int = 0) -> dict:
    for c in footer(data).meta["row_groups"][rg]["columns"]:
        if c["meta_data"]["path_in_schema"] == [col]:
            return c
    raise KeyError(col)


@pytest.fixture(scope="module")
def t() -> pa.Table:
    n = 100_000
    rng = np.random.default_rng(0)
    return pa.table({
        "rnd": rng.integers(0, 1_000_000, n),
        "sorted": np.sort(rng.integers(0, 1_000_000, n)),
        "s": [f"{x:06d}" for x in rng.integers(0, 1_000_000, n)],
        "long": ["x" * 1000 + f"{i:05d}" for i in range(n)],
        "dbl": np.where(rng.random(n) < 0.1, np.nan, rng.random(n)),
        "ts": pa.array([dt.datetime(2020, 1, 1) + dt.timedelta(seconds=int(x)) for x in rng.integers(0, 10**7, n)], pa.timestamp("ms")),
        "nulls": pa.array([None] * n, pa.int64()),
        "withnull": pa.array([None if i % 3 == 0 else i for i in range(n)], pa.int64()),
    })


@pytest.fixture(scope="module")
def data(t) -> bytes:
    return write(t, row_group_size=25_000, write_page_index=True)


def test_chunk_statistics_live_in_the_footer(t, data):
    src, tr = tracked(data)
    meta = pq.read_metadata(src)
    assert tr.bytes_read == 64 * 1024 and len(data) > 9_000_000             # footer 한 번 (64 KiB prefetch) 으로 모든 통계를 읽는다
    s = meta.row_group(0).column(0).statistics
    assert s.has_min_max and s.null_count == 0 and s.num_values == 25_000
    assert s.has_distinct_count is False and s.distinct_count is None       # distinct_count 는 pyarrow 가 쓰지 않는다
    raw = chunk(data, "rnd")["meta_data"]["statistics"]
    assert set(raw) == {"min", "max", "min_value", "max_value", "null_count", "is_min_value_exact", "is_max_value_exact"}
    assert int.from_bytes(raw["min_value"], "little") == s.min and raw["is_min_value_exact"] is True


def test_statistics_value_types_and_raw_bytes(data):
    m = pfile(data).metadata.row_group(0)
    by = {m.column(i).path_in_schema: m.column(i) for i in range(m.num_columns)}
    ts = by["ts"].statistics
    assert isinstance(ts.min, dt.datetime) and ts.min_raw == int(ts.min.replace(tzinfo=dt.timezone.utc).timestamp() * 1000)   # 논리 타입으로 해석, raw 는 int64 ms
    assert isinstance(by["s"].statistics.min, str) and isinstance(by["dbl"].statistics.min, float)
    # 문자열(BYTE_ARRAY) 은 새 min_value/max_value 만, 숫자는 옛 min/max 도 같이 쓴다 (옛 필드는 부호 순서가 모호했다)
    assert set(chunk(data, "s")["meta_data"]["statistics"]) == {"min_value", "max_value", "null_count", "is_min_value_exact", "is_max_value_exact"}
    assert {"min", "max"} <= set(chunk(data, "dbl")["meta_data"]["statistics"])


def test_long_strings_are_stored_in_full(data):
    s = pfile(data).metadata.row_group(0).column(3).statistics
    assert len(s.min) == 1005 and s.min.endswith("00000") and s.max.endswith("24999")
    ci = column_index(data, chunk(data, "long"))
    assert all(len(v) == 1005 for v in ci["min_values"])                    # page index 의 min/max 도 자르지 않는다


def test_nulls_and_nan(t, data):
    m = pfile(data).metadata.row_group(0)
    by = {m.column(i).path_in_schema: m.column(i) for i in range(m.num_columns)}
    nulls = by["nulls"].statistics
    assert nulls.has_min_max is False and nulls.null_count == 25_000 and nulls.num_values == 0
    assert chunk(data, "nulls")["meta_data"]["statistics"] == {"null_count": 25_000}
    wn = by["withnull"].statistics
    assert wn.null_count == 8334 and wn.num_values == 16_666                # Statistics.num_values 는 non-null 수
    assert by["withnull"].num_values == 25_000                               # ColumnMetaData.num_values 는 null 포함
    assert not np.isnan(by["dbl"].statistics.min) and not np.isnan(by["dbl"].statistics.max)   # NaN 은 min/max 에서 무시
    all_nan = write(pa.table({"x": [float("nan")] * 3, "z": [-0.0, 0.0, None]}))
    st = pfile(all_nan).metadata.row_group(0)
    assert st.column(0).statistics.has_min_max is False and st.column(0).statistics.null_count == 0
    assert (st.column(1).statistics.min, st.column(1).statistics.max) == (-0.0, 0.0) and str(st.column(1).statistics.min) == "-0.0"


def test_sorting_narrows_row_group_ranges(data):
    m = pfile(data).metadata
    sorted_ranges = [(m.row_group(i).column(1).statistics.min, m.row_group(i).column(1).statistics.max) for i in range(4)]
    rnd_ranges = [(m.row_group(i).column(0).statistics.min, m.row_group(i).column(0).statistics.max) for i in range(4)]
    assert all(sorted_ranges[i][1] < sorted_ranges[i + 1][0] for i in range(3))      # 정렬: row group 범위가 서로 겹치지 않는다
    assert all(lo < 100 and hi > 999_900 for lo, hi in rnd_ranges)                   # 랜덤: 모든 row group 이 전 범위 (프루닝 불가)


def test_write_statistics_false_or_column_list(t):
    off = write(t.select(["rnd", "s"]), write_statistics=False)
    assert "statistics" not in chunk(off, "rnd")["meta_data"] and not pfile(off).metadata.row_group(0).column(0).is_stats_set
    some = pfile(write(t.select(["rnd", "s"]), write_statistics=["s"])).metadata.row_group(0)
    assert (some.column(0).is_stats_set, some.column(1).is_stats_set) == (False, True)


def test_page_index_is_between_row_groups_and_footer(t, data):
    f = footer(data)
    last = f.meta["row_groups"][-1]
    last_end = max(c["meta_data"].get("dictionary_page_offset", c["meta_data"]["data_page_offset"]) + c["meta_data"]["total_compressed_size"] for c in last["columns"])
    chunks = [c for rg in f.meta["row_groups"] for c in rg["columns"]]
    assert all(last_end <= c["column_index_offset"] < c["offset_index_offset"] < f.offset for c in chunks)   # [row groups][ColumnIndex 들][OffsetIndex 들][footer]
    assert min(c["column_index_offset"] for c in chunks) == last_end
    default = write(t.select(["sorted"]))
    assert "column_index_offset" not in chunk(default, "sorted") and not pfile(default).metadata.row_group(0).column(0).has_column_index


def test_column_index_contents(data):
    ci = column_index(data, chunk(data, "sorted"))
    assert ci["boundary_order"] == "ASCENDING" and ci["null_pages"] == [False, False] and ci["null_counts"] == [0, 0]
    mins = [int.from_bytes(v, "little") for v in ci["min_values"]]
    maxs = [int.from_bytes(v, "little") for v in ci["max_values"]]
    assert mins[0] <= maxs[0] < mins[1] <= maxs[1]                                                   # 페이지(20000 + 5000 행) 별 min/max
    assert ci["definition_level_histograms"] == [0, 20000, 0, 5000]                                  # 페이지마다 [level0 수, level1 수]
    assert column_index(data, chunk(data, "rnd"))["boundary_order"] == "UNORDERED"
    wn = column_index(data, chunk(data, "withnull"))
    assert wn["null_counts"] == [6667, 1667] and wn["null_pages"] == [False, False]
    nulls = column_index(data, chunk(data, "nulls"))
    assert nulls["null_pages"] == [True, True] and nulls["min_values"] == [b"", b""]


def test_offset_index_matches_walked_pages(data):
    c = chunk(data, "sorted")
    oi = offset_index(data, c)["page_locations"]
    ps = [p for p in pages(data, c["meta_data"]) if p.type != "DICTIONARY_PAGE"]
    assert [(l["offset"], l["compressed_page_size"], l["first_row_index"]) for l in oi] == \
        [(p.offset, p.header_size + p.compressed_size, i * 20000) for i, p in enumerate(ps)]      # 헤더 포함 크기, 첫 행 번호
    # page index 를 켜면 페이지 헤더 안의 통계는 빠진다 (중복이므로)
    assert ps[0].header["data_page_header_v2"].get("statistics") is None
    plain = write(pa.table({"x": [1, 2, 3]}))
    assert pages(plain, chunk(plain, "x")["meta_data"])[1].header["data_page_header_v2"]["statistics"]["null_count"] == 0


def test_statistics_off_still_writes_offset_index(t):
    data = write(t.select(["rnd"]), write_statistics=False, write_page_index=True)
    c = pfile(data).metadata.row_group(0).column(0)
    assert (c.has_column_index, c.has_offset_index) == (False, True)


def test_sorting_columns_is_metadata_only(t):
    data = write(t.select(["rnd"]), sorting_columns=[pq.SortingColumn(0)])
    assert pfile(data).metadata.row_group(0).sorting_columns == (pq.SortingColumn(0, descending=False, nulls_first=False),)
    assert footer(data).meta["row_groups"][0]["sorting_columns"] == [{"column_idx": 0, "descending": False, "nulls_first": False}]
    assert read(data)["rnd"].to_pylist()[:2] == t["rnd"].to_pylist()[:2]            # 정렬돼 있지 않아도 그대로 써 준다 (거짓 선언 가능)
    assert pq.SortingColumn.from_ordering(t.schema, [("rnd", "descending")]) == (pq.SortingColumn(0, descending=True),)
