"""notes/08-predicate-pushdown.md 의 증거: 필터가 어느 row group 을 건너뛰고 무엇을 읽는지 바이트로 본다."""
import io

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

import duckdb

from conftest import duckdb_data_read, tracked, write
from parquet_bytes import footer

N = 1_000_000
RG = 100_000


@pytest.fixture(scope="module")
def t() -> pa.Table:
    rng = np.random.default_rng(0)
    return pa.table({
        "sorted": np.sort(rng.integers(0, 10_000_000, N)),
        "rnd": rng.integers(0, 10_000_000, N),
        "cat": [f"c{x:03d}" for x in np.sort(rng.integers(0, 500, N))],   # 정렬된 저카디널리티 문자열
        "payload": rng.random(N),
    })


@pytest.fixture(scope="module")
def data(t) -> bytes:
    return write(t, row_group_size=RG, compression="none", use_dictionary=False, write_page_index=True)


@pytest.fixture(scope="module")
def path(data, tmp_path_factory):
    p = tmp_path_factory.mktemp("pp") / "t.parquet"
    p.write_bytes(data)
    return p


def chunk_bytes(data: bytes, col: str) -> int:
    for c in footer(data).meta["row_groups"][0]["columns"]:
        if c["meta_data"]["path_in_schema"] == [col]:
            return c["meta_data"]["total_compressed_size"]
    raise KeyError(col)


def rg_bytes(data: bytes) -> int:
    return footer(data).meta["row_groups"][0]["total_compressed_size"]


def read_with(data: bytes, **kw):
    src, tr = tracked(data)
    return pq.read_table(src, **kw), tr


def test_sorted_column_filter_reads_one_row_group(t, data):
    target = t["sorted"][550_000].as_py()
    r, tr = read_with(data, filters=[("sorted", "=", target)])
    assert r.num_rows == 1
    assert rg_bytes(data) <= tr.bytes_read < rg_bytes(data) + 70_000     # row group 하나 (3.2 MB) + footer prefetch
    r, tr = read_with(data, filters=[("sorted", ">=", target), ("sorted", "<", target + 1000)])
    assert r.num_rows > 0 and tr.bytes_read < rg_bytes(data) + 70_000
    r, tr = read_with(data, filters=[("sorted", "=", -1)])
    assert r.num_rows == 0 and tr.bytes_read == 64 * 1024                 # 하나도 안 맞으면 footer 만


def test_random_column_filter_reads_everything_but_still_filters(t, data):
    r, tr = read_with(data, filters=[("rnd", "=", t["rnd"][5].as_py())])
    assert r.num_rows == 1                                                 # 결과는 정확하다: 읽은 뒤 잔여 필터를 적용
    assert tr.bytes_read >= len(data)                                      # 모든 row group 의 min/max 가 전 범위라 하나도 못 건너뛴다


def test_string_statistics_prune_too(data):
    r, tr = read_with(data, filters=[("cat", "=", "c250")])
    assert r.num_rows > 0 and tr.bytes_read < 2 * rg_bytes(data) + 70_000   # 'c250' 은 row group 경계에 걸쳐 2 개
    r, tr = read_with(data, filters=[("cat", "in", ["c001", "c499"])])
    assert tr.bytes_read < 2 * rg_bytes(data) + 70_000                      # in 도 양 끝 row group 2 개


def test_surviving_row_group_is_read_whole_for_all_requested_columns(t, data):
    target = t["sorted"][550_000].as_py()
    _, tr = read_with(data, filters=[("sorted", "=", target)])
    rg5 = footer(data).meta["row_groups"][5]
    for c in rg5["columns"]:                                               # 필터 열이든 아니든 chunk 전체 (late materialization 없음)
        m = c["meta_data"]
        s = m["data_page_offset"]
        assert tr.touched(s, s + m["total_compressed_size"])
    _, tr = read_with(data, columns=["payload"], filters=[("sorted", "=", target)])
    assert 2 * chunk_bytes(data, "payload") <= tr.bytes_read < 2 * chunk_bytes(data, "payload") + 70_000   # 필터 열 + 요청 열 두 chunk


def test_page_index_does_not_prune_pages_in_pyarrow(t, data):
    target = t["sorted"][550_000].as_py()
    _, tr = read_with(data, columns=["sorted"], filters=[("sorted", "=", target)])
    assert tr.bytes_read >= chunk_bytes(data, "sorted")                    # ColumnIndex 가 있어도 chunk 전체 (페이지 5 개 중 1 개만 필요한데도)
    without = write(t, row_group_size=RG, compression="none", use_dictionary=False)
    _, tr2 = read_with(without, columns=["sorted"], filters=[("sorted", "=", target)])
    assert abs(tr.bytes_read - tr2.bytes_read) < 1000


def test_no_statistics_means_no_pruning(t):
    nostat = write(t, row_group_size=RG, compression="none", use_dictionary=False, write_statistics=False)
    r, tr = read_with(nostat, filters=[("sorted", "=", t["sorted"][550_000].as_py())])
    assert r.num_rows == 1 and tr.bytes_read >= len(nostat)


def test_fragment_api_shows_which_row_groups_survive(t, path):
    dset = ds.dataset(path, format="parquet")
    frag = next(iter(dset.get_fragments()))
    assert frag.num_row_groups == 10
    st = frag.row_groups[0].statistics
    assert set(st) == {"sorted", "rnd", "cat", "payload"} and st["cat"] == {"min": "c000", "max": "c050"}
    target = t["sorted"][550_000].as_py()
    assert [f.row_groups[0].id for f in frag.split_by_row_group(filter=pc.field("sorted") == target)] == [5]
    assert frag.split_by_row_group(filter=pc.field("rnd") == 5) == [] or len(frag.split_by_row_group(filter=pc.field("rnd") == 5)) == 10
    assert dset.count_rows(filter=pc.field("sorted") < target) == 550_000   # count 도 통계 + 잔여 평가로


def test_filter_expression_forms(data):
    assert str(pq.filters_to_expression([("a", "=", 1), ("b", ">", 2)])) == "((a == 1) and (b > 2))"            # 안쪽 AND
    assert str(pq.filters_to_expression([[("a", "=", 1)], [("b", "=", 2)]])) == "((a == 1) or (b == 2))"        # 바깥 OR (DNF)
    with pytest.raises(pa.ArrowInvalid, match="No match for FieldRef.Name\\(nope\\)"):
        pq.read_table(io.BytesIO(data), filters=[("nope", "=", 1)])
    assert not hasattr(pq.ParquetFile, "filters")                           # ParquetFile 엔 필터가 없다 (read_row_groups 로 직접 고른다)


def test_duckdb_prunes_pages_with_the_page_index(t, path, data):
    con = duckdb.connect()
    target = t["sorted"][550_000].as_py()
    with_index, plan = duckdb_data_read(con, f"select count(*) from read_parquet('{path}') where sorted = {target}")
    assert "Row Groups Scanned: 1 / 10" in plan
    assert with_index < chunk_bytes(data, "sorted") / 2                    # 페이지 하나(160 KB) + footer: ColumnIndex 로 페이지까지 건너뛴다

    nopi = path.with_name("nopi.parquet")
    nopi.write_bytes(write(t, row_group_size=RG, compression="none", use_dictionary=False))
    without, _ = duckdb_data_read(con, f"select count(*) from read_parquet('{nopi}') where sorted = {target}")
    assert without > chunk_bytes(data, "sorted")                            # page index 가 없으면 chunk 전체

    rnd, plan = duckdb_data_read(con, f"select count(*) from read_parquet('{path}') where rnd = {t['rnd'][5].as_py()}")
    assert "Row Groups Scanned: 10 / 10" in plan
    assert rnd >= 10 * chunk_bytes(data, "rnd") * 0.95                      # 랜덤 열은 DuckDB 도 전부 (단, 필요한 열만 8 MB)
