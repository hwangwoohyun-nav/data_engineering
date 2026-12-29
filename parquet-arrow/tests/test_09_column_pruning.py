"""notes/09-column-pruning.md 의 증거: 열을 고르면 정확히 어느 바이트 범위를 읽는가."""
import io

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pcsv
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

from conftest import ReadTracker, elapsed, pfile, read, tracked, write
from parquet_bytes import footer

N = 100_000


@pytest.fixture(scope="module")
def wide() -> pa.Table:
    rng = np.random.default_rng(0)
    return pa.table({f"c{i:03d}": rng.integers(0, 1 << 40, N) for i in range(100)})


@pytest.fixture(scope="module")
def data(wide) -> bytes:
    return write(wide, compression="none", use_dictionary=False, row_group_size=50_000)


def chunks(data: bytes, col: str) -> list[tuple[int, int]]:
    out = []
    for rg in footer(data).meta["row_groups"]:
        for c in rg["columns"]:
            if c["meta_data"]["path_in_schema"] == [col]:
                s = c["meta_data"].get("dictionary_page_offset", c["meta_data"]["data_page_offset"])
                out.append((s, s + c["meta_data"]["total_compressed_size"]))
    return out


def test_one_of_100_columns_reads_its_chunks_and_the_footer(data):
    src, tr = tracked(data)
    r = pq.read_table(src, columns=["c050"])
    assert r.column_names == ["c050"] and len(data) > 80_000_000
    assert tr.ranges() == sorted([(len(data) - 65536, len(data))] + chunks(data, "c050"))   # footer prefetch + row group 2 개의 chunk, 정확히 그 범위
    assert tr.bytes_read < len(data) / 90


def test_pre_buffer_coalesces_adjacent_chunks(data):
    src, tr = tracked(data)
    pq.read_table(src, columns=["c050", "c051"])
    assert len(tr.reads) == 3                                       # footer + row group 마다 (c050+c051 이 이어져 있어 1 번)
    src, tr = tracked(data)
    pq.read_table(src, columns=["c000", "c099"])
    assert len(tr.reads) == 4                                       # 떨어져 있으면 chunk 마다… 단 rg0 의 c099 와 rg1 의 c000 은 이어져 있어 하나로 합친다
    assert sorted(n for _, n in tr.reads) == [65536, 400240, 400240, 800480]   # 순서는 I/O 스레드가 병렬로 내므로 비결정
    src, tr = tracked(data)
    pq.read_table(src, columns=["c050", "c051"], pre_buffer=False)
    assert len(tr.reads) == 5                                       # pre_buffer 를 끄면 인접해도 chunk 마다 읽는다
    src, tr = tracked(data)
    pq.read_table(src)
    assert tr.bytes_read >= len(data) and len(tr.reads) <= 10       # 전체도 row group 단위 큰 읽기 몇 번


def test_requested_order_duplicates_and_missing(data):
    assert read(data, columns=["c099", "c000"]).column_names == ["c099", "c000"]
    assert read(data, columns=["c001", "c001"]).column_names == ["c001", "c001"]
    with pytest.raises(pa.ArrowInvalid, match="No match for FieldRef.Name\\(nope\\)"):
        read(data, columns=["nope"])


def test_footer_grows_with_columns_times_row_groups():
    sizes = {}
    for ncol, nrg in ((100, 2), (1000, 2), (1000, 20)):
        t = pa.table({f"c{i:04d}": np.zeros(nrg * 1000, dtype=np.int64) for i in range(ncol)})
        d = write(t, compression="none", use_dictionary=False, row_group_size=1000)
        sizes[(ncol, nrg)] = pfile(d).metadata.serialized_size
        last = d
    assert 9 < sizes[(1000, 2)] / sizes[(100, 2)] < 11                 # 열 10 배 → footer 10 배
    assert 7 < sizes[(1000, 20)] / sizes[(1000, 2)] < 10               # row group 10 배 → footer ≈ 7~10 배
    assert sizes[(1000, 20)] > 2_000_000                                # 2 MB footer: 열 하나만 읽어도 이걸 먼저 읽는다
    src, tr = tracked(last)
    pq.read_metadata(src)
    assert [n for _, n in tr.reads] == [65536, sizes[(1000, 20)]]      # 64 KiB prefetch 에 안 들어가면 footer 길이만큼 한 번 더


@pytest.fixture(scope="module")
def nested_data() -> bytes:
    t = pa.table({
        "s": pa.array([{"a": i, "b": "x" * 50, "c": float(i)} for i in range(N)]),
        "l": pa.array([[i, i + 1] for i in range(N)]),
        "x": np.arange(N),
    })
    return write(t, compression="none", use_dictionary=False)


def leaf_chunk(data: bytes, path: list[str]) -> tuple[int, int]:
    for c in footer(data).meta["row_groups"][0]["columns"]:
        if c["meta_data"]["path_in_schema"] == path:
            s = c["meta_data"]["data_page_offset"]
            return s, s + c["meta_data"]["total_compressed_size"]
    raise KeyError(path)


def test_nested_leaves_are_separate_chunks(nested_data):
    paths = [c["meta_data"]["path_in_schema"] for c in footer(nested_data).meta["row_groups"][0]["columns"]]
    assert paths == [["s", "a"], ["s", "b"], ["s", "c"], ["l", "list", "element"], ["x"]]   # struct 필드마다, list 는 element 하나
    assert leaf_chunk(nested_data, ["s", "b"])[1] - leaf_chunk(nested_data, ["s", "b"])[0] > 5_000_000


def test_read_table_with_dotted_path_reads_the_whole_struct(nested_data):
    src, tr = tracked(nested_data)
    r = pq.read_table(src, columns=["s.a"])
    assert r.column_names == ["a"] and r["a"][5].as_py() == 5         # 결과는 평탄화된 leaf
    a, b = leaf_chunk(nested_data, ["s", "a"]), leaf_chunk(nested_data, ["s", "b"])
    assert tr.touched(*a) and tr.touched(*b)                            # 예측과 달리 struct 전체(s.b 5 MB 포함) 를 읽고 나서 잘라낸다
    assert tr.bytes_read > 7_000_000
    src, tr = tracked(nested_data)
    pq.read_table(src, columns=["x"])
    assert tr.bytes_read < 900_000 and not tr.touched(*b)


def test_parquet_file_reader_prunes_nested_leaves(nested_data):
    src, tr = tracked(nested_data)
    r = pq.ParquetFile(src).read(columns=["s.a"])
    assert r.schema.field("s").type == pa.struct([("a", pa.int64())])   # 구조를 유지한 채 leaf 만
    a, b = leaf_chunk(nested_data, ["s", "a"]), leaf_chunk(nested_data, ["s", "b"])
    assert tr.touched(*a) and not tr.touched(*b)                        # 옛 reader(ParquetFile) 는 leaf chunk 만 읽는다
    assert tr.bytes_read < 900_000


def test_dataset_projection_expression_also_reads_whole_struct(nested_data, tmp_path):
    p = tmp_path / "n.parquet"
    p.write_bytes(nested_data)
    r = ds.dataset(p).to_table(columns={"sa": pc.field("s", "a")})
    assert r.column_names == ["sa"] and r.num_rows == N
    # read_table(columns=["s.a"]) 는 내부적으로 이 dataset 투영이다 → 같은 결과
    assert pq.read_table(io.BytesIO(nested_data), columns=["s.a"]).equals(r.rename_columns(["a"]))


def test_row_format_must_read_everything(wide):
    small = wide.slice(0, 20000)
    buf = io.BytesIO()
    pcsv.write_csv(small, buf)
    csv = buf.getvalue()
    tr = ReadTracker(csv)
    pcsv.read_csv(pa.PythonFile(tr), convert_options=pcsv.ConvertOptions(include_columns=["c050"]))
    assert tr.bytes_read == len(csv)                                    # 행 저장: 열 하나를 뽑아도 바이트 전부를 훑는다
    pq_bytes = write(small, compression="none", use_dictionary=False)
    src, tr2 = tracked(pq_bytes)
    pq.read_table(src, columns=["c050"])
    assert tr2.bytes_read < len(pq_bytes) / 50


def test_fewer_columns_is_proportionally_faster(data):
    one = elapsed(lambda: read(data, columns=["c050"]), 3)
    everything = elapsed(lambda: read(data), 3)
    assert everything > one * 3
