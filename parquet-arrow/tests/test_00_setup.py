"""notes/00-setup.md 의 증거: 첫 parquet 파일을 쓰고 바이트로 해부한다."""
import io
import struct

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from conftest import pfile, read, rows, tracked, write
from parquet_bytes import MAGIC, footer, leaf_columns


def test_round_trip_and_arrow_types():
    t = rows(5, score=[1.5, 2.5, None, 4.5, 5.5])
    data = write(t)
    back = read(data)
    assert back.equals(t)
    # Arrow 타입이 그대로 돌아온다 (string 은 parquet 물리 타입 BYTE_ARRAY 지만 ARROW:schema 로 복원)
    assert back.schema.field("id").type == pa.int64()
    assert back.schema.field("name").type == pa.string()
    assert back.schema.field("score").type == pa.float64()
    assert back["score"].null_count == 1


def test_magic_bytes_and_footer_length():
    data = write(rows(100))
    assert data[:4] == MAGIC and data[-4:] == MAGIC
    footer_len = struct.unpack_from("<i", data, len(data) - 8)[0]
    meta = pfile(data).metadata
    # 끝에서 8 바이트 앞의 4 바이트 little-endian 이 footer(FileMetaData) 길이이고 pyarrow 의 serialized_size 와 같다
    assert footer_len == meta.serialized_size
    # footer 앞이 데이터, footer 는 [FileMetaData][len]["PAR1"]
    assert 4 + footer_len + 8 < len(data)


def test_footer_decoded_from_bytes_matches_pyarrow():
    t = rows(1000, score=[float(i) for i in range(1000)])
    data = write(t, row_group_size=400)
    meta = pfile(data).metadata
    f = footer(data)
    assert f.length == meta.serialized_size
    assert f.meta["num_rows"] == meta.num_rows == 1000
    assert len(f.meta["row_groups"]) == meta.num_row_groups == 3        # 400, 400, 200
    assert [rg["num_rows"] for rg in f.meta["row_groups"]] == [400, 400, 200]
    assert f.meta["created_by"].decode() == meta.created_by == "parquet-cpp-arrow version 27.0.0"
    assert leaf_columns(f.meta) == ["id", "name", "score"] == [meta.schema.column(i).name for i in range(3)]
    # 루트 schema 요소 뒤에 leaf 가 온다. 물리 타입은 INT64/BYTE_ARRAY/DOUBLE
    assert [el["type"] for el in f.meta["schema"][1:]] == ["INT64", "BYTE_ARRAY", "DOUBLE"]
    assert [meta.schema.column(i).physical_type for i in range(3)] == ["INT64", "BYTE_ARRAY", "DOUBLE"]
    # 포맷 버전 2 (version='2.6' 은 파일 버전이 아니라 논리 타입/인코딩 기능 수준)
    assert f.meta["version"] == 2
    assert meta.format_version == "2.6"
    # key_value_metadata 에 pyarrow 가 Arrow 스키마를 넣어 둔다
    assert [kv["key"] for kv in f.meta["key_value_metadata"]] == [b"ARROW:schema"]
    assert set(meta.metadata) == {b"ARROW:schema"}


def big_table(n: int = 200_000) -> pa.Table:
    import numpy as np

    rng = np.random.default_rng(0)
    return pa.table({f"c{i}": rng.integers(0, 1 << 40, n) for i in range(5)})


def test_reading_one_column_reads_a_fraction_of_the_file():
    data = write(big_table(), compression="none")
    f = footer(data)
    chunk_sizes = [c["meta_data"]["total_compressed_size"] for c in f.meta["row_groups"][0]["columns"]]
    assert all(s > 1_000_000 for s in chunk_sizes)      # 열 하나가 1 MB 이상이라 footer prefetch(64 KiB) 에 묻히지 않는다

    src, whole = tracked(data)
    pq.read_table(src)
    src, one = tracked(data)
    pq.read_table(src, columns=["c2"])

    assert whole.bytes_read >= len(data) * 0.99
    # 1 열 = 전체의 약 1/5 + footer
    assert one.bytes_read < len(data) * 0.25
    assert one.bytes_read >= chunk_sizes[2]
    # 읽은 범위가 c2 의 column chunk 와 footer 뿐이다
    c2 = f.meta["row_groups"][0]["columns"][2]["meta_data"]
    start = c2.get("dictionary_page_offset", c2["data_page_offset"])
    assert one.touched(start, start + c2["total_compressed_size"])
    c0 = f.meta["row_groups"][0]["columns"][0]["meta_data"]
    c0_start = c0.get("dictionary_page_offset", c0["data_page_offset"])
    assert not one.touched(c0_start + 70_000, c0_start + c0["total_compressed_size"] - 70_000)


def test_footer_is_read_first_from_the_end():
    data = write(big_table(), compression="none")
    src, tr = tracked(data)
    pq.ParquetFile(src).metadata
    first_offset, first_len = tr.reads[0]
    # 첫 read 가 파일 끝 64 KiB: footer 길이를 모르니 끝을 넉넉히 읽고 그 안에 footer 가 다 들어 있으면 끝
    assert first_len == 64 * 1024
    assert first_offset + first_len == len(data)
    assert len(tr.reads) == 1


def test_empty_table_is_a_valid_file():
    t = pa.table({"id": pa.array([], pa.int64())})
    data = write(t)
    meta = pfile(data).metadata
    assert meta.num_rows == 0
    # 예측은 "row group 0 개" 였지만 실제로는 0 행짜리 row group 하나가 생긴다 (column chunk 도 있고 값은 0 개)
    assert meta.num_row_groups == 1
    assert meta.row_group(0).num_rows == 0
    assert meta.row_group(0).column(0).num_values == 0
    assert read(data).schema == t.schema
    assert read(data).num_rows == 0


def test_not_parquet_is_detected_by_magic_not_extension(tmp_path):
    p = tmp_path / "x.parquet"
    p.write_bytes(b"hello world, not parquet at all")
    with pytest.raises(pa.ArrowInvalid, match="magic"):
        pq.read_table(p)
    q = tmp_path / "noext"
    q.write_bytes(write(rows(3)))
    assert pq.read_table(q).num_rows == 3


def test_file_object_in_memory_vs_path(tmp_path):
    t = rows(10)
    p = tmp_path / "t.parquet"
    pq.write_table(t, p)
    assert p.read_bytes()[:4] == MAGIC
    buf = io.BytesIO()
    pq.write_table(t, buf)
    assert buf.getvalue() == p.read_bytes()      # 같은 입력이면 바이트가 완전히 같다 (결정적)
