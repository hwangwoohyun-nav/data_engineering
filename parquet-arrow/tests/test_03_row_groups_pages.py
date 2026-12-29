"""notes/03-row-groups-pages.md 의 증거: row group 과 page 는 어떤 규칙으로 잘리고, 크기가 무엇에 영향을 주는가."""
import hashlib
import io

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from conftest import elapsed, pfile, read, tracked, write
from parquet_bytes import footer, pages


@pytest.fixture(scope="module")
def big() -> pa.Table:
    n = 2_500_000
    return pa.table({"id": np.arange(n), "v": np.random.default_rng(0).random(n)})


def rg_rows(data: bytes) -> list[int]:
    m = pfile(data).metadata
    return [m.row_group(i).num_rows for i in range(m.num_row_groups)]


def first_chunk_pages(data: bytes):
    return pages(data, footer(data).meta["row_groups"][0]["columns"][0]["meta_data"])


# ---- row group ----
def test_default_row_group_is_1mi_rows(big):
    data = write(big, compression="none", use_dictionary=False)
    assert rg_rows(data) == [1_048_576, 1_048_576, 2_500_000 - 2 * 1_048_576]


def test_row_group_size_splits_and_chunked_input_does_not(big):
    assert rg_rows(write(big.slice(0, 10_000), row_group_size=3000)) == [3000, 3000, 3000, 1000]
    chunked = pa.concat_tables([big.slice(0, 500), big.slice(500, 500)])
    assert chunked["id"].num_chunks == 2
    assert rg_rows(write(chunked)) == [1000]                 # write_table 은 입력 청크 경계를 row group 으로 쓰지 않는다


def test_parquet_writer_each_write_call_makes_its_own_row_groups(big):
    buf = io.BytesIO()
    with pq.ParquetWriter(buf, big.schema) as w:
        for i in range(3):
            w.write_table(big.slice(i * 10, 10))             # 호출마다 row group (합치지 않는다)
        w.write_batch(big.slice(0, 7).to_batches()[0])
        w.write_table(big.slice(0, 100), row_group_size=30)  # 호출 안에서도 row_group_size 로 더 쪼갠다
    assert rg_rows(buf.getvalue()) == [10, 10, 10, 7, 30, 30, 30, 10]


def test_footer_grows_with_row_group_count(big):
    sizes = {}
    for rg in (1_000_000, 10_000, 1000):
        data = write(big.slice(0, 1_000_000), row_group_size=rg, compression="none", use_dictionary=False)
        m = pfile(data).metadata
        sizes[rg] = (m.num_row_groups, m.serialized_size, len(data))
    assert sizes[1_000_000][0] == 1 and sizes[1000][0] == 1000
    per_rg = sizes[1000][1] / 1000
    assert 150 < per_rg < 300                               # 2 열 기준 row group 하나당 footer 약 200 바이트 (열마다 ColumnMetaData)
    assert sizes[1000][1] > 100 * sizes[1_000_000][1]       # 1000 row group 이면 footer 가 200 KB 대
    assert sizes[1000][2] > sizes[1_000_000][2] * 1.01      # 파일도 2% 쯤 커진다 (footer + 페이지 헤더)


def test_small_row_groups_read_slower(big):
    t = big.slice(0, 1_000_000)
    one = write(t, row_group_size=1_000_000, compression="none", use_dictionary=False)
    many = write(t, row_group_size=1000, compression="none", use_dictionary=False)
    t_one = elapsed(lambda: read(one), repeat=5)
    t_many = elapsed(lambda: read(many), repeat=5)
    assert t_many > t_one * 2                                 # 1000 개 row group = 1000 × (chunk 조립 + 페이지 헤더 파싱) (측정: 약 10배)


# ---- page ----
def test_default_page_cap_is_20000_rows(big):
    ps = first_chunk_pages(write(big.slice(0, 200_000), compression="none", use_dictionary=False))
    assert len(ps) == 10 and {p.num_values for p in ps} == {20000}
    assert ps[0].uncompressed_size == 20000 * 8 + 4           # PLAIN int64 160,000 + 레벨 길이 4 (v2: definition levels 길이 필드)


def test_data_page_size_is_checked_every_write_batch(big):
    t = big.slice(0, 200_000)
    ps = first_chunk_pages(write(t, compression="none", use_dictionary=False, data_page_size=64 * 1024))
    assert len(ps) == 25
    assert max(p.num_values for p in ps) == 8192              # 1024 행 배치 8 개 = 65,536 바이트가 되어서야 넘긴다 (64 KiB + 4 바이트 초과)
    assert max(p.uncompressed_size for p in ps) == 64 * 1024 + 4
    ps = first_chunk_pages(write(t, compression="none", use_dictionary=False, data_page_size=64 * 1024, write_batch_size=100))
    assert max(p.num_values for p in ps) == 8200              # 배치를 100 행으로 줄이면 100 단위로 끊어 더 정확히 맞춘다


def test_max_rows_per_page_is_exact(big):
    ps = first_chunk_pages(write(big.slice(0, 200_000), compression="none", use_dictionary=False, max_rows_per_page=1000))
    assert len(ps) == 200 and {p.num_values for p in ps} == {1000}


# ---- 읽기 단위 ----
def test_read_table_chunks_follow_row_groups_but_iter_batches_does_not(big):
    data = write(big.slice(0, 10_000), row_group_size=3000)
    assert [len(c) for c in read(data)["id"].chunks] == [3000, 3000, 3000, 1000]
    assert [b.num_rows for b in read(data).to_batches()] == [3000, 3000, 3000, 1000]
    # 예측은 "배치가 row group 경계를 넘지 않는다" 였지만, iter_batches 는 요청한 크기로 row group 을 이어 붙여 준다
    assert [b.num_rows for b in pfile(data).iter_batches(batch_size=2000)] == [2000] * 5
    assert [b.num_rows for b in pfile(data).iter_batches(batch_size=5000)] == [5000, 5000]
    assert [b.num_rows for b in pfile(data).iter_batches(batch_size=2000, row_groups=[1])] == [2000, 1000]


def test_read_row_group_reads_only_that_row_group(big):
    data = write(big, row_group_size=500_000, compression="none", use_dictionary=False)
    rg2 = footer(data).meta["row_groups"][2]
    src, tr = tracked(data)
    pq.ParquetFile(src).read_row_group(2)
    assert rg2["total_compressed_size"] <= tr.bytes_read < rg2["total_compressed_size"] + 70_000   # row group 2 + footer prefetch
    assert tr.touched(rg2["file_offset"], rg2["file_offset"] + rg2["total_compressed_size"])
    rg0 = footer(data).meta["row_groups"][0]
    assert not tr.touched(rg0["file_offset"], rg0["file_offset"] + rg0["total_compressed_size"])


def test_one_row_costs_a_whole_row_group(big):
    many = write(big, row_group_size=500_000, compression="none", use_dictionary=False)
    one = write(big, row_group_size=10_000_000, compression="none", use_dictionary=False)
    src, tr = tracked(many)
    assert pq.read_table(src, filters=[("id", "=", 1_234_567)]).num_rows == 1
    assert tr.bytes_read < len(many) * 0.25                     # 5 개 중 row group 하나 (통계로 나머지를 건너뛴다, 08장)
    src, tr = tracked(one)
    assert pq.read_table(src, filters=[("id", "=", 1_234_567)]).num_rows == 1
    assert tr.bytes_read >= len(one)                            # row group 이 하나면 파일 전체


# ---- content-defined chunking ----
def page_hashes(data: bytes) -> list[str]:
    out = []
    for rg in footer(data).meta["row_groups"]:
        for c in rg["columns"]:
            out += [hashlib.md5(data[p.data_offset:p.end]).hexdigest() for p in pages(data, c["meta_data"])]
    return out


def test_content_defined_chunking_keeps_pages_identical_after_insert():
    n = 300_000
    t = pa.table({"id": np.arange(n), "s": [f"row-{i}" for i in range(n)]})
    shifted = pa.concat_tables([pa.table({"id": [-1], "s": ["new"]}), t]).combine_chunks()   # 맨 앞에 한 행 삽입
    fixed_a, fixed_b = page_hashes(write(t, compression="none")), page_hashes(write(shifted, compression="none"))
    cdc_a, cdc_b = page_hashes(write(t, compression="none", use_content_defined_chunking=True)), \
        page_hashes(write(shifted, compression="none", use_content_defined_chunking=True))
    fixed_same = len(set(fixed_a) & set(fixed_b))
    cdc_same = len(set(cdc_a) & set(cdc_b))
    # 고정 크기(20000 행) 페이지는 한 행이 밀리면 거의 다 바뀌지만, 내용 기반 경계는 대부분 그대로다 (중복 제거 저장소에 유리)
    assert cdc_same > len(cdc_a) * 0.5
    assert cdc_same > fixed_same
    custom = write(t, compression="none", use_content_defined_chunking={"min_chunk_size": 32 * 1024, "max_chunk_size": 128 * 1024})
    assert len(page_hashes(custom)) > len(cdc_a)               # 경계 크기를 줄이면 페이지가 는다
