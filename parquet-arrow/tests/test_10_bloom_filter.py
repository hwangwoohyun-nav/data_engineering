"""notes/10-bloom-filter.md 의 증거: bloom filter 바이트를 직접 해독해 멤버십을 계산하고, 누가 그것을 쓰는지 본다."""
import struct

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import xxhash

from conftest import duckdb_data_read, pfile, tracked, write
from parquet_bytes import bloom_filter, footer

# split block bloom filter (https://github.com/apache/parquet-format/blob/master/BloomFilter.md)
SALT = [0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31]


def contains(bits: bytes, value: bytes) -> bool:
    """값의 PLAIN 바이트를 xxHash64(seed 0) 로 해시 → 상위 32 비트로 블록 선택 → 하위 32 비트 × SALT 로 워드마다 비트 1 개."""
    h = xxhash.xxh64(value, seed=0).intdigest()
    nblocks = len(bits) // 32
    block_index = ((h >> 32) * nblocks) >> 32
    key = h & 0xFFFFFFFF
    words = struct.unpack_from("<8I", bits, block_index * 32)
    return all(words[i] & (1 << (((key * SALT[i]) & 0xFFFFFFFF) >> 27)) for i in range(8))


N, RG = 1_000_000, 100_000


@pytest.fixture(scope="module")
def t() -> pa.Table:
    rng = np.random.default_rng(0)
    return pa.table({
        "rnd": rng.integers(0, 10**12, N),
        "s": [f"u{x:010d}" for x in rng.integers(0, 10**9, N)],
        "payload": rng.random(N),
    })


@pytest.fixture(scope="module")
def data(t) -> bytes:
    return write(t, row_group_size=RG, compression="none", use_dictionary=False, write_page_index=True,
                 bloom_filter_options={"rnd": {"ndv": RG, "fpp": 0.01}, "s": {"ndv": RG, "fpp": 0.05}})


def col(data: bytes, name: str, rg: int = 0) -> dict:
    for c in footer(data).meta["row_groups"][rg]["columns"]:
        if c["meta_data"]["path_in_schema"] == [name]:
            return c
    raise KeyError(name)


def test_bloom_filter_location_and_header(data):
    f = footer(data)
    rnd, s, payload = (col(data, n) for n in ("rnd", "s", "payload"))
    assert "bloom_filter_offset" not in payload["meta_data"]                     # 지정한 열에만
    last_data_end = max(c["meta_data"]["data_page_offset"] + c["meta_data"]["total_compressed_size"] for c in f.meta["row_groups"][-1]["columns"])
    first_bloom = min(c["meta_data"]["bloom_filter_offset"] for rg in f.meta["row_groups"] for c in rg["columns"] if "bloom_filter_offset" in c["meta_data"])
    first_ci = min(c["column_index_offset"] for rg in f.meta["row_groups"] for c in rg["columns"])
    assert last_data_end == first_bloom < first_ci < f.offset                    # [row groups][bloom filters][page index][footer]
    header, bits = bloom_filter(data, rnd["meta_data"])
    assert header == {"numBytes": 131072, "algorithm": {1: {}}, "hash": {1: {}}, "compression": {1: {}}}   # BLOCK / XXHASH / UNCOMPRESSED
    assert len(bits) == 131072 and rnd["meta_data"]["bloom_filter_length"] == 17 + 131072                  # Thrift 헤더 17 바이트 + 비트셋
    m = pfile(data).metadata.row_group(0).column(0)
    assert (m.bloom_filter_offset, m.bloom_filter_length) == (rnd["meta_data"]["bloom_filter_offset"], 17 + 131072)
    assert col(data, "rnd", 1)["meta_data"]["bloom_filter_offset"] != rnd["meta_data"]["bloom_filter_offset"]   # row group(= column chunk) 마다 하나


def test_membership_recomputed_from_bytes(t, data):
    _, bits = bloom_filter(data, col(data, "rnd")["meta_data"])
    vals = t["rnd"][:RG].to_numpy()
    assert all(contains(bits, struct.pack("<q", int(v))) for v in vals[:5000])     # 있는 값은 전부 True (false negative 없음)
    present = set(vals.tolist())
    rng = np.random.default_rng(1)
    absent = [int(x) for x in rng.integers(0, 10**12, 20_000) if int(x) not in present]
    fp = sum(contains(bits, struct.pack("<q", v)) for v in absent) / len(absent)
    assert 0.005 < fp < 0.02                                                       # fpp 0.01 로 만든 필터: 측정 1.1%
    _, sbits = bloom_filter(data, col(data, "s")["meta_data"])
    svals = t["s"][:RG].to_pylist()
    assert all(contains(sbits, v.encode()) for v in svals[:3000])                  # 문자열은 길이 접두사 없는 바이트를 해시


def test_bitset_size_from_ndv_and_fpp(t):
    def length(opts):
        d = write(t.select(["rnd"]).slice(0, RG), compression="none", use_dictionary=False, bloom_filter_options={"rnd": opts})
        return pfile(d).metadata.row_group(0).column(0).bloom_filter_length - 17
    assert length({"ndv": 100_000, "fpp": 0.01}) == 131072        # -8·ndv/ln(1-fpp^(1/8)) 비트 ≈ 121 KB → 2 의 거듭제곱으로 올림
    assert length({"ndv": 100_000, "fpp": 0.1}) == 131072         # 72 KB 도 올림하면 같은 크기
    assert length({"ndv": 10_000, "fpp": 0.01}) == 16384
    assert length({"ndv": 1_000_000, "fpp": 0.01}) == 131072      # 1.2 MB 가 필요하지만 최대 128 KiB 로 잘린다 (fpp 가 나빠진다)
    assert length({}) == 131072                                   # 옵션 없이 열만 지정하면 기본 (= 상한)
    assert pfile(write(t.slice(0, 10))).metadata.row_group(0).column(0).bloom_filter_offset is None   # 기본은 안 쓴다


def test_supported_types():
    with pytest.raises(OSError, match="does not support boolean"):
        write(pa.table({"b": [True]}), bloom_filter_options={"b": {"ndv": 2}})
    d = write(pa.table({"f": [1.5]}), bloom_filter_options={"f": {"ndv": 1}})
    header, bits = bloom_filter(d, col(d, "f")["meta_data"])
    assert header["numBytes"] == 32 and len(bits) == 32                                # 최소 1 블록(32 바이트), 헤더는 varint 라 15 바이트
    assert pfile(d).metadata.row_group(0).column(0).bloom_filter_length == 15 + 32
    assert contains(bits, struct.pack("<d", 1.5)) and not contains(bits, struct.pack("<d", 2.5))


def test_pyarrow_reader_ignores_bloom_filters(t, data):
    target = int(t["rnd"][550_000].as_py())
    src, tr = tracked(data)
    r = pq.read_table(src, columns=["rnd"], filters=[("rnd", "=", target)])
    assert r.num_rows == 1
    chunk = col(data, "rnd")["meta_data"]["total_compressed_size"]
    assert tr.bytes_read >= 10 * chunk                                   # 통계로 못 거르는 랜덤 열: bloom 이 있어도 10 개 chunk 전부


def test_duckdb_uses_bloom_filters(t, data, tmp_path):
    p = tmp_path / "bloom.parquet"
    p.write_bytes(data)
    con = duckdb.connect()
    target = int(t["rnd"][550_000].as_py())
    chunk = col(data, "rnd")["meta_data"]["total_compressed_size"]
    read_bytes, plan = duckdb_data_read(con, f"select count(*) from read_parquet('{p}') where rnd = {target}")
    assert "Row Groups Scanned: 1 / 10" in plan and read_bytes < 3 * chunk      # bloom 10 개(1.3 MB) + chunk 1 개
    absent, plan = duckdb_data_read(con, f"select count(*) from read_parquet('{p}') where rnd = 12345")
    assert absent < 100_000 and "Row Groups Scanned" not in plan                  # 없는 값: footer + bloom 만 읽고 row group 0 개
    _, plan = duckdb_data_read(con, f"select count(*) from read_parquet('{p}') where s = '{t['s'][7].as_py()}'")
    assert "Row Groups Scanned: 1 / 10" in plan                                  # 문자열도
    _, plan = duckdb_data_read(con, f"select count(*) from read_parquet('{p}') where rnd > {target}")
    assert "Row Groups Scanned: 10 / 10" in plan                                 # 범위 조건엔 bloom 이 소용없다
    assert con.execute(f"select bloom_filter_excludes from parquet_bloom_probe('{p}', 'rnd', 12345)").fetchall() == [(True,)] * 10
    nobloom = tmp_path / "nobloom.parquet"
    nobloom.write_bytes(write(t, row_group_size=RG, compression="none", use_dictionary=False, write_page_index=True))
    _, plan = duckdb_data_read(con, f"select count(*) from read_parquet('{nobloom}') where rnd = {target}")
    assert "Row Groups Scanned: 10 / 10" in plan
