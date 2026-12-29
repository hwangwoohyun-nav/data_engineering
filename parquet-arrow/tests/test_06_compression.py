"""notes/06-compression.md 의 증거: codec/레벨/열별 codec, 페이지 단위 압축, 인코딩과 압축의 관계."""
import time

import numpy as np
import pyarrow as pa
import pytest

from conftest import read, write
from parquet_bytes import footer, pages


def chunk(data: bytes, col: str, rg: int = 0) -> dict:
    for c in footer(data).meta["row_groups"][rg]["columns"]:
        if c["meta_data"]["path_in_schema"] == [col]:
            return c["meta_data"]
    raise KeyError(col)


@pytest.fixture(scope="module")
def t() -> pa.Table:
    n = 200_000
    rng = np.random.default_rng(0)
    words = ["lorem", "ipsum", "dolor", "sit", "amet", "consectetur", "adipiscing", "elit", "sed", "do"]
    return pa.table({
        "text": [" ".join(rng.choice(words, 8)) for _ in range(n)],
        "rand16": pa.array([bytes(x) for x in rng.integers(0, 256, (n, 16), dtype=np.uint8)], pa.binary(16)),   # 압축 불가 (길이 접두사도 없음)
        "ints": rng.integers(0, 1000, n),
        "seq": np.arange(n),
    })


def test_codec_sizes_and_names(t):
    sizes = {}
    for codec in ("none", "snappy", "gzip", "brotli", "zstd", "lz4"):
        data = write(t, compression=codec, use_dictionary=False)
        assert read(data).equals(t)
        sizes[codec] = {c: chunk(data, c)["total_compressed_size"] for c in t.column_names}
        sizes[codec]["codec"] = chunk(data, "text")["codec"]
    assert sizes["none"]["codec"] == "UNCOMPRESSED" and sizes["lz4"]["codec"] == "LZ4_RAW"     # 'lz4' 는 LZ4_RAW(7) 로 써진다 (옛 Hadoop LZ4 프레임이 아님)
    text = {c: sizes[c]["text"] for c in sizes}
    # 텍스트: gzip(기본 레벨 9) ≈ brotli < zstd(기본 레벨 1) < snappy < lz4 < none
    assert text["gzip"] < text["brotli"] < text["zstd"] < text["snappy"] < text["lz4"] < text["none"]
    assert text["snappy"] < text["none"] / 3 and text["gzip"] < text["none"] / 6
    # 압축 불가 데이터는 어떤 codec 도 거의 못 줄인다
    for c in ("snappy", "gzip", "brotli", "zstd", "lz4"):
        assert sizes[c]["rand16"] >= sizes["none"]["rand16"] * 0.99


def test_gzip_default_level_is_9_and_slow(t):
    text = t.select(["text"])
    t0 = time.perf_counter()
    gz = write(text, compression="gzip", use_dictionary=False)
    gzip_s = time.perf_counter() - t0
    t0 = time.perf_counter()
    zs = write(text, compression="zstd", use_dictionary=False)
    zstd_s = time.perf_counter() - t0
    assert chunk(gz, "text")["total_compressed_size"] == chunk(write(text, compression="gzip", compression_level=9, use_dictionary=False), "text")["total_compressed_size"]
    assert chunk(gz, "text")["total_compressed_size"] != chunk(write(text, compression="gzip", compression_level=6, use_dictionary=False), "text")["total_compressed_size"]
    assert gzip_s > zstd_s * 10                                              # 측정: gzip 4 초 vs zstd 0.03 초


def test_compression_level(t):
    text = t.select(["text"])
    z = {lvl: chunk(write(text, compression="zstd", compression_level=lvl, use_dictionary=False), "text")["total_compressed_size"] for lvl in (1, 3, 9, 19)}
    assert z[1] > z[3] > z[9] > z[19]
    assert z[1] == chunk(write(text, compression="zstd", use_dictionary=False), "text")["total_compressed_size"]   # zstd 기본 레벨 1
    assert z[19] < z[1] * 0.7
    with pytest.raises(pa.ArrowInvalid, match="doesn't support setting a compression level"):
        write(text, compression="snappy", compression_level=3)
    with pytest.raises(OSError, match="LZO"):
        write(text, compression="lzo")


def test_per_column_codec_and_level(t):
    data = write(t, compression={"text": "zstd", "rand16": "none", "ints": "snappy", "seq": "gzip"},
                 compression_level={"text": 19, "seq": 1}, use_dictionary=False)
    assert {c: chunk(data, c)["codec"] for c in t.column_names} == {"text": "ZSTD", "rand16": "UNCOMPRESSED", "ints": "SNAPPY", "seq": "GZIP"}
    assert read(data).equals(t)


def test_compression_is_per_page_and_headers_stay_plain(t):
    small = t.select(["ints"]).slice(0, 100)
    raw, zst, gz = (write(small, compression=c) for c in ("none", "zstd", "gzip"))
    assert pages(raw, chunk(raw, "ints"))[1].header_size == pages(zst, chunk(zst, "ints"))[1].header_size == 72   # 헤더(Thrift) 는 압축하지 않는다
    dict_page = pages(zst, chunk(zst, "ints"))[0]
    assert zst[dict_page.data_offset:dict_page.data_offset + 4] == bytes.fromhex("28b52ffd")       # 페이지 본문이 곧 zstd 프레임 (매직)
    assert dict_page.compressed_size < dict_page.uncompressed_size                                 # dictionary page 도 압축된다
    gz_page = pages(gz, chunk(gz, "ints"))[0]
    assert gz[gz_page.data_offset:gz_page.data_offset + 3] == bytes.fromhex("1f8b08")             # gzip 매직
    # v2 데이터 페이지: 레벨은 압축 밖. 100 행짜리 인덱스 페이지는 압축 이득이 없어 is_compressed=False
    h = pages(zst, chunk(zst, "ints"))[1].header["data_page_header_v2"]
    assert h["definition_levels_byte_length"] == 3 and h["is_compressed"] is False


def test_min_compression_savings_decides_per_page(t):
    r = t.select(["rand16"])
    for mcs, expect in ((0.01, False), (0.5, False)):
        data = write(r, compression="snappy", use_dictionary=False, min_compression_savings=mcs)
        ps = pages(data, chunk(data, "rand16"))
        assert all(p.header["data_page_header_v2"]["is_compressed"] is expect for p in ps)
        assert all(p.compressed_size == p.uncompressed_size for p in ps)                 # 압축 포기 → 원본 그대로
    text = t.select(["text"])
    for mcs, expect in ((0.01, True), (0.5, True), (0.9, False)):                         # 텍스트는 snappy 로 68% 줄어 0.5 에서도 압축, 0.9 면 포기
        data = write(text, compression="snappy", use_dictionary=False, min_compression_savings=mcs)
        assert pages(data, chunk(data, "text"))[0].header["data_page_header_v2"]["is_compressed"] is expect
    # v1 페이지는 포기할 수 없어 압축 결과가 더 커도 저장한다
    v1 = write(r, compression="snappy", use_dictionary=False, data_page_version="1.0")
    p = pages(v1, chunk(v1, "rand16"))[0]
    assert p.compressed_size > p.uncompressed_size


def test_encoding_comes_before_compression(t):
    ints = t.select(["ints"])
    size = {(ud, codec): chunk(write(ints, compression=codec, use_dictionary=ud), "ints")["total_compressed_size"]
            for ud in (True, False) for codec in ("none", "snappy", "zstd")}
    assert size[(True, "none")] < size[(False, "zstd")]                       # dictionary 만으로 PLAIN+zstd 보다 작다
    assert size[(True, "snappy")] > size[(True, "none")] * 0.95               # 이미 비트 패킹된 인덱스는 snappy 가 거의 못 줄인다 (1.5%)
    assert size[(False, "snappy")] < size[(False, "none")] * 0.4              # PLAIN 8 바이트 정수(상위 바이트 0) 는 잘 줄어든다
    assert size[(True, "zstd")] < size[(True, "none")]                         # zstd 는 조금 더
