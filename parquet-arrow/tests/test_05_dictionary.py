"""notes/05-dictionary.md 의 증거: dictionary page 와 인덱스 페이지의 바이트, fallback, DictionaryArray 로 읽기."""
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


def body(data: bytes, page) -> bytes:
    return data[page.data_offset:page.end]


def test_dictionary_page_is_plain_values_in_first_seen_order():
    data = write(pa.table({"s": ["b", "a", "c", "a", "b", "a", "a", "c"]}), compression="none")
    dict_page, data_page = pages(data, chunk(data, "s"))
    h = dict_page.header["dictionary_page_header"]
    assert h == {"num_values": 3, "encoding": "PLAIN", "is_sorted": False}
    assert body(data, dict_page) == b"\x01\x00\x00\x00b\x01\x00\x00\x00a\x01\x00\x00\x00c"     # 처음 본 순서, PLAIN(길이+바이트)
    # 데이터 페이지 = [def levels RLE: 8 개의 1][비트 폭 1 바이트][RLE/bit-packed 하이브리드 인덱스]
    assert data_page.header["data_page_header_v2"]["encoding"] == "RLE_DICTIONARY"
    b = body(data, data_page)
    assert b[:2] == bytes.fromhex("1001")                  # varint(8 << 1) = 0x10, 반복 값 1
    assert b[2] == 2                                       # 사전 3 개 → 2 비트
    assert b[3] == 0x03                                    # (1 << 1) | 1 : bit-packed, 8 값짜리 그룹 1 개
    assert b[4:] == bytes.fromhex("6494")                  # 2 비트 × 8 = [0,1,2,1,0,1,1,2] (LSB 부터) = b,a,c,a,b,a,a,c
    assert data_page.uncompressed_size == 6


def test_nulls_are_not_in_the_dictionary():
    data = write(pa.table({"s": ["a", None, "a", "b"]}), compression="none")
    dict_page, data_page = pages(data, chunk(data, "s"))
    assert dict_page.num_values == 2
    b = body(data, data_page)
    assert data_page.header["data_page_header_v2"]["num_nulls"] == 1
    assert b[:2] == bytes.fromhex("030d")                  # def levels bit-packed: 1,0,1,1 (0x0d = 1101b)
    assert b[2:] == bytes.fromhex("010304")                # 비트 폭 1, bit-packed, 인덱스 [0,0,1] — null 은 인덱스가 없다


@pytest.fixture(scope="module")
def cats() -> pa.Table:
    n = 200_000
    rng = np.random.default_rng(0)
    r = rng.integers(0, 5, n)
    return pa.table({
        "cycle": [f"cat{i % 5}" for i in range(n)],
        "random": [f"cat{x}" for x in r],
        "sorted": [f"cat{x}" for x in np.sort(r)],
        "k100": [f"k{x}" for x in rng.integers(0, 100, n)],
    })


def test_each_row_group_has_its_own_dictionary_page(cats):
    data = write(cats, compression="none", row_group_size=100_000)
    for rg in (0, 1):
        ps = pages(data, chunk(data, "cycle", rg))
        assert ps[0].type == "DICTIONARY_PAGE" and ps[0].num_values == 5 and ps[0].uncompressed_size == 5 * (4 + 4)
    assert chunk(data, "cycle", 0)["dictionary_page_offset"] != chunk(data, "cycle", 1)["dictionary_page_offset"]


def test_index_bits_follow_cardinality_and_runs_follow_order(cats):
    data = write(cats, compression="none", row_group_size=100_000)
    p5 = pages(data, chunk(data, "random"))[1]
    p100 = pages(data, chunk(data, "k100"))[1]
    assert body(data, p5)[4] == 3 and body(data, p100)[4] == 7            # 5 개 → 3 비트, 100 개 → 7 비트 (레벨 4 바이트 뒤)
    assert p5.uncompressed_size == pytest.approx(20000 * 3 / 8, abs=100)   # bit-packed 라 값당 비트 폭
    assert p100.uncompressed_size == pytest.approx(20000 * 7 / 8, abs=100)
    # 같은 카디널리티라도 정렬돼 있으면 RLE 런이 되어 거의 0
    ps_sorted = pages(data, chunk(data, "sorted"))
    assert ps_sorted[1].uncompressed_size < 50
    assert chunk(data, "random")["total_uncompressed_size"] > chunk(data, "sorted")["total_uncompressed_size"] * 50
    assert chunk(data, "cycle")["total_uncompressed_size"] == chunk(data, "random")["total_uncompressed_size"]   # 주기적 반복은 런이 아니다


def test_read_dictionary_returns_dictionary_arrays(cats):
    data = write(cats, compression="none", row_group_size=100_000)
    plain = read(data)
    dict_read = read(data, read_dictionary=["k100"])
    assert plain["k100"].type == pa.string()
    assert dict_read["k100"].type == pa.dictionary(pa.int32(), pa.string())
    assert dict_read["k100"].num_chunks == 2                                 # row group 마다 청크, 사전은 청크마다
    assert dict_read["k100"].nbytes < plain["k100"].nbytes * 0.6             # int32 인덱스 vs (offset + 바이트)
    assert dict_read["k100"].to_pylist() == plain["k100"].to_pylist()


def test_plain_fallback_still_reads_as_dictionary():
    t = pa.table({"seq": [f"v{i}" for i in range(200_000)]})
    data = write(t, compression="none")
    stats = {s["encoding"]: s["count"] for s in chunk(data, "seq")["encoding_stats"] if s["page_type"] == "DATA_PAGE"}
    assert stats["PLAIN"] > 0 and stats["RLE_DICTIONARY"] > 0               # 1 MiB 한도를 넘어 뒤쪽은 PLAIN
    r = read(data, read_dictionary=["seq"])["seq"]
    assert r.type == pa.dictionary(pa.int32(), pa.string())
    assert len(r.chunk(0).dictionary) == 200_000                             # PLAIN 페이지 값까지 읽는 쪽에서 사전에 넣어 준다


def test_writing_arrow_dictionary_array_uses_its_dictionary():
    da = pa.DictionaryArray.from_arrays(pa.array([2, 0, 1, 0], pa.int8()), pa.array(["z", "x", "y"]))
    data = write(pa.table({"d": da}), compression="none")
    dict_page, data_page = pages(data, chunk(data, "d"))
    assert body(data, dict_page) == b"\x01\x00\x00\x00z\x01\x00\x00\x00x\x01\x00\x00\x00y"   # Arrow 사전 순서 그대로 (처음 본 순서가 아니다)
    assert body(data, data_page) == bytes.fromhex("0801" "02" "03" "1200")                    # 인덱스 [2,0,1,0] 를 2 비트로
    back = read(data)["d"]
    assert back.type == pa.dictionary(pa.int8(), pa.string())                                # ARROW:schema 가 인덱스 타입(int8) 까지 복원
    assert back.chunk(0).dictionary.to_pylist() == ["z", "x", "y"]


def test_dictionaries_differ_per_row_group_until_unified():
    data = write(pa.table({"c": ["a", "b"] * 50 + ["c", "d"] * 50}), row_group_size=100)
    r = read(data, read_dictionary=["c"])
    assert [c.dictionary.to_pylist() for c in r["c"].chunks] == [["a", "b"], ["c", "d"]]
    assert [c.dictionary.to_pylist() for c in r.unify_dictionaries()["c"].chunks] == [["a", "b", "c", "d"]] * 2
    assert r["c"].combine_chunks().dictionary.to_pylist() == ["a", "b", "c", "d"]


def test_numbers_are_dictionary_encoded_too():
    data = write(pa.table({"f": [1.5, 2.5, 1.5]}), compression="none")
    dict_page, data_page = pages(data, chunk(data, "f"))
    assert body(data, dict_page) == np.array([1.5, 2.5]).tobytes()           # double PLAIN 8 바이트씩
    assert body(data, data_page) == bytes.fromhex("0601" "01" "03" "02")     # 1 비트 인덱스 [0,1,0]
