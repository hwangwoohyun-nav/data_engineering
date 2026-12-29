"""notes/04-encodings.md 의 증거: 어떤 인코딩이 언제 쓰이고 데이터 성질에 따라 얼마나 작아지는가."""
import numpy as np
import pyarrow as pa
import pytest

from conftest import read, write
from parquet_bytes import footer, pages


@pytest.fixture(scope="module")
def t() -> pa.Table:
    n = 200_000
    rng = np.random.default_rng(0)
    return pa.table({
        "seq": np.arange(n),                                          # 정렬된 연속 정수
        "rnd": rng.integers(0, 1 << 40, n),                           # 40 비트 랜덤 정수
        "few": rng.integers(0, 10, n),                                # 카디널리티 10
        "s_prefix": [f"row-{i:08d}" for i in range(n)],               # 공통 접두사 문자열
        "s_rand": [f"{x:016x}" for x in rng.integers(0, 1 << 62, n)],
        "s_few": [f"cat{i % 5}" for i in range(n)],
        "dbl": rng.random(n),
        "b": rng.random(n) > 0.5,
    })


def chunk(data: bytes, col: str) -> dict:
    for c in footer(data).meta["row_groups"][0]["columns"]:
        if c["meta_data"]["path_in_schema"] == [col]:
            return c["meta_data"]
    raise KeyError(col)


def size(t: pa.Table, col: str, encoding: str | None = None, **kw) -> int:
    kw.setdefault("compression", "none")
    if encoding:
        kw.update(use_dictionary=False, column_encoding={col: encoding})
    return chunk(write(t.select([col]), **kw), col)["total_uncompressed_size"]


def page_encodings(data: bytes, col: str) -> list[str]:
    return [(p.header.get("data_page_header_v2") or p.header.get("dictionary_page_header"))["encoding"] for p in pages(data, chunk(data, col))]


# ---- 기본값 ----
def test_default_is_dictionary_for_everything_but_boolean(t):
    data = write(t, compression="none")
    for col in ("seq", "rnd", "few", "s_prefix", "s_few", "dbl"):
        assert set(chunk(data, col)["encodings"]) == {"PLAIN", "RLE", "RLE_DICTIONARY"}   # PLAIN=dictionary page 값, RLE=레벨, RLE_DICTIONARY=인덱스
    assert chunk(data, "b")["encodings"] == ["RLE"]                                      # boolean 은 값 자체를 RLE
    nodict = write(t, compression="none", use_dictionary=False)
    assert set(chunk(nodict, "seq")["encodings"]) == {"RLE", "PLAIN"}                    # dictionary 를 끄면 PLAIN


def test_dictionary_falls_back_to_plain_when_dictionary_page_exceeds_limit(t):
    data = write(t.select(["seq"]), compression="none")
    encs = page_encodings(data, "seq")
    # dictionary page 하나(PLAIN 값 목록) → 인덱스 페이지들 → 사전이 1 MiB 를 넘는 순간부터 PLAIN 페이지
    assert encs[0] == "PLAIN" and encs[1] == "RLE_DICTIONARY" and encs[-1] == "PLAIN"
    assert encs.index("PLAIN", 1) > 1
    dict_page = pages(data, chunk(data, "seq"))[0]
    assert 1_000_000 < dict_page.uncompressed_size < 1_100_000           # dictionary_pagesize_limit 기본 1 MiB 근처에서 멈춘다
    assert dict_page.num_values == dict_page.uncompressed_size // 8
    stats = {s["encoding"]: s["count"] for s in chunk(data, "seq")["encoding_stats"] if s["page_type"] == "DATA_PAGE"}
    assert stats == {"RLE_DICTIONARY": 7, "PLAIN": 4}                     # 20000 행 페이지 11 개 중 7 개까지 사전, 4 개는 PLAIN
    assert read(data)["seq"].to_pylist()[:3] == [0, 1, 2]                 # 읽을 땐 섞여 있어도 상관없다

    small = write(t.select(["seq"]), compression="none", dictionary_pagesize_limit=64 * 1024)
    assert page_encodings(small, "seq").count("RLE_DICTIONARY") == 1    # 한도를 줄이면 더 일찍 포기


# ---- 정수 ----
def test_delta_binary_packed_shines_on_sorted_integers(t):
    plain = size(t, "seq", "PLAIN")
    delta = size(t, "seq", "DELTA_BINARY_PACKED")
    assert 0 < plain - 200_000 * 8 < 1000                                  # 8 바이트 × n + 페이지 헤더/레벨 몇백 바이트
    assert delta < plain / 300                                            # 델타가 전부 1 이라 비트 폭 0
    assert size(t, "rnd", "DELTA_BINARY_PACKED") < size(t, "rnd", "PLAIN") * 0.7   # 40 비트 랜덤도 8 바이트보다는 작다 (≈ 41 비트)
    assert size(t, "few", "DELTA_BINARY_PACKED") < size(t, "few", "PLAIN") / 10


def test_delta_binary_packed_page_bytes(t):
    data = write(t.select(["seq"]), compression="none", use_dictionary=False, column_encoding={"seq": "DELTA_BINARY_PACKED"})
    p = pages(data, chunk(data, "seq"))[0]
    body = data[p.data_offset:p.end]
    # v2 페이지: [definition levels (RLE)][값]. 레벨: varint(20000 << 1) = c0 b8 02, 반복 값 1 → 4 바이트
    assert p.header["data_page_header_v2"]["definition_levels_byte_length"] == 4
    assert body[:4] == bytes.fromhex("c0b80201")
    # DELTA_BINARY_PACKED 헤더: block size 256 (80 02), miniblock 수 4, 값 수 20000 (a0 9c 01), 첫 값 0 (zigzag)
    assert body[4:11] == bytes.fromhex("80020 4a09c0100".replace(" ", ""))
    # 첫 블록: min delta 1 (zigzag 02), 미니블록 비트 폭 4 개 모두 0 → 블록 하나가 6 바이트, 값 256 개
    assert body[11:16] == bytes.fromhex("0200000000")
    assert p.uncompressed_size < 500


# ---- 문자열 ----
def test_delta_byte_array_shares_prefixes(t):
    plain, dba, dlba = (size(t, "s_prefix", e) for e in ("PLAIN", "DELTA_BYTE_ARRAY", "DELTA_LENGTH_BYTE_ARRAY"))
    assert 0 < plain - 200_000 * (4 + 12) < 1000                           # PLAIN 문자열 = 4 바이트 길이 + 바이트 (+ 페이지 헤더)
    assert dba < plain / 8                                                 # 접두사 "row-000" 공유 + 접미사 델타
    assert dlba < plain * 0.8                                              # 길이를 DELTA_BINARY_PACKED 로 따로 모으면 4 바이트 길이가 거의 사라진다
    assert size(t, "s_rand", "DELTA_BYTE_ARRAY") > size(t, "s_rand", "PLAIN") * 0.8   # 공유 접두사가 없으면 이득이 적다


def test_plain_string_page_bytes(t):
    data = write(t.select(["s_few"]).slice(0, 3), compression="none", use_dictionary=False)
    p = pages(data, chunk(data, "s_few"))[0]
    body = data[p.data_offset:p.end]
    assert body[:2] == bytes.fromhex("0601")                              # def levels: RLE run 3 개의 값 1
    assert body[2:] == b"\x04\x00\x00\x00cat0\x04\x00\x00\x00cat1\x04\x00\x00\x00cat2"   # 길이(u32 LE) + 바이트


# ---- 실수 / 불리언 ----
def test_byte_stream_split_same_size_but_compresses_better(t):
    assert size(t, "dbl", "BYTE_STREAM_SPLIT") == size(t, "dbl", "PLAIN")          # 바이트를 재배열할 뿐
    plain_z = chunk(write(t.select(["dbl"]), compression="zstd", use_dictionary=False, column_encoding={"dbl": "PLAIN"}), "dbl")
    bss_z = chunk(write(t.select(["dbl"]), compression="zstd", use_dictionary=False, column_encoding={"dbl": "BYTE_STREAM_SPLIT"}), "dbl")
    assert bss_z["total_compressed_size"] < plain_z["total_compressed_size"] * 0.95   # 지수/상위 바이트가 모여 압축이 잘 된다


def test_use_byte_stream_split_is_ignored_while_dictionary_is_on(t):
    data = write(t.select(["dbl"]), compression="none", use_byte_stream_split=True)
    assert "BYTE_STREAM_SPLIT" not in chunk(data, "dbl")["encodings"]            # dictionary 가 켜져 있으면 조용히 무시
    data = write(t.select(["dbl"]), compression="none", use_byte_stream_split=True, use_dictionary=False)
    assert "BYTE_STREAM_SPLIT" in chunk(data, "dbl")["encodings"]


def test_boolean_rle_vs_plain_bitpacked(t):
    rle, plain = size(t, "b"), size(t, "b", "PLAIN")
    assert 0 < plain - 200_000 // 8 < 1000                                 # PLAIN boolean = 비트 패킹 (1 비트/값)
    assert rle > plain                                                     # 랜덤 불리언은 RLE 가 오히려 조금 크다 (런이 없어 bit-packed 런 + 헤더)
    runs = pa.table({"b": [True] * 100_000 + [False] * 100_000})
    assert size(runs, "b") < size(runs, "b", "PLAIN") / 40                # 런이 길면 RLE 가 압도적 (560 vs 25,500: 페이지 10 개 × 헤더가 대부분)


# ---- 제약 ----
def test_encoding_type_restrictions(t):
    with pytest.raises(OSError, match="RLE only supports BOOLEAN"):
        size(t, "seq", "RLE")
    with pytest.raises(OSError, match="DELTA_BINARY_PACKED encoder only supports INT32 and INT64"):
        size(t, "dbl", "DELTA_BINARY_PACKED")
    with pytest.raises(OSError, match="DELTA_BYTE_ARRAY only supports BYTE_ARRAY"):
        size(t, "seq", "DELTA_BYTE_ARRAY")
    with pytest.raises(OSError, match="BYTE_STREAM_SPLIT only supports"):
        size(t, "b", "BYTE_STREAM_SPLIT")
    with pytest.raises(ValueError, match="already used by default"):
        size(t, "s_few", "RLE_DICTIONARY")


def test_column_encoding_requires_dictionary_off_or_a_column_list(t):
    with pytest.raises(ValueError, match="set 'use_dictionary' to False"):
        write(t.select(["seq"]), column_encoding={"seq": "DELTA_BINARY_PACKED"})
    data = write(t.select(["seq", "few"]), compression="none", use_dictionary=["few"], column_encoding={"seq": "DELTA_BINARY_PACKED"})
    assert chunk(data, "seq")["encodings"] == ["RLE", "DELTA_BINARY_PACKED"]
    assert "RLE_DICTIONARY" in chunk(data, "few")["encodings"]
    assert read(data).equals(t.select(["seq", "few"]))
