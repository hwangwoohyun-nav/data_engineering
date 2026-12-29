"""notes/02-file-layout.md 의 증거: row group → column chunk → page 가 파일 어디에 있고 footer 가 무엇을 말하는가."""
import datetime as dt
import decimal

import numpy as np
import pyarrow as pa
import pytest

from conftest import pfile, read, rows, write
from parquet_bytes import footer, pages


@pytest.fixture(scope="module")
def sample() -> pa.Table:
    return rows(3000, v=[float(i) for i in range(3000)])


def chunk_range(column: dict) -> tuple[int, int]:
    m = column["meta_data"]
    start = m.get("dictionary_page_offset", m["data_page_offset"])
    return start, start + m["total_compressed_size"]


def test_row_groups_and_column_chunks_are_contiguous(sample):
    data = write(sample, row_group_size=1000)
    f = footer(data)
    rgs = f.meta["row_groups"]
    assert len(rgs) == 3 and rgs[0]["file_offset"] == 4                   # 매직 바로 뒤에 첫 row group
    prev_end = 4
    for rg in rgs:
        assert rg["file_offset"] == prev_end                                # row group 은 앞 row group 바로 뒤
        for col in rg["columns"]:
            start, end = chunk_range(col)
            assert start == prev_end                                        # column chunk 도 열 순서대로 빈틈없이
            assert col["file_offset"] == 0                                  # ColumnChunk.file_offset 은 deprecated 라 0
            prev_end = end
    assert f.offset == prev_end                                             # 마지막 chunk 끝 = footer 시작 (page index/bloom 이 없을 때)
    assert len(data) == f.offset + f.length + 8


def test_column_chunk_is_a_sequence_of_pages_with_thrift_headers(sample):
    data = write(sample, row_group_size=1000, data_page_size=4000)
    f = footer(data)
    for col in f.meta["row_groups"][0]["columns"]:
        m = col["meta_data"]
        ps = pages(data, m)
        assert ps[0].type == "DICTIONARY_PAGE" and ps[0].offset == m["dictionary_page_offset"]
        assert ps[1].type == "DATA_PAGE_V2" and ps[1].offset == m["data_page_offset"]
        assert all(p.type == "DATA_PAGE_V2" for p in ps[1:])
        # chunk 크기 = Σ(페이지 헤더 + 페이지 본문). 헤더(Thrift) 도 chunk 크기에 들어간다
        assert sum(p.header_size + p.compressed_size for p in ps) == m["total_compressed_size"]
        assert sum(p.header_size + p.uncompressed_size for p in ps) == m["total_uncompressed_size"]
        assert sum(p.num_values for p in ps[1:]) == m["num_values"] == 1000
        assert ps[-1].end == chunk_range(col)[1]


def test_row_group_totals_are_sums_of_chunks(sample):
    data = write(sample, row_group_size=1000)
    f = footer(data)
    meta = pfile(data).metadata
    for i, rg in enumerate(f.meta["row_groups"]):
        chunks = [c["meta_data"] for c in rg["columns"]]
        assert rg["total_byte_size"] == sum(c["total_uncompressed_size"] for c in chunks) == meta.row_group(i).total_byte_size
        assert rg["total_compressed_size"] == sum(c["total_compressed_size"] for c in chunks)
        assert rg["num_rows"] == meta.row_group(i).num_rows == (1000)
        assert all(c["num_values"] == 1000 for c in chunks)


def test_no_dictionary_means_pages_start_at_data_page_offset(sample):
    data = write(sample, use_dictionary=False)
    m = footer(data).meta["row_groups"][0]["columns"][0]["meta_data"]
    assert "dictionary_page_offset" not in m and m["data_page_offset"] == 4
    assert pages(data, m)[0].type == "DATA_PAGE_V2"
    assert not pfile(data).metadata.row_group(0).column(0).has_dictionary_page


def test_data_page_v1_vs_v2_headers(sample):
    v1 = write(sample, row_group_size=1000, data_page_version="1.0", compression="gzip")
    v2 = write(sample, row_group_size=1000, data_page_version="2.0", compression="gzip")
    p1 = pages(v1, footer(v1).meta["row_groups"][0]["columns"][0]["meta_data"])[1]
    p2 = pages(v2, footer(v2).meta["row_groups"][0]["columns"][0]["meta_data"])[1]
    h1, h2 = p1.header["data_page_header"], p2.header["data_page_header_v2"]
    # v1: 레벨 인코딩을 헤더에 적고(RLE=3) 레벨도 본문과 같이 압축된다. 압축해서 커져도 그대로 저장
    assert h1["definition_level_encoding"] == 3 and h1["repetition_level_encoding"] == 3
    assert p1.compressed_size > p1.uncompressed_size
    # v2: 레벨은 본문 밖(비압축) 이고 길이를 헤더에 적는다. 압축이 이득이 없으면 페이지 단위로 is_compressed=False
    assert h2["definition_levels_byte_length"] == 3 and h2["repetition_levels_byte_length"] == 0
    assert h2["num_rows"] == h2["num_values"] == 1000 and h2["num_nulls"] == 0
    assert h2["is_compressed"] is False and p2.compressed_size == p2.uncompressed_size
    # 기본값은 2.0
    assert pages(write(sample), footer(write(sample)).meta["row_groups"][0]["columns"][0]["meta_data"])[1].type == "DATA_PAGE_V2"


@pytest.fixture(scope="module")
def typed() -> pa.Table:
    return pa.table({
        "s": pa.array(["a"]),
        "ls": pa.array(["a"], pa.large_string()),
        "sv": pa.array(["a"], pa.string_view()),
        "i8": pa.array([1], pa.int8()),
        "u64": pa.array([1], pa.uint64()),
        "f16": pa.array([np.float16(1.5)], pa.float16()),
        "ts_s": pa.array([dt.datetime(2020, 1, 1)], pa.timestamp("s")),
        "ts_ns": pa.array([dt.datetime(2020, 1, 1)], pa.timestamp("ns", tz="UTC")),
        "d": pa.array([dt.date(2020, 1, 1)]),
        "dec": pa.array([decimal.Decimal("1.23")], pa.decimal128(5, 2)),
        "b": pa.array([True]),
        "bin": pa.array([b"x"]),
        "dict": pa.array(["a"]).dictionary_encode(),
        "dur": pa.array([1], pa.duration("ms")),
        "nul": pa.array([None], pa.null()),
        "lst": pa.array([[1]]),
        "st": pa.array([{"a": 1}]),
        "map": pa.array([[("k", 1)]], pa.map_(pa.string(), pa.int64())),
    })


def test_physical_type_vs_logical_type(typed):
    data = write(typed)
    els = {el["name"]: el for el in footer(data).meta["schema"]}
    schema = pfile(data).schema
    cols = {schema.column(i).name: schema.column(i) for i in range(len(schema))}   # leaf 열만 (중첩 leaf 포함)
    # parquet 물리 타입은 7 개뿐. 의미는 logicalType(과 옛 converted_type) 이 붙인다
    assert els["s"]["type"] == "BYTE_ARRAY" and els["s"]["logicalType"] == {1: {}} and els["s"]["converted_type"] == 0   # STRING / UTF8
    assert cols["s"].physical_type == "BYTE_ARRAY" and cols["s"].logical_type.type == "STRING" and cols["s"].converted_type == "UTF8"
    assert els["bin"]["type"] == "BYTE_ARRAY" and "logicalType" not in els["bin"]
    assert els["i8"]["type"] == "INT32" and els["i8"]["logicalType"] == {10: {1: 8, 2: True}}          # INT(bitWidth=8, signed)
    assert els["u64"]["type"] == "INT64" and els["u64"]["logicalType"] == {10: {1: 64, 2: False}}
    assert els["f16"]["type"] == "FIXED_LEN_BYTE_ARRAY" and els["f16"]["type_length"] == 2 and els["f16"]["logicalType"] == {15: {}}
    assert els["ts_ns"]["type"] == "INT64" and els["ts_ns"]["logicalType"] == {8: {1: True, 2: {3: {}}}}   # TIMESTAMP(adjustedToUTC, NANOS)
    assert "converted_type" not in els["ts_ns"]                                                           # 옛 converted_type 엔 나노초가 없다
    assert els["d"]["type"] == "INT32" and els["d"]["logicalType"] == {6: {}}                              # DATE
    assert els["dec"]["type"] == "FIXED_LEN_BYTE_ARRAY" and els["dec"]["type_length"] == 3                 # decimal(5,2) 는 3 바이트면 충분
    assert els["dec"]["logicalType"] == {5: {1: 2, 2: 5}} and els["dec"]["scale"] == 2 and els["dec"]["precision"] == 5
    assert els["b"]["type"] == "BOOLEAN"
    assert els["nul"]["type"] == "INT32" and els["nul"]["logicalType"] == {11: {}}                          # Null 논리 타입
    assert els["dur"]["type"] == "INT64" and "logicalType" not in els["dur"]                               # duration 은 논리 타입이 없다
    assert cols["ts_ns"].logical_type.type == "TIMESTAMP" and cols["dec"].logical_type.type == "DECIMAL"


def test_nested_types_become_groups(typed):
    els = footer(write(typed)).meta["schema"]
    names = [(el["name"], el.get("num_children"), el.get("repetition_type")) for el in els]
    i = names.index(("lst", 1, "OPTIONAL"))
    assert names[i:i + 3] == [("lst", 1, "OPTIONAL"), ("list", 1, "REPEATED"), ("element", None, "OPTIONAL")]   # 3-level list
    assert els[i]["logicalType"] == {3: {}}                                                                          # LIST
    j = names.index(("map", 1, "OPTIONAL"))
    assert names[j:j + 4] == [("map", 1, "OPTIONAL"), ("key_value", 2, "REPEATED"), ("key", None, "REQUIRED"), ("value", None, "OPTIONAL")]
    k = names.index(("st", 1, "OPTIONAL"))
    assert names[k + 1] == ("a", None, "OPTIONAL")
    assert els[0] == {"repetition_type": "REQUIRED", "name": "schema", "num_children": 18}                           # 루트


def test_arrow_schema_metadata_restores_types_parquet_cannot_express(typed):
    def types(data):
        t = read(data)
        return {k: str(t.schema.field(k).type) for k in typed.column_names}

    with_schema = types(write(typed, store_schema=True))
    without = types(write(typed, store_schema=False))
    assert b"ARROW:schema" not in (pfile(write(typed, store_schema=False)).metadata.metadata or {})
    # parquet 에 없는 구분은 ARROW:schema 가 복원한다
    assert (with_schema["ls"], with_schema["sv"], with_schema["dict"], with_schema["dur"]) == \
        ("large_string", "string_view", "dictionary<values=string, indices=int32, ordered=0>", "duration[ms]")
    assert (without["ls"], without["sv"], without["dict"], without["dur"]) == ("string", "string", "string", "int64")
    # 논리 타입이 충분한 것은 ARROW:schema 없이도 돌아온다
    for k in ("i8", "u64", "f16", "ts_ns", "d", "dec", "b", "bin", "nul", "st"):
        assert with_schema[k] == without[k] == str(typed.schema.field(k).type)
    assert with_schema["map"] == without["map"] == "map<string, int64 ('map')>"   # map 도 항목 struct 이름이 parquet 쪽 이름으로 바뀐다
    # list 의 자식 이름은 Arrow 기본 "item" 이 parquet 규격 이름 "element" 로 바뀌고, ARROW:schema 가 있어도 되돌아오지 않는다
    assert str(typed.schema.field("lst").type) == "list<item: int64>"
    assert with_schema["lst"] == without["lst"] == "list<element: int64>"
    legacy = read(write(typed, use_compliant_nested_type=False))
    assert str(legacy.schema.field("lst").type) == "list<item: int64>"            # 옛(비규격) 이름을 쓰면 item 그대로
    # timestamp[s] 는 parquet 에 초 단위가 없어 ms 로 바뀌고 ARROW:schema 가 있어도 s 로 돌아오지 않는다
    assert with_schema["ts_s"] == without["ts_s"] == "timestamp[ms]"


def test_metadata_object_mirrors_footer(sample):
    data = write(sample, row_group_size=1000)
    meta = pfile(data).metadata
    f = footer(data)
    c = meta.row_group(1).column(2)
    raw = f.meta["row_groups"][1]["columns"][2]["meta_data"]
    assert c.path_in_schema == "v" and raw["path_in_schema"] == ["v"]
    assert c.dictionary_page_offset == raw["dictionary_page_offset"] and c.data_page_offset == raw["data_page_offset"]
    assert c.total_compressed_size == raw["total_compressed_size"]
    assert set(c.encodings) == set(raw["encodings"]) == {"PLAIN", "RLE", "RLE_DICTIONARY"}
    assert c.compression == raw["codec"] == "SNAPPY"
    assert meta.to_dict()["row_groups"][1]["columns"][2]["num_values"] == raw["num_values"]
