"""notes/11-nested-levels.md 의 증거: 중첩 타입이 어떤 leaf 열과 레벨(definition/repetition) 로 저장되는가."""
import math

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

from conftest import pfile, read, tracked, write
from parquet_bytes import footer, pages, rle_hybrid


def leaves(t: pa.Table, **kw) -> dict[str, dict]:
    """leaf 열마다 {maxdef, maxrep, rep, def, num_values, num_rows, num_nulls, null_count, values(hex)}."""
    data = write(t, compression="none", use_dictionary=False, **kw)
    pf = pfile(data)
    out = {}
    for i in range(len(pf.schema)):
        c = pf.schema.column(i)
        m = footer(data).meta["row_groups"][0]["columns"][i]["meta_data"]
        p = pages(data, m)[0]
        h = p.header["data_page_header_v2"]
        body = data[p.data_offset:p.end]
        rl, dl = h["repetition_levels_byte_length"], h["definition_levels_byte_length"]
        bits = lambda mx: max(1, math.ceil(math.log2(mx + 1)))
        out[c.path] = {
            "maxdef": c.max_definition_level, "maxrep": c.max_repetition_level,
            "rep": rle_hybrid(body[:rl], bits(c.max_repetition_level), h["num_values"]) if rl else None,
            "def": rle_hybrid(body[rl:rl + dl], bits(c.max_definition_level), h["num_values"]) if dl else None,
            "num_values": h["num_values"], "num_rows": h["num_rows"], "num_nulls": h["num_nulls"],
            "null_count": m["statistics"]["null_count"], "values": body[rl + dl:],
        }
    return out


def test_list_is_three_levels_with_definition_and_repetition():
    t = pa.table({"l": pa.array([[1, 2], [], None, [3], [None]])})
    data = write(t)
    assert str(pfile(data).schema).splitlines()[2:6] == [
        "  optional group field_id=-1 l (List) {",
        "    repeated group field_id=-1 list {",
        "      optional int64 field_id=-1 element;",
        "    }"]
    (path, l), = leaves(t).items()
    assert path == "l.list.element" and (l["maxdef"], l["maxrep"]) == (3, 1)     # def: 0 list null, 1 list 비어 있음, 2 element null, 3 값 있음
    assert l["rep"] == [0, 1, 0, 0, 0, 0]                                        # 1 = 같은 리스트의 다음 원소
    assert l["def"] == [3, 3, 1, 0, 3, 2]                                        # [] 는 1, None 은 0, [None] 은 2: 빈 리스트와 null 은 레벨로만 구분
    assert (l["num_values"], l["num_rows"], l["num_nulls"]) == (6, 5, 3)         # 값 자리 6 개(행마다 최소 1 개), 행 5, "값 없음" 3
    assert l["values"] == b"".join(v.to_bytes(8, "little") for v in (1, 2, 3))   # 실제 저장된 값은 3 개뿐
    assert l["null_count"] == 3                                                  # 통계 null_count 도 빈 리스트/null 리스트/null 원소를 다 센다
    assert read(data)["l"].to_pylist() == [[1, 2], [], None, [3], [None]]


def test_required_fields_remove_levels():
    inner = pa.list_(pa.field("e", pa.int64(), nullable=False))
    t = pa.table({"l": pa.array([[1, 2], [], [3]], inner)}).cast(pa.schema([pa.field("l", inner, nullable=False)]))
    (path, l), = leaves(t).items()
    assert (l["maxdef"], l["maxrep"]) == (1, 1) and l["def"] == [1, 1, 0, 1]     # required list + required element: 0 = 빈 리스트, 1 = 값
    s = pa.struct([pa.field("a", pa.int64(), nullable=False)])
    t2 = pa.table({"s": pa.array([{"a": 1}, {"a": 2}], s)}).cast(pa.schema([pa.field("s", s, nullable=False)]))
    (path, a), = leaves(t2).items()
    assert (a["maxdef"], a["maxrep"]) == (0, 0) and a["def"] is None and a["rep"] is None   # 전부 required 면 레벨 바이트 자체가 없다
    assert "required group field_id=-1 s {" in str(pfile(write(t2)).schema)


def test_struct_fields_are_separate_leaves_sharing_parent_level():
    t = pa.table({"s": pa.array([{"a": 1, "b": "x"}, None, {"a": None, "b": "y"}])})
    lv = leaves(t)
    assert list(lv) == ["s.a", "s.b"]
    assert lv["s.a"]["maxdef"] == 2 and lv["s.a"]["def"] == [2, 0, 1]            # 0 = struct 자체가 null, 1 = struct 는 있고 a 가 null
    assert lv["s.b"]["def"] == [2, 0, 2]
    assert lv["s.a"]["rep"] is None                                               # 반복이 없으면 repetition level 바이트 없음
    assert (lv["s.a"]["null_count"], lv["s.b"]["null_count"]) == (2, 1)


def test_map_is_repeated_key_value_with_required_key():
    t = pa.table({"m": pa.array([[("k", 1), ("j", None)], None, []], pa.map_(pa.string(), pa.int64()))})
    lv = leaves(t)
    assert list(lv) == ["m.key_value.key", "m.key_value.value"]
    assert lv["m.key_value.key"]["maxdef"] == 2 and lv["m.key_value.value"]["maxdef"] == 3   # key 는 required 라 한 단계 적다
    assert lv["m.key_value.key"]["def"] == [2, 2, 0, 1] and lv["m.key_value.value"]["def"] == [3, 2, 0, 1]
    assert lv["m.key_value.key"]["rep"] == [0, 1, 0, 0]
    assert "required binary field_id=-1 key (String);" in str(pfile(write(t)).schema)


def test_deeper_nesting_adds_levels():
    lv = leaves(pa.table({"ll": pa.array([[[1], []], [], None, [None]])}))
    (path, l), = lv.items()
    assert path == "ll.list.element.list.element" and (l["maxdef"], l["maxrep"]) == (5, 2)
    assert l["rep"] == [0, 1, 0, 0, 0] and l["def"] == [5, 3, 1, 0, 2]            # 바깥/안쪽 리스트마다 (null, 빈, 값) 단계가 쌓인다
    lv = leaves(pa.table({"ls": pa.array([[{"a": 1}, {"a": None}], None, []])}))
    (path, a), = lv.items()
    assert path == "ls.list.element.a" and (a["maxdef"], a["maxrep"]) == (4, 1) and a["def"] == [4, 3, 0, 1]


def test_level_bytes_are_rle_hybrid():
    t = pa.table({"l": pa.array([[1, 2], [], None, [3], [None]])})
    data = write(t, compression="none", use_dictionary=False)
    p = pages(data, footer(data).meta["row_groups"][0]["columns"][0]["meta_data"])[0]
    body = data[p.data_offset:p.end]
    h = p.header["data_page_header_v2"]
    rl, dl = h["repetition_levels_byte_length"], h["definition_levels_byte_length"]
    assert body[:rl] == bytes.fromhex("0302")                 # rep: bit-packed 1 그룹(8 값 × 1 비트) = 0,1,0,0,0,0,(0,0)
    assert body[rl:rl + dl] == bytes.fromhex("031f0b")        # def: bit-packed 1 그룹 × 2 비트 = 3,3,1,0 → 0b00_01_11_11, 3,2,0,0 → 0b00_00_10_11
    assert rle_hybrid(body[rl:rl + dl], 2, 6) == [3, 3, 1, 0, 3, 2]


def test_item_vs_element_naming():
    t = pa.table({"l": pa.array([[1]])})
    assert "optional int64 field_id=-1 element;" in str(pfile(write(t)).schema)
    assert "optional int64 field_id=-1 item;" in str(pfile(write(t, use_compliant_nested_type=False)).schema)


def test_filtering_nested_fields(tmp_path):
    n = 200_000
    t = pa.table({"s": pa.array([{"a": i, "b": "x" * 20} for i in range(n)]), "flat": list(range(n))})
    p = tmp_path / "n.parquet"
    pq.write_table(t, p, row_group_size=20_000, compression="none", use_dictionary=False)
    dset = ds.dataset(p)
    assert dset.to_table(filter=pc.field("s", "a") >= n - 10).num_rows == 10                  # 중첩 필드 필터는 FieldRef 튜플로
    with pytest.raises(pa.ArrowInvalid, match="No match for FieldRef.Name\\(s.a\\)"):
        pq.read_table(p, filters=[("s.a", ">", 7)])                                          # 점 표기는 열 이름으로 취급
    frag = next(dset.get_fragments())
    assert frag.row_groups[0].statistics == {"flat": {"min": 0, "max": 19999}}               # 중첩 leaf 통계는 fragment 가 노출하지 않는다
    assert pfile(p.read_bytes()).metadata.row_group(0).column(0).statistics.max == 19999     # footer 엔 있다
    data = p.read_bytes()
    src, tr = tracked(data)
    assert pq.read_table(src, filters=[("flat", ">=", n - 10)]).num_rows == 10
    flat_bytes = tr.bytes_read
    src, tr = tracked(data)
    assert pq.read_table(src, filters=pc.field("s", "a") >= n - 10).num_rows == 10
    assert abs(tr.bytes_read - flat_bytes) < 1000                                           # 그래도 스캐너는 footer 의 leaf 통계로 row group 을 똑같이 건너뛴다
