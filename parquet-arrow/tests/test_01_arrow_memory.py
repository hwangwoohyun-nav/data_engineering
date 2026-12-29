"""notes/01-arrow-memory.md 의 증거: Arrow Array 는 버퍼 몇 개로 이뤄지고, 무엇이 복사이고 무엇이 zero-copy 인가."""
import subprocess
import sys

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pytest


def sizes(arr: pa.Array) -> list[int | None]:
    return [b.size if b is not None else None for b in arr.buffers()]


def addr(arr: pa.Array, i: int) -> int:
    return arr.buffers()[i].address


# ---- 기본 레이아웃: validity bitmap + data ----
def test_primitive_array_is_validity_bitmap_plus_data():
    no_nulls = pa.array([1, 2, 3, 4], pa.int64())
    assert sizes(no_nulls) == [None, 32]            # null 이 없으면 validity 버퍼 자체가 없다
    assert no_nulls.nbytes == 32

    with_nulls = pa.array([1, 2, None, 4], pa.int64())
    assert sizes(with_nulls) == [1, 32]             # 4 개 → 비트맵 1 바이트, 데이터는 null 자리도 8 바이트 차지
    assert with_nulls.nbytes == 33
    assert with_nulls.buffers()[0].to_pybytes()[0] == 0b1011    # LSB 부터 0,1,2,3 번째. 1 = valid


def test_slice_is_zero_copy_offset_only():
    a = pa.array([1, 2, None, 4], pa.int64())
    s = a.slice(1, 2)
    assert s.to_pylist() == [2, None]
    assert s.offset == 1
    assert addr(s, 1) == addr(a, 1) and addr(s, 0) == addr(a, 0)   # 같은 버퍼를 가리킨다
    assert s.nbytes == 17                           # 참조하는 바이트만 센다 (2 × 8 + 비트맵 1)
    assert a.nbytes == 33


def test_string_array_has_offsets_buffer():
    s = pa.array(["a", "bb", None])
    assert s.type == pa.string()
    assert sizes(s) == [1, 16, 3]                   # validity, int32 offsets × (n+1), 데이터 "abb"
    assert np.frombuffer(s.buffers()[1], dtype=np.int32).tolist() == [0, 1, 3, 3]   # null 은 길이 0 (offset 같음)
    assert s.buffers()[2].to_pybytes() == b"abb"
    assert sizes(pa.array(["a", "bb", None], pa.large_string())) == [1, 32, 3]      # int64 offsets


def test_string_view_inlines_short_strings():
    v = pa.array(["a", "bb", None], pa.string_view())
    # 16 바이트짜리 view 가 값마다 하나. 12 바이트 이하 문자열은 view 안에 인라인되어 데이터 버퍼가 없다
    assert sizes(v) == [1, 48, 0]                     # 데이터 버퍼는 있지만 0 바이트
    long = pa.array(["x" * 13], pa.string_view())
    assert sizes(long)[2] == 13                     # 13 바이트부터는 별도 데이터 버퍼 + view 에 prefix 4 바이트 + 위치


def test_boolean_is_bit_packed():
    b = pa.array([True] * 1000)
    assert sizes(b) == [None, 125]                  # 1000 비트 = 125 바이트


def test_list_array_offsets_distinguish_empty_from_null():
    l = pa.array([[1, 2], [], None, [3]])
    assert l.type == pa.list_(pa.int64())
    assert l.offsets.to_pylist() == [0, 2, 2, 2, 3]   # 빈 리스트와 null 모두 "길이 0": 구분은 validity 비트가 한다
    assert l.values.to_pylist() == [1, 2, 3]          # 자식 배열은 평탄하게 이어진다
    assert l.is_null().to_pylist() == [False, False, True, False]
    assert sizes(l)[:2] == [1, 20]                    # 자기 버퍼는 validity + int32 offsets × 5. 뒤는 자식 버퍼


def test_struct_array_has_own_validity_and_child_arrays():
    s = pa.array([{"x": 1, "y": "a"}, None])
    assert s.field(0).to_pylist() == [1, 0]           # 자식에는 null 자리에 임의 값(0) 이 들어 있고 부모 비트맵이 null 을 말한다
    assert s.is_null().to_pylist() == [False, True]
    assert s.field(1).to_pylist() == ["a", ""]


def test_dictionary_array_is_indices_plus_dictionary():
    d = pa.array(["x", "y", "x"]).dictionary_encode()
    assert d.type == pa.dictionary(pa.int32(), pa.string())
    assert d.indices.to_pylist() == [0, 1, 0]
    assert d.dictionary.to_pylist() == ["x", "y"]
    assert sizes(d) == [None, 12]                     # 자기 버퍼는 인덱스(int32 × 3) 뿐


# ---- 불변성: compute 는 새 버퍼를 만든다 ----
def test_arrays_are_immutable_compute_allocates_new_buffers():
    a = pa.array([1, 2, 3, 4], pa.int64())
    r = pc.add(a, 1)
    assert r.to_pylist() == [2, 3, 4, 5] and addr(r, 1) != addr(a, 1)
    f = pc.filter(a, pa.array([True, False, True, False]))
    assert f.to_pylist() == [1, 3] and addr(f, 1) != addr(a, 1)
    with pytest.raises(TypeError):
        a[0] = 9                                       # 원소 대입 불가


def test_view_reinterprets_bytes_without_copy():
    a = pa.array([1, 2, 3, 4], pa.int64())
    v = a.view(pa.float64())
    assert addr(v, 1) == addr(a, 1)
    assert v[0].as_py() == 5e-324                      # int64 1 의 비트를 double 로 읽은 값


# ---- ChunkedArray / RecordBatch / Table ----
def test_concat_is_zero_copy_combine_chunks_copies():
    t1, t2 = pa.table({"x": [1, 2]}), pa.table({"x": [3]})
    c = pa.concat_tables([t1, t2])
    assert c["x"].num_chunks == 2
    assert addr(c["x"].chunk(0), 1) == addr(t1["x"].chunk(0), 1)      # 청크를 이어 붙였을 뿐 복사 없음
    cc = c.combine_chunks()
    assert cc["x"].num_chunks == 1
    assert addr(cc["x"].chunk(0), 1) != addr(t1["x"].chunk(0), 1)     # 하나로 합치면 새 버퍼

    assert t1.slice(1, 1)["x"].chunk(0).offset == 1                   # Table.slice 도 zero-copy
    rb = pa.record_batch({"x": [1, 2, 3]})
    assert isinstance(rb.column(0), pa.Int64Array)                    # RecordBatch 열은 Array, Table 열은 ChunkedArray
    assert isinstance(pa.Table.from_batches([rb])["x"], pa.ChunkedArray)


# ---- numpy / 메모리 풀 ----
def test_numpy_wrapping_is_zero_copy_and_not_counted_in_pool():
    arr = np.arange(1_000_000, dtype=np.int64)
    before = pa.total_allocated_bytes()
    a = pa.array(arr)
    assert pa.total_allocated_bytes() - before == 0                   # numpy 버퍼를 그대로 가리킨다 (foreign buffer)
    assert np.shares_memory(a.to_numpy(zero_copy_only=True), arr)

    before = pa.total_allocated_bytes()
    b = pa.array(list(range(100_000)))
    assert pa.total_allocated_bytes() - before == 800_000             # 파이썬 리스트에서 만들면 풀에서 할당
    del b
    assert pa.total_allocated_bytes() == before                       # 참조가 사라지면 즉시 반환
    assert pa.default_memory_pool().backend_name in ("mimalloc", "jemalloc", "system")


def test_to_numpy_with_nulls_must_copy():
    a = pa.array([1, 2, None, 4], pa.int64())
    with pytest.raises(pa.ArrowInvalid, match="zero_copy_only"):
        a.to_numpy(zero_copy_only=True)
    out = a.to_numpy(zero_copy_only=False)
    assert out.dtype == np.float64 and np.isnan(out[2])               # null → NaN 이라 float 로 바뀐다


# ---- pandas ----
def test_pandas_conversion_copy_semantics():
    a = pa.array([1, 2, 3, 4], pa.int64())
    assert np.shares_memory(a.to_pandas().to_numpy(), a.to_numpy())   # Series 는 zero-copy

    t = pa.table({"i": a, "j": a})
    df = t.to_pandas()
    assert df._mgr.nblocks == 1                                        # 같은 dtype 열을 2D 블록 하나로 합치면서 복사한다
    assert not np.shares_memory(df["i"].to_numpy(), a.to_numpy())
    with pytest.raises(pa.ArrowInvalid, match="multi-column DataFrame block"):
        t.to_pandas(zero_copy_only=True)
    df = t.to_pandas(split_blocks=True, zero_copy_only=True)           # 열마다 블록이면 zero-copy 가능
    assert df._mgr.nblocks == 2 and np.shares_memory(df["i"].to_numpy(), a.to_numpy())

    with_nulls = pa.table({"i": pa.array([1, None])})
    assert with_nulls.to_pandas()["i"].dtype == np.float64            # 기본은 numpy 변환이라 null 이 NaN/float
    assert str(with_nulls.to_pandas(types_mapper=pd.ArrowDtype)["i"].dtype) == "int64[pyarrow]"

    dfx = pd.DataFrame({"x": np.arange(10)})
    tx = pa.Table.from_pandas(dfx)
    assert np.shares_memory(tx["x"].chunk(0).to_numpy(), dfx["x"].to_numpy())
    assert b"pandas" in tx.schema.metadata                            # 인덱스/dtype 복원용 메타데이터


def test_self_destruct_then_use_crashes_the_process():
    code = """
import resource
resource.setrlimit(resource.RLIMIT_CORE, (0, 0))   # 코어 덤프(수 GB) 를 남기지 않는다
import pyarrow as pa
t = pa.table({"x": list(range(1000))})
df = t.to_pandas(self_destruct=True, split_blocks=True)
print(t.num_rows)
"""
    r = subprocess.run([sys.executable, "-c", code], capture_output=True)
    assert r.returncode == -11                                         # SIGSEGV: 파괴된 테이블을 만지면 세그폴트 (자원 반환이 목적이지 안전한 API 가 아니다)


def test_type_inference_from_python():
    import datetime as dt

    assert pa.array([1, 2]).type == pa.int64()
    assert pa.array([1.0]).type == pa.float64()
    assert pa.array(["a"]).type == pa.string()
    assert pa.array([b"a"]).type == pa.binary()
    assert pa.array([dt.datetime(2020, 1, 1)]).type == pa.timestamp("us")
    assert pa.array([dt.datetime(2020, 1, 1, tzinfo=dt.timezone.utc)]).type == pa.timestamp("us", tz="UTC")
    assert pa.array([dt.date(2020, 1, 1)]).type == pa.date32()
    assert pa.array([{"a": 1}]).type == pa.struct([("a", pa.int64())])
    assert pa.array([[1]]).type == pa.list_(pa.int64())
