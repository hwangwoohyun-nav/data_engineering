"""notes/13-ipc-interop.md 의 증거: Arrow IPC 바이트 구조, mmap zero-copy, Parquet 과의 차이, polars/DuckDB/pandas 상호운용."""
import io

import duckdb
import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.feather as feather
import pyarrow.ipc as ipc
import pyarrow.parquet as pq
import pytest

from conftest import elapsed, tracked, write

N = 2_000_000


@pytest.fixture(scope="module")
def t() -> pa.Table:
    rng = np.random.default_rng(0)
    return pa.table({"id": np.arange(N), "v": rng.random(N), "s": [f"k{i % 100}" for i in range(N)]})


def ipc_stream(t: pa.Table, **kw) -> bytes:
    buf = io.BytesIO()
    with ipc.new_stream(buf, t.schema, **kw) as w:
        w.write_table(t, max_chunksize=500_000)
    return buf.getvalue()


def ipc_file(t: pa.Table, **kw) -> bytes:
    buf = io.BytesIO()
    with ipc.new_file(buf, t.schema, **kw) as w:
        w.write_table(t, max_chunksize=500_000)
    return buf.getvalue()


def test_stream_is_a_sequence_of_framed_messages(t):
    small = t.slice(0, 1000)
    buf = io.BytesIO()
    with ipc.new_stream(buf, small.schema) as w:
        w.write_table(small, max_chunksize=400)
    b = buf.getvalue()
    assert b[:4] == b"\xff\xff\xff\xff" and b[-8:] == b"\xff\xff\xff\xff\x00\x00\x00\x00"    # 연속 마커 + int32 길이; 길이 0 = 스트림 끝
    msgs = [(m.type, m.metadata.size, m.body.size) for m in ipc.MessageReader.open_stream(io.BytesIO(b))]
    assert [m[0] for m in msgs] == ["schema", "record batch", "record batch", "record batch"]   # 스키마 1 번, 배치는 400/400/200
    assert all(m[1] % 8 == 0 and m[2] % 8 == 0 for m in msgs)                                # 메타데이터/본문 모두 8 바이트 정렬
    assert msgs[1][2] == 3200 + 3200 + 1664 + 1160                                            # 본문 = 버퍼 그대로: id, v, s offsets(401×4=1604 → 64 정렬), s data(1160)
    dt = pa.table({"c": pa.array(["a", "b", "a"]).dictionary_encode()})
    buf = io.BytesIO()
    with ipc.new_stream(buf, dt.schema) as w:
        w.write_table(dt)
    assert [m.type for m in ipc.MessageReader.open_stream(io.BytesIO(buf.getvalue()))] == ["schema", "dictionary", "record batch"]   # 사전은 별도 메시지
    rb = small.to_batches()[0]
    assert len(rb.serialize()) == 23208 and rb.nbytes == 22900                                # 직렬화 = 버퍼 + 메타데이터(flatbuffer) + 패딩, 인코딩/압축 없음


def test_file_format_adds_magic_and_footer_for_random_access(t):
    f = ipc_file(t)
    assert f[:6] == b"ARROW1" and f[-6:] == b"ARROW1"
    assert f[8:12] == b"\xff\xff\xff\xff"                                                     # 매직+패딩 뒤는 스트림과 같은 메시지들
    assert feather.write_feather(t, (buf := io.BytesIO()), chunksize=500_000, compression="uncompressed") is None and buf.getvalue() == f   # Feather v2 == IPC file
    r = ipc.open_file(io.BytesIO(f))
    assert r.num_record_batches == 4 and r.get_batch(2).num_rows == 500_000
    src, tr = tracked(f)
    r = ipc.open_file(src)
    assert tr.bytes_read < 2000                                                               # 열 때는 footer(배치 위치 목록 + 스키마) 만
    tr.reads.clear()
    b = r.get_batch(3)
    assert abs(tr.bytes_read - b.nbytes) < 1000                                               # 배치 하나 = 그 배치 바이트만, 디코딩 없음
    s = ipc_stream(t)
    with pytest.raises(pa.ArrowInvalid, match="Not an Arrow file"):
        ipc.open_file(io.BytesIO(s))                                                          # 스트림엔 footer 가 없어 random access 불가


def test_ipc_is_raw_buffers_parquet_is_encoded(t):
    s = ipc_stream(t)
    assert abs(len(s) - t.nbytes) < 2000                                                      # IPC = 메모리 레이아웃 그대로 (45.8 MB)
    assert len(write(t)) < 0.6 * len(s)                                                       # Parquet 기본(dictionary + snappy): 25 MB
    assert abs(len(write(t, compression="none", use_dictionary=False)) - len(s)) < 30_000     # 인코딩/압축을 끄면 거의 같은 크기
    z = ipc_file(t, options=ipc.IpcWriteOptions(compression="zstd"))
    assert len(z) < 0.5 * len(s)                                                              # IPC 도 버퍼 단위 lz4/zstd 압축은 된다 (인코딩은 없음)
    assert ipc.open_file(io.BytesIO(z)).read_all().equals(t)


def test_memory_map_reads_without_allocating(t, tmp_path):
    p = tmp_path / "t.arrow"
    p.write_bytes(ipc_file(t))
    pp = tmp_path / "t.parquet"
    pq.write_table(t, pp)
    before = pa.total_allocated_bytes()
    mm = ipc.open_file(pa.memory_map(str(p))).read_all()
    assert pa.total_allocated_bytes() - before == 0 and mm.nbytes == t.nbytes               # 버퍼가 mmap 영역을 가리킨다: 풀 할당 0
    assert mm["id"].chunk(0).buffers()[1].is_cpu and not mm["id"].chunk(0).buffers()[1].is_mutable
    assert pc.sum(mm["id"]).as_py() == N * (N - 1) // 2                                       # 계산하면 그때 page-in
    before = pa.total_allocated_bytes()
    rd = ipc.open_file(pa.OSFile(str(p))).read_all()
    assert pa.total_allocated_bytes() - before >= t.nbytes                                   # 일반 read 는 전부 복사
    before = pa.total_allocated_bytes()
    pt = pq.read_table(pp)
    assert pa.total_allocated_bytes() - before >= t.nbytes                                   # Parquet 은 디코딩 결과를 새로 만든다 (mmap 해도 마찬가지)
    t_mm = elapsed(lambda: ipc.open_file(pa.memory_map(str(p))).read_all(), 3)
    t_rd = elapsed(lambda: ipc.open_file(pa.OSFile(str(p))).read_all(), 3)
    t_pq = elapsed(lambda: pq.read_table(pp), 3)
    assert t_mm < t_rd < t_pq                                                                 # 0.2 ms < 5 ms < 15 ms (2M 행)
    del mm, rd, pt


def test_zero_copy_boundaries_with_other_engines(t):
    one = pa.table({"x": np.arange(10)})
    addr = one["x"].chunk(0).buffers()[1].address
    pdf = pl.from_arrow(one)
    assert pdf["x"].to_arrow().buffers()[1].address == addr                                   # polars: 같은 버퍼 (Arrow C Data Interface)
    assert pa.table(pdf)["x"].chunk(0).buffers()[1].address == addr                           # 반대 방향도 (__arrow_c_stream__)
    assert hasattr(pdf, "__arrow_c_stream__") and hasattr(one["x"].chunk(0), "__arrow_c_array__")
    con = duckdb.connect()
    assert con.sql("select count(*), sum(id) from t").fetchall() == [(N, N * (N - 1) // 2)]   # DuckDB 는 Arrow 테이블을 그 자리에서 스캔
    back = con.sql("select id from t").to_arrow_table()
    assert back["id"].chunk(0).buffers()[1].address != t["id"].chunk(0).buffers()[1].address   # 결과는 DuckDB 가 새로 만든 벡터 → 복사
    sizes = [b.num_rows for b in con.sql("select id from t limit 20000").to_arrow_reader(6144)]
    assert sizes == [6144, 6144, 6144, 1568]                                                   # DuckDB 벡터 2048 의 배수로 흘러나온다
    arr = np.arange(10)
    assert pa.array(arr).buffers()[1].address == arr.ctypes.data                              # numpy → Arrow 도 zero-copy (01장)


def test_pandas_copies_unless_arrow_backed(t):
    df = t.to_pandas()
    assert {k: str(v) for k, v in df.dtypes.items()} == {"id": "int64", "v": "float64", "s": "str"}   # pandas 3: 문자열은 str dtype
    with pytest.raises(pa.ArrowException, match="Cannot do zero copy conversion into multi-column DataFrame block"):
        t.select(["id"]).to_pandas(zero_copy_only=True)                                        # 기본 블록 구조론 1 열도 복사
    dfa = t.to_pandas(types_mapper=pd.ArrowDtype)
    assert {k: str(v) for k, v in dfa.dtypes.items()} == {"id": "int64[pyarrow]", "v": "double[pyarrow]", "s": "string[pyarrow]"}
    back = pa.Table.from_pandas(dfa)
    assert back["id"].chunk(0).buffers()[1].address == t["id"].chunk(0).buffers()[1].address  # ArrowDtype 이면 왕복이 zero-copy
    assert back["s"].chunk(0).buffers()[2].address == t["s"].chunk(0).buffers()[2].address
