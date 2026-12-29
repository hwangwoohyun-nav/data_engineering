"""공용 픽스처/헬퍼. 서버 없음: 모든 장은 메모리(BytesIO) 또는 pytest tmp_path 에 파일을 만든다."""
from __future__ import annotations

import io
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = Path(__file__).resolve().parent.parent


def write(table: pa.Table, **kwargs) -> bytes:
    """parquet 바이트를 메모리에 만든다 (파일을 거치지 않는다)."""
    buf = io.BytesIO()
    pq.write_table(table, buf, **kwargs)
    return buf.getvalue()


def read(data: bytes, **kwargs) -> pa.Table:
    return pq.read_table(io.BytesIO(data), **kwargs)


def pfile(data: bytes, **kwargs) -> pq.ParquetFile:
    return pq.ParquetFile(io.BytesIO(data), **kwargs)


def rows(n: int, start: int = 0, **extra) -> pa.Table:
    """id(int64, 0..n-1)/name(string) + extra 열."""
    ids = list(range(start, start + n))
    return pa.table({"id": ids, "name": [f"n{i}" for i in ids], **extra})


class ReadTracker(io.RawIOBase):
    """읽기 호출을 기록하는 파일 객체. pa.PythonFile 로 감싸 pyarrow 에 넘기면 어느 바이트 범위를 읽었는지 보인다."""

    def __init__(self, data: bytes):
        self.data = data
        self.pos = 0
        self.reads: list[tuple[int, int]] = []   # (offset, length)

    def readable(self):
        return True

    def seekable(self):
        return True

    def seek(self, offset, whence=0):
        self.pos = {0: offset, 1: self.pos + offset, 2: len(self.data) + offset}[whence]
        return self.pos

    def tell(self):
        return self.pos

    def readinto(self, b):
        n = min(len(b), len(self.data) - self.pos)
        b[:n] = self.data[self.pos:self.pos + n]
        self.reads.append((self.pos, n))
        self.pos += n
        return n

    def size(self):
        return len(self.data)

    @property
    def bytes_read(self) -> int:
        return sum(n for _, n in self.reads)

    def ranges(self) -> list[tuple[int, int]]:
        """(start, end) 로 정렬한 읽기 범위."""
        return sorted((o, o + n) for o, n in self.reads)

    def touched(self, start: int, end: int) -> bool:
        """[start, end) 와 겹치는 읽기가 있었나."""
        return any(o < end and o + n > start for o, n in self.reads)


def tracked(data: bytes) -> tuple[pa.PythonFile, ReadTracker]:
    tr = ReadTracker(data)
    return pa.PythonFile(tr, mode="r"), tr


def elapsed(fn, repeat: int = 1) -> float:
    """fn 을 repeat 번 돌린 최소 시간(초)."""
    best = float("inf")
    for _ in range(repeat):
        t0 = time.perf_counter()
        fn()
        best = min(best, time.perf_counter() - t0)
    return best


@pytest.fixture
def out_dir(tmp_path: Path) -> Path:
    d = tmp_path / "out"
    d.mkdir()
    return d


# ---- DuckDB 가 읽은 바이트: EXPLAIN ANALYZE 요약의 "Data Read" ----
import re


def duckdb_data_read(con, sql: str) -> tuple[int, str]:
    """(읽은 바이트 수(대략, 1000 단위), 계획 문자열). 'Data Read: 200.7 kB' 를 파싱한다."""
    plan = con.execute("explain analyze " + sql).fetchall()[0][1]
    m = re.search(r"Data Read:\s+([\d.]+)\s*([kMG]?i?B)", plan)
    assert m, plan
    unit = {"B": 1, "kB": 1000, "KiB": 1024, "MB": 1000**2, "MiB": 1024**2, "GB": 1000**3, "GiB": 1024**3}[m.group(2)]
    return int(float(m.group(1)) * unit), plan
