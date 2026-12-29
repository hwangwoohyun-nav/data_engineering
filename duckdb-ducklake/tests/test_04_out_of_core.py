"""notes/04-out-of-core.md 의 증거. memory_limit 아래서 정렬/조인/윈도우가 temp_directory 로 흘리는 것, 못 흘리는 집계의 OOM, 임시 디렉터리/실행 시간 한도, 스트리밍."""
from __future__ import annotations

import os
from pathlib import Path

import duckdb
import pytest

from conftest import one, profile, q

N = 10_000_000


@pytest.fixture(scope="module")
def parquet(tmp_path_factory) -> Path:
    """10M 행(i, 난수 r, md5 문자열 s) ≈ 메모리에서 1 GB, parquet 으로 420 MB."""
    p = tmp_path_factory.mktemp("data") / "big.parquet"
    duckdb.connect().execute(f"copy (select i, (random() * 1e9)::bigint as r, md5(i::varchar) as s from range({N}) r(i)) to '{p}' (format parquet)")
    return p


@pytest.fixture
def lim(con, tmp_path):
    """스레드 4, 스필은 tmp_path/spill 로."""
    spill = tmp_path / "spill"
    spill.mkdir()
    con.execute(f"set temp_directory = '{spill}'")
    con.execute("set threads = 4")
    def set_limit(mem: str):
        con.execute(f"set memory_limit = '{mem}'")
        return con
    set_limit.spill = spill
    return set_limit


def system(con, sql) -> dict:
    return profile(con, sql)["system"]


def test_memory_limit_settings(con, tmp_path):
    """memory_limit 기본 RAM 80 %, 2.0 은 백분율도 받는다. temp_directory 와 max_temp_directory_size(디스크 여유의 90 %) 기본값."""
    con.execute("set memory_limit = '60%'")
    gib = float(one(con, "select current_setting('memory_limit')").split()[0])
    total_gib = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30
    assert abs(gib / total_gib - 0.6) < 0.02
    with pytest.raises(duckdb.ParserException, match="Unknown unit for memory: '%'"):
        con.execute("set max_temp_directory_size = '90%'")                  # 이쪽은 절대값만
    assert one(con, "select current_setting('max_temp_directory_size')") == "90% of available disk space"   # RESET 뒤엔 절대값으로 보인다
    assert q(con, "select name, value from duckdb_settings() where name in ('max_execution_time', 'operator_memory_limit', 'preserve_insertion_order')") == [
        ("max_execution_time", "0"), ("operator_memory_limit", None), ("preserve_insertion_order", "true")]


def test_sort_spills_when_over_limit(lim, parquet, tmp_path):
    """1 GB 를 정렬하는데 memory_limit 512 MB: 정렬 run 을 temp_directory 에 흘린다(total_bytes_spilled > 0). 4 GB 면 스필 0."""
    con = lim("512MB")
    sql = f"copy (select * from read_parquet('{parquet}') order by r) to '{tmp_path}/sorted.parquet'"
    s = system(con, sql)
    assert s["total_bytes_spilled"] > 200 * 2**20 and s["peak_temp_dir_size"] > 200 * 2**20
    assert s["peak_buffer_memory"] <= 512 * 10**6 * 1.05
    assert os.listdir(lim.spill) == [f"duckdb_temp_{os.getpid()}_0_owner"]      # 끝나면 임시 파일은 지우고 소유 표식만 남는다
    assert q(con, "select * from duckdb_temporary_files()") == []
    assert one(con, f"select count(*) from read_parquet('{tmp_path}/sorted.parquet')") == N

    lim("4GB")
    s = system(con, sql)
    assert s["total_bytes_spilled"] == 0 and s["peak_buffer_memory"] > 1_000 * 10**6


def test_join_window_aggregate_spill(lim, parquet):
    """블로킹 연산자(해시 조인·윈도우·해시 집계) 도 한도를 넘으면 흘린다. 512 MB 에서는 셋 다 스필 0, 160 MB 에서는 셋 다 흘리고 피크는 한도 아래."""
    join = f"select count(*) from read_parquet('{parquet}') a join read_parquet('{parquet}') b on a.r = b.r"
    window = f"select max(rn) from (select row_number() over (order by r) as rn from read_parquet('{parquet}'))"
    agg = f"select count(*) from (select r, count(*), max(s) from read_parquet('{parquet}') group by r)"
    con = lim("512MB")
    assert all(system(con, sql)["total_bytes_spilled"] == 0 for sql in (join, window, agg))
    lim("160MB")
    for sql in (join, window, agg):
        s = system(con, sql)
        assert s["total_bytes_spilled"] > 0 and s["peak_buffer_memory"] <= 160 * 10**6 * 1.05, sql


def test_list_and_string_agg_cannot_spill(lim, parquet):
    """list()/string_agg() 처럼 결과를 한 덩어리로 쌓는 집계는 디스크로 못 흘린다 → OutOfMemoryException (해결책 안내가 같이 온다)."""
    con = lim("512MB")
    for agg in ["list(s)", "string_agg(s, ',')"]:
        with pytest.raises(duckdb.OutOfMemoryException, match="Out of Memory Error: failed to allocate") as e:
            con.execute(f"select len({agg}) from read_parquet('{parquet}')")
        assert "SET memory_limit" in str(e.value) and "preserve_insertion_order" in str(e.value)


def test_max_temp_directory_size_caps_spill(lim, parquet, tmp_path):
    con = lim("512MB")
    con.execute("set max_temp_directory_size = '50MB'")
    with pytest.raises(duckdb.OutOfMemoryException, match="failed to offload data block") as e:
        con.execute(f"copy (select * from read_parquet('{parquet}') order by r) to '{tmp_path}/x.parquet'")
    assert "max_temp_directory_size" in str(e.value)
    con.execute("reset max_temp_directory_size")
    assert one(con, "select current_setting('max_temp_directory_size')").endswith("GiB")


def test_max_execution_time(lim, parquet, tmp_path):
    """2.0 max_execution_time(ms): 넘으면 InterruptException. 0 이 무제한."""
    con = lim("512MB")
    con.execute("set max_execution_time = 100")
    with pytest.raises(duckdb.InterruptException, match="exceeded maximum execution time"):
        con.execute(f"copy (select * from read_parquet('{parquet}') order by r) to '{tmp_path}/x.parquet'")
    con.execute("set max_execution_time = 0")
    assert one(con, f"select count(*) from read_parquet('{parquet}')") == N


def test_streaming_result_does_not_need_whole_result_in_memory(lim, parquet):
    """결과 10M 행(≈1 GB) 을 256 MB 한도에서 to_arrow_reader 로 배치 단위로 소비한다. 결과를 통째로 모으지 않으니 가능하다."""
    con = lim("256MB")
    n = 0
    for batch in con.sql(f"select * from read_parquet('{parquet}')").to_arrow_reader(batch_size=100_000):
        n += batch.num_rows
    assert n == N
