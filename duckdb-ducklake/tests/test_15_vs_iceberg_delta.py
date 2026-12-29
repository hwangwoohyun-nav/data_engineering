"""notes/15-vs-iceberg-delta.md 의 증거. 같은 작업(1행 INSERT 50번 → 조회 → 스키마 변경 → UPDATE → 컴팩션) 을 DuckLake / Iceberg(REST) / Delta 에 DuckDB 2.0 으로 똑같이 수행하고
메타데이터 발자국, 계획 비용, 시간 여행/CDC API, 스키마 진화, 갱신 전략, 컴팩션, 상호운용을 나란히 비교한다. 한 모듈 안의 테스트는 순서대로 상태를 공유한다."""
from __future__ import annotations

import glob
import os
import time
import uuid
from pathlib import Path

import duckdb
import pytest
from deltalake import DeltaTable
from pyiceberg.catalog.rest import RestCatalog

from conftest import ICEBERG_WAREHOUSE, elapsed, iceberg_attach, one, q

N = 50


class Lakes:
    def __init__(self, con, root: Path, rest: str):
        self.con, self.root, self.rest = con, root, rest
        self.ns = f"cmp_{uuid.uuid4().hex[:6]}"
        con.execute("install ducklake; load ducklake; install delta; load delta")
        con.execute(f"attach 'ducklake:{root}/lake.ducklake' as lake (data_path '{root}/lakedata')")
        con.execute(f"attach 'ducklake:{root}/lakef.ducklake' as lakef (data_path '{root}/lakefdata')")
        con.execute("call lakef.set_option('data_inlining_row_limit', 0)")
        iceberg_attach(con, rest)
        con.execute(f"create schema ice.{self.ns}")
        con.execute(f"attach '{root}/delta' as dl (type delta)")
        self.tables = {"ducklake": "lake.t", "ducklake(no inline)": "lakef.t", "iceberg": f"ice.{self.ns}.t", "delta": "dl"}
        self.dirs = {"ducklake": root / "lakedata", "ducklake(no inline)": root / "lakefdata", "iceberg": ICEBERG_WAREHOUSE / self.ns / "t", "delta": root / "delta"}
        for name, t in self.tables.items():
            con.execute(f"create table {t if name != 'delta' else 'dl.dl'} (id bigint, v varchar)")

    def files(self, name: str, suffix: str = "") -> list[str]:
        return sorted(f for f in glob.glob(f"{self.dirs[name]}/**/*", recursive=True) if os.path.isfile(f) and f.endswith(suffix))

    def count(self, name: str) -> int:
        return one(self.con, f"select count(*) from {self.tables[name]}")


@pytest.fixture(scope="module")
def lakes(tmp_path_factory, iceberg_rest):
    con = duckdb.connect()
    L = Lakes(con, tmp_path_factory.mktemp("cmp"), iceberg_rest)
    yield L
    con.execute(f"drop table if exists ice.{L.ns}.t")
    con.execute(f"drop schema if exists ice.{L.ns}")


def test_small_commits_metadata_footprint(lakes):
    """1행 INSERT 50번. Iceberg 는 커밋마다 metadata.json + manifest list + manifest + parquet(4 파일), Delta 는 json + parquet(2 파일), DuckLake 는 카탈로그 행뿐(인라인) 이거나 parquet 1개."""
    L = lakes
    secs = {}
    for name, t in L.tables.items():
        t0 = time.perf_counter()
        for i in range(N):
            L.con.execute(f"insert into {t} values ({i}, 'v{i}')")
        secs[name] = time.perf_counter() - t0
    assert all(L.count(n) == N for n in L.tables)
    assert L.files("ducklake") == []
    assert len(L.files("ducklake(no inline)")) == N
    ice = L.files("iceberg")
    assert len(ice) == 4 * N + 1 and sum(f.endswith(".metadata.json") for f in ice) == N + 1 and sum(f.endswith(".parquet") for f in ice) == N
    assert len(L.files("delta")) == 2 * N + 1 and len(L.files("delta", ".json")) == N + 1
    assert os.path.getsize(sorted(L.files("iceberg", ".metadata.json"))[-1]) > 40_000          # metadata.json 은 스냅샷 이력을 전부 품어 커밋마다 커진다
    assert one(L.con, "select count(*) from lake.snapshots()") == N + 2 and one(L.con, f"select count(*) from iceberg_snapshots({L.tables['iceberg']})") == N
    assert secs["ducklake"] < secs["iceberg"]                                                    # 로컬이라 작지만 REST 왕복 + 파일 4개 쓰기가 더 든다


def test_query_planning_cost_after_many_commits(lakes):
    """같은 50행을 읽는 데 DuckLake 는 카탈로그 SQL 한 번, Iceberg 는 metadata.json→manifest list→manifest 50개, Delta 는 json 51개 재생(체크포인트 없음)."""
    L = lakes
    ms = {n: elapsed(lambda t=t: L.con.sql(f"select sum(id) from {t}").fetchall(), repeat=5) * 1000 for n, t in L.tables.items()}
    assert ms["ducklake"] < ms["delta"] and ms["ducklake(no inline)"] < ms["delta"], ms
    assert ms["iceberg"] < ms["delta"], ms


def test_time_travel_and_change_feed_apis(lakes):
    L = lakes
    assert one(L.con, "select count(*) from lake.t at (version => 11)") == 10                        # 스냅샷 0 schema, 1 table, 2.. insert
    ts = one(L.con, "select snapshot_time from lake.snapshots() where snapshot_id = 11")
    assert one(L.con, f"select count(*) from lake.t at (timestamp => '{ts}'::timestamptz)") == 10          # AT 절엔 서브쿼리를 못 쓴다
    assert q(L.con, "select count(*), min(change_type) from lake.table_changes('t', 2, 11)") == [(10, "insert")]
    snaps = q(L.con, f"select snapshot_id from iceberg_snapshots({L.tables['iceberg']}) order by sequence_number")
    assert one(L.con, f"select count(*) from {L.tables['iceberg']} at (version => {snaps[9][0]})") == 10
    assert one(L.con, f"select count(*) from {L.tables['iceberg']} at (timestamp => now())") == N
    assert one(L.con, "select count(*) from dl at (version => 10)") == 10 and one(L.con, f"select count(*) from delta_scan('{L.dirs['delta']}', version => 10)") == 10
    with pytest.raises(duckdb.Error):                                                               # Iceberg/Delta 엔 table_changes 류 CDC 함수가 없다
        L.con.execute(f"select * from iceberg_table_changes({L.tables['iceberg']}, 1, 2)").fetchall()


def test_schema_evolution_support(lakes):
    L = lakes
    L.con.execute("alter table lake.t add column w int default 7")
    L.con.execute(f"alter table {L.tables['iceberg']} add column w int")
    assert q(L.con, "select w from lake.t where id = 1") == [(7,)] and q(L.con, f"select w from {L.tables['iceberg']} where id = 1") == [(None,)]    # Iceberg 는 DEFAULT 없이 NULL
    with pytest.raises(duckdb.NotImplementedException, match="do not support altering"):
        L.con.execute("alter table dl.dl add column w int")


def test_update_strategies(lakes):
    """UPDATE 1행: Iceberg(merge-on-read) 는 새 데이터 파일 + positional delete 파일, DuckLake 는 카탈로그 인라인(또는 delete 파일), Delta 는 DuckDB 로 불가 → deltalake 가 copy-on-write 로 파일을 다시 쓴다."""
    L = lakes
    before = {n: len(L.files(n, ".parquet")) for n in L.tables}
    L.con.execute("update lake.t set v = 'u' where id = 1")
    L.con.execute("update lakef.t set v = 'u' where id = 1")
    L.con.execute(f"update {L.tables['iceberg']} set v = 'u' where id = 1")
    with pytest.raises(duckdb.BinderException, match="Can only update base table"):
        L.con.execute("update dl set v = 'u' where id = 1")
    DeltaTable(L.dirs["delta"]).update(predicate="id = 1", updates={"v": "'u'"})
    after = {n: len(L.files(n, ".parquet")) for n in L.tables}
    assert after["ducklake"] - before["ducklake"] == 0                                                 # 인라인
    assert after["ducklake(no inline)"] - before["ducklake(no inline)"] == 1 and len(L.files("ducklake(no inline)", "-delete.parquet")) == 0      # 새 행은 새 파일, 1행짜리 옛 파일은 통째로 end_snapshot (delete 파일 불필요)
    assert q(L.con, "select count(*), sum(record_count) from __ducklake_metadata_lakef.ducklake_data_file where end_snapshot is null") == [(N, N)]
    assert after["iceberg"] - before["iceberg"] == 2 and len(L.files("iceberg", "-deletes.parquet")) == 1
    assert after["delta"] - before["delta"] == 1 and next(iter(DeltaTable(L.dirs["delta"]).history()))["operation"] == "UPDATE"
    assert all(q(L.con, f"select v from {t} where id = 1") == [("u",)] for t in L.tables.values()) and all(L.count(n) == N for n in L.tables)


def test_compaction_paths(lakes):
    """작은 파일 50개: DuckLake 는 merge_adjacent_files 로 1개, Iceberg 는 iceberg_rewrite_data_files 로 1개(옛 파일은 만료 전까지 디스크에), Delta 는 DuckDB 에 데이터 컴팩션이 없다(CHECKPOINT 는 로그만)."""
    L = lakes
    assert q(L.con, "call ducklake_merge_adjacent_files('lakef')") == [("main", "t", N, 1)]            # 살아 있는 1행 파일 50개 → 1개
    assert one(L.con, "select count(*) from ducklake_list_files('lakef', 't')") == 1 and L.count("ducklake(no inline)") == N
    r = q(L.con, f"call iceberg_rewrite_data_files('{L.tables['iceberg']}', min_input_files => 2)")
    assert len(r) == 1 and r[0][0] == N + 1 and r[0][1] == 1                                            # (rewritten_data_files_count, added_data_files_count, ...)
    assert one(L.con, f"select count(*) from iceberg_files({L.tables['iceberg']}) where content = 0") == 1 and L.count("iceberg") == N
    assert len(L.files("iceberg", ".parquet")) >= N + 2                                                  # 옛 파일은 expire/cleanup 전까지 남는다
    L.con.execute("checkpoint dl")
    assert len(L.files("delta", ".checkpoint.parquet")) == 1 and len(L.files("delta", ".parquet")) > N        # 데이터 파일 수는 그대로


def test_interoperability(lakes):
    """Iceberg 는 pyiceberg, Delta 는 deltalake 가 그대로 읽는다. DuckLake 는 전용 리더가 없지만 데이터는 평범한 parquet 이고 카탈로그는 평범한 SQL 테이블이라 둘을 합치면 어디서든 재구성할 수 있다."""
    L = lakes
    t = RestCatalog("r", uri=L.rest).load_table(f"{L.ns}.t")
    assert len(t.scan().to_arrow()) == N and t.metadata.format_version == 2
    assert DeltaTable(L.dirs["delta"]).to_pyarrow_table(engine="datafusion").num_rows == N
    import sqlite3
    live = q(L.con, "select path from __ducklake_metadata_lakef.ducklake_data_file where end_snapshot is null")
    assert len(live) == 1 and one(L.con, f"select count(*) from read_parquet('{L.dirs['ducklake(no inline)']}/main/t/{live[0][0]}')") == N
    with pytest.raises(sqlite3.DatabaseError):                                                          # DuckDB 파일 카탈로그는 sqlite 가 못 연다 (SQLite/PostgreSQL 카탈로그면 가능, 14장)
        sqlite3.connect(L.root / "lakef.ducklake").execute("select 1 from ducklake_snapshot").fetchall()
