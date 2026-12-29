"""notes/12-ducklake-basics.md 의 증거. DuckLake = 메타데이터는 SQL DB(여기선 DuckDB 파일), 데이터는 parquet. 모든 문장이 스냅샷, 시간 여행/변경 조회,
작은 INSERT 는 카탈로그에 인라인, 파일 통계로 프루닝, 삭제는 delete 파일(또는 인라인), 스키마 진화는 메타데이터만 바뀐다."""
from __future__ import annotations

import glob
import os
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest

from conftest import ducklake_attach, one, operators, profile, q

M = "__ducklake_metadata_lake"      # ATTACH 가 같은 연결에 숨겨 붙이는 메타데이터 DB (information_schema 엔 안 보이지만 직접 조회는 된다)


@pytest.fixture
def lake(con, tmp_path: Path):
    cat, data = ducklake_attach(con, tmp_path)
    return con, cat, data


def files(data: Path) -> list[str]:
    return sorted(os.path.relpath(f, data) for f in glob.glob(f"{data}/**/*", recursive=True) if os.path.isfile(f))


def test_attach_creates_catalog_db_and_metadata_tables(lake):
    con, cat, data = lake
    assert cat.exists() and q(con, "select type from duckdb_databases() where database_name = 'lake'") == [("ducklake",)]
    assert q(con, f"select key, value from {M}.ducklake_metadata where key in ('version', 'data_path', 'encrypted') order by 1") == [("data_path", f"{data}/"), ("encrypted", "false"), ("version", "1.1")]
    assert dict(q(con, "select option_name, value from lake.options()"))["version"] == "1.1"
    assert q(con, "select catalog_type from ducklake_settings('lake')") == [("duckdb",)]
    assert q(con, f"select snapshot_id, changes_made from {M}.ducklake_snapshot_changes") == [(0, 'created_schema:"main"')]
    assert one(con, f"select count(*) from information_schema.tables where table_catalog = '{M}'") == 0         # 숨겨진 DB
    for t in ["ducklake_snapshot", "ducklake_table", "ducklake_column", "ducklake_data_file", "ducklake_delete_file", "ducklake_file_column_stats", "ducklake_table_stats", "ducklake_inlined_data_tables"]:
        con.execute(f"select * from {M}.{t}")


def test_every_statement_is_a_snapshot_with_time_travel_and_changes(lake):
    con, cat, data = lake
    con.execute("create table lake.t (id bigint, v varchar)")
    con.execute("insert into lake.t select range, 'v' || range from range(5)")
    con.execute("insert into lake.t select range, 'v' || range from range(100, 200)")
    con.execute("update lake.t set v = 'upd' where id = 1")
    con.execute("delete from lake.t where id in (100, 101)")
    assert q(con, f"select snapshot_id, changes_made from {M}.ducklake_snapshot_changes order by 1") == [
        (0, 'created_schema:"main"'), (1, 'created_table:"main"."t"'), (2, "inlined_insert:1"), (3, "inserted_into_table:1"),
        (4, "inlined_insert:1,inlined_delete:1"), (5, "inlined_delete:1")]
    assert q(con, "select snapshot_id, schema_version, changes from lake.snapshots() where snapshot_id in (1, 3)") == [(1, 1, {"tables_created": ["main.t"]}), (3, 1, {"tables_inserted_into": ["1"]})]
    assert [one(con, f"select count(*) from lake.t at (version => {v})") for v in range(1, 6)] == [0, 5, 105, 105, 103]
    ts = one(con, "select snapshot_time from lake.snapshots() where snapshot_id = 3")
    assert one(con, f"select count(*) from lake.t at (timestamp => '{ts}'::timestamptz)") == 105
    assert q(con, "select snapshot_id, change_type, id, v from lake.table_changes('t', 4, 5) order by snapshot_id, change_type, id") == [
        (4, "update_postimage", 1, "upd"), (4, "update_preimage", 1, "v1"), (5, "delete", 100, "v100"), (5, "delete", 101, "v101")]
    assert q(con, "select id from lake.table_insertions('t', 4, 5)") == [(1,)] and q(con, "select id from lake.table_deletions('t', 5, 5) order by 1") == [(100,), (101,)]
    with pytest.raises(duckdb.Error):
        con.execute("select count(*) from lake.t at (version => 99)").fetchall()


def test_small_writes_are_inlined_in_catalog_until_flushed(lake):
    """기본 data_inlining_row_limit=10: 5행 INSERT 는 parquet 없이 카탈로그 테이블 ducklake_inlined_data_<table>_<schema> 에 들어간다(행마다 begin/end snapshot).
    UPDATE 는 옛 행의 end_snapshot 을 닫고 새 행을 추가. 100행은 parquet. flush 하면 parquet + delete 파일로 내려간다."""
    con, cat, data = lake
    con.execute("create table lake.t (id bigint, v varchar)")
    con.execute("insert into lake.t select range, 'v' || range from range(5)")
    assert files(data) == []
    assert q(con, f"select table_id, table_name, schema_version from {M}.ducklake_inlined_data_tables") == [(1, "ducklake_inlined_data_1_1", 1)]
    con.execute("update lake.t set v = 'upd' where id = 1")
    rows = q(con, f"select _ducklake_row_id, _ducklake_begin_snapshot, _ducklake_end_snapshot, id, v from {M}.ducklake_inlined_data_1_1 order by 1, 2")
    assert rows == [(0, 2, None, 0, "v0"), (1, 2, 3, 1, "v1"), (1, 3, None, 1, "upd"), (2, 2, None, 2, "v2"), (3, 2, None, 3, "v3"), (4, 2, None, 4, "v4")]
    con.execute("insert into lake.t select range, 'v' || range from range(100, 200)")
    con.execute("delete from lake.t where id in (100, 101)")                          # 파일 안 행의 삭제도 작으면 인라인된다
    assert len(files(data)) == 1 and files(data)[0].startswith("main/t/ducklake-") and files(data)[0].endswith(".parquet")
    assert q(con, f"select changes_made from {M}.ducklake_snapshot_changes where snapshot_id = 5") == [("inlined_delete:1",)]
    assert one(con, f"select count(*) from {M}.ducklake_delete_file") == 0
    f = data / files(data)[0]
    assert [(fld.name, fld.metadata[b"PARQUET:field_id"]) for fld in pq.read_schema(f)] == [("id", b"1"), ("v", b"2")]      # 평범한 parquet + field id
    assert one(con, f"select count(*) from read_parquet('{f}')") == 100                 # 삭제 전 원본 그대로 (merge-on-read)
    scan = operators(profile(con, "select sum(id) from lake.t"), "SCAN")[0]
    assert scan["extra_info"]["Total Files Read"] == "1" and scan["extra_info"]["Inlined Tables Read"] == "1" and scan["intermediate_rows"] == 103
    assert q(con, "call ducklake_flush_inlined_data('lake')") == [("main", "t", 6)]
    fs = files(data)
    assert len(fs) == 4 and sum(f.endswith("-delete.parquet") for f in fs) == 2          # 인라인 5행 → 파일, 인라인 삭제 2개 → delete 파일 2개(파일별)
    assert q(con, f"select data_file_id, delete_count from {M}.ducklake_delete_file order by 1") == [(2, 2), (3, 1)]          # 데이터/delete 파일이 id 하나를 공유: 100행 파일 2, flush 된 6행 파일 3, delete 파일 4·5
    dfile = [f for f in fs if f.endswith("-delete.parquet")][0]
    assert [fld.name for fld in pq.read_schema(data / dfile)] == ["file_path", "pos", "_ducklake_internal_snapshot_id"]
    assert one(con, "select count(*) from lake.t") == 103


def test_file_stats_prune_and_delete_files(lake):
    con, cat, data = lake
    con.execute("create table lake.t (id bigint, v varchar)")
    for lo in (0, 1000, 2000):
        con.execute(f"insert into lake.t select range, 'v' || range from range({lo}, {lo + 1000})")
    assert q(con, f"select data_file_id, begin_snapshot, end_snapshot, record_count, row_id_start from {M}.ducklake_data_file order by 1") == [(0, 2, None, 1000, 0), (1, 3, None, 1000, 1000), (2, 4, None, 1000, 2000)]
    assert q(con, f"select data_file_id, min_value, max_value from {M}.ducklake_file_column_stats where column_id = 1 order by 1") == [(0, "0", "999"), (1, "1000", "1999"), (2, "2000", "2999")]
    assert q(con, f"select record_count, next_row_id from {M}.ducklake_table_stats") == [(3000, 3000)]
    assert q(con, f"select column_id, min_value, max_value from {M}.ducklake_table_column_stats order by 1") == [(1, "0", "2999"), (2, "v0", "v999")]
    scan = operators(profile(con, "select sum(id) from lake.t where id between 1500 and 1600"), "SCAN")[0]
    assert scan["extra_info"]["Total Files Read"] == "1" and scan["intermediate_rows"] == 101          # 파일 통계로 2개 skip
    assert q(con, "select count(*) from ducklake_list_files('lake', 't')") == [(3,)]
    con.execute("delete from lake.t where id between 1000 and 1499")
    assert q(con, f"select data_file_id, delete_count from {M}.ducklake_delete_file") == [(1, 500)]
    assert q(con, "select data_file[-8:], delete_file is not null from ducklake_list_files('lake', 't') order by 1") == q(con, f"select right(path, 8), data_file_id = 1 from {M}.ducklake_data_file order by 1")
    dfile = glob.glob(f"{data}/**/*-delete.parquet", recursive=True)[0]
    assert q(con, f"select min(pos), max(pos), count(*) from read_parquet('{dfile}')") == [(0, 499, 500)]
    assert one(con, "select count(*) from lake.t") == 2500 and one(con, "select count(*) from lake.t at (version => 4)") == 3000
    assert len(glob.glob(f"{data}/**/*.parquet", recursive=True)) == 4                  # 데이터 파일은 그대로 (merge-on-read)


def test_schema_evolution_is_metadata_only(lake):
    con, cat, data = lake
    con.execute("create table lake.t (id bigint, v varchar)")
    con.execute("insert into lake.t select range, 'v' || range from range(100)")
    before = files(data)
    con.execute("alter table lake.t add column w int default 7")
    con.execute("alter table lake.t rename column v to name")
    con.execute("alter table lake.t alter column w type bigint")                        # 넓히기만 허용
    for sql in ["alter table lake.t alter column w type varchar", "alter table lake.t alter column w type int"]:
        with pytest.raises(duckdb.CatalogException, match="only widening type promotions are allowed"):
            con.execute(sql)
    assert files(data) == before                                                        # 파일을 다시 쓰지 않았다
    assert q(con, "select * from lake.t where id = 1") == [(1, "v1", 7)]                 # 옛 파일 행에 initial_default 가 채워진다
    cols = q(con, f"select column_id, begin_snapshot, end_snapshot, column_name, column_type, initial_default from {M}.ducklake_column order by column_id, begin_snapshot")
    assert cols == [(1, 1, None, "id", "int64", None), (2, 1, 4, "v", "varchar", None), (2, 4, None, "name", "varchar", None), (3, 3, 5, "w", "int32", "7"), (3, 5, None, "w", "int64", "7")]
    assert q(con, f"select begin_snapshot, schema_version from {M}.ducklake_schema_versions order by 1") == [(1, 1), (3, 2), (4, 3), (5, 4)]
    con.execute("alter table lake.t drop column w")
    con.execute("alter table lake.t add column w bigint")
    assert q(con, "select * from lake.t where id = 1") == [(1, "v1", None)]              # 같은 이름이라도 새 column_id → 옛 값 안 보임 (Iceberg 의 field id 와 같다)
    assert q(con, f"select column_id, begin_snapshot, end_snapshot from {M}.ducklake_column where column_name = 'w' order by 1, 2") == [(3, 3, 5), (3, 5, 6), (4, 7, None)]
    assert one(con, "select w from lake.t at (version => 5) where id = 1") == 7            # 옛 스냅샷은 옛 스키마로 읽는다
