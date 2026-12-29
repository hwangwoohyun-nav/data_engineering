"""notes/10-iceberg.md 의 증거. pyiceberg 가 만든 테이블을 iceberg_scan 으로 읽기(metadata.json 경로/version-hint/버전 추측), 시간 여행, 메타데이터 함수,
manifest 통계로 파일 프루닝, field id 기반 스키마 진화, COPY TO (FORMAT iceberg), REST 카탈로그 ATTACH 로 쓰기(merge-on-read) 와 pyiceberg 상호운용."""
from __future__ import annotations

import glob
import json
import os
import uuid
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.types import IntegerType

from conftest import ICEBERG_WAREHOUSE, iceberg_attach, one, operators, profile, q


@pytest.fixture(scope="module")
def table(tmp_path_factory):
    """pyiceberg(SqlCatalog, sqlite + file://) 로 만든 테이블: append 3행 → append 2행 → delete id=2 → add column w. (경로, 최신 metadata.json, pyiceberg Table)"""
    d = tmp_path_factory.mktemp("ice")
    wh = d / "wh"; wh.mkdir()
    cat = SqlCatalog("c", uri=f"sqlite:///{d}/cat.db", warehouse=f"file://{wh}")
    cat.create_namespace("ns")
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("v", pa.string())])
    t = cat.create_table("ns.t", schema=schema)
    t.append(pa.table({"id": pa.array([1, 2, 3], pa.int64()), "v": ["a", "b", "c"]}).cast(t.schema().as_arrow()))
    t.append(pa.table({"id": pa.array([4, 5], pa.int64()), "v": ["d", "e"]}).cast(t.schema().as_arrow()))
    t = cat.load_table("ns.t"); t.delete("id = 2")
    t = cat.load_table("ns.t")
    with t.update_schema() as u:
        u.add_column("w", IntegerType())
    t = cat.load_table("ns.t")
    loc = wh / "ns" / "t"
    return loc, sorted(glob.glob(f"{loc}/metadata/*.metadata.json"))[-1], t, cat


@pytest.fixture
def ice(con):
    con.execute("INSTALL iceberg; LOAD iceberg")
    return con


def test_scan_needs_metadata_json_or_version_hint(ice, table):
    """디렉터리만 주면 version-hint.text 가 없어 거부한다(안전). metadata.json 경로를 직접 주거나 unsafe_enable_version_guessing 을 켠다. 삭제된 2 는 없고 새 열 w 는 NULL."""
    loc, mj, t, _ = table
    with pytest.raises(duckdb.Error, match="No version was provided and no version-hint could be found"):
        ice.execute(f"select * from iceberg_scan('{loc}')").fetchall()
    assert q(ice, f"select * from iceberg_scan('{mj}') order by id") == [(1, "a", None), (3, "c", None), (4, "d", None), (5, "e", None)]
    assert q(ice, f"select column_name, column_type from (describe select * from iceberg_scan('{mj}'))") == [("id", "BIGINT"), ("v", "VARCHAR"), ("w", "INTEGER")]
    ice.execute("set unsafe_enable_version_guessing = true")
    assert one(ice, f"select count(*) from iceberg_scan('{loc}')") == 4                # 사전순 마지막 metadata.json 을 고른다


def test_metadata_functions_and_time_travel(ice, table):
    loc, mj, t, _ = table
    snaps = [s.snapshot_id for s in t.snapshots()]
    assert [s.summary.operation.value for s in t.snapshots()] == ["append", "append", "overwrite"]
    assert q(ice, f"select sequence_number, snapshot_id from iceberg_snapshots('{mj}') order by 1") == [(1, snaps[0]), (2, snaps[1]), (3, snaps[2])]
    # 최신 스냅샷의 manifest 항목: delete 는 (행 1개 지운) 파일을 통째로 DELETED 하고 남은 2행을 새 파일로 ADDED (pyiceberg 의 copy-on-write)
    meta = q(ice, f"select status, content, record_count from iceberg_metadata('{mj}') order by manifest_path, file_path")
    assert sorted(meta) == [("ADDED", "DATA", 2), ("ADDED", "DATA", 2), ("DELETED", "DATA", 3)]
    assert q(ice, f"select record_count, file_format from iceberg_files('{mj}') order by 1") == [(2, "PARQUET"), (2, "PARQUET")]
    stats = q(ice, f"select status, lower_bound, upper_bound from iceberg_column_stats('{mj}') where column_name = 'id' order by status, lower_bound")
    assert stats == [("ADDED", "1", "3"), ("ADDED", "4", "5"), ("DELETED", "1", "3")]      # 최신 manifest 들의 항목이라 DELETED 파일 통계도 보인다
    assert q(ice, f"select count(*) from iceberg_scan('{mj}', snapshot_from_id => {snaps[0]})") == [(3,)]
    assert q(ice, f"select count(*) from iceberg_scan('{mj}', snapshot_from_id => {snaps[1]})") == [(5,)]
    assert q(ice, f"select count(*) from iceberg_scan('{mj}', snapshot_from_timestamp => epoch_ms({t.snapshots()[1].timestamp_ms}))") == [(5,)]


def test_filter_pushdown_prunes_files_from_manifest_bounds(ice, table):
    """manifest 의 lower/upper_bounds 로 parquet 을 열기 전에 파일을 거른다 (Total Files Read 1/2). parquet-arrow 14장에서 본 것을 DuckDB 가 그대로 쓴다."""
    loc, mj, _, _ = table
    scan = [n for n in operators(profile(ice, f"select count(*) from iceberg_scan('{mj}') where id > 3")) if n["type"] == "TABLE_SCAN"][0]
    assert scan["extra_info"]["Function"] == "ICEBERG_SCAN" and scan["extra_info"]["Total Files Read"] == "1" and scan["extra_info"]["Filters"] == "(id > 3)"
    assert scan["intermediate_rows"] == 2
    scan = [n for n in operators(profile(ice, f"select count(*) from iceberg_scan('{mj}') where v = 'a'")) if n["type"] == "TABLE_SCAN"][0]
    assert scan["extra_info"]["Total Files Read"] == "1"
    assert operators(profile(ice, f"select count(*) from iceberg_scan('{mj}')"), "SCAN") == []      # 필터 없는 count(*) 는 manifest 의 record_count 로 답한다 (스캔 연산자 없음)
    scan = [n for n in operators(profile(ice, f"select sum(id) from iceberg_scan('{mj}')")) if n["type"] == "TABLE_SCAN"][0]
    assert scan["extra_info"]["Total Files Read"] == "2"


def test_schema_evolution_is_by_field_id(ice, table):
    """rename 은 옛 파일을 새 이름으로 읽고, 열을 지웠다 같은 이름으로 다시 추가하면 새 field id 라 옛 값이 안 보인다."""
    loc, _, t, cat = table
    with t.update_schema() as u:
        u.rename_column("v", "name")
    t = cat.load_table("ns.t")
    t.append(pa.table({"id": pa.array([6], pa.int64()), "name": ["f"], "w": pa.array([7], pa.int32())}).cast(t.schema().as_arrow()))
    t = cat.load_table("ns.t")
    with t.update_schema() as u:
        u.delete_column("w")
    t = cat.load_table("ns.t")
    with t.update_schema() as u:
        u.add_column("w", IntegerType())
    mj = sorted(glob.glob(f"{loc}/metadata/*.metadata.json"))[-1]
    assert q(ice, f"select column_name from (describe select * from iceberg_scan('{mj}'))") == [("id",), ("name",), ("w",)]
    assert q(ice, f"select name, w from iceberg_scan('{mj}') where id in (1, 6) order by id") == [("a", None), ("f", None)]     # 옛 w=7 은 field id 3, 새 w 는 4
    assert q(ice, f"select schema_id, name, field_id, is_current from iceberg_schemas('{mj}') where name = 'w' order by schema_id") == [(1, "w", 3, False), (2, "w", 3, False), (4, "w", 4, True)]


def test_copy_to_format_iceberg_creates_table_without_catalog(ice, tmp_path: Path):
    """2.0: COPY ... TO dir (FORMAT iceberg) 는 카탈로그 없이 v2 테이블(data/ + metadata/ + version-hint.text) 을 만든다. 새 테이블만: 같은 위치에 또 하면 오류. pyiceberg 는 register_table 로 받는다."""
    out = tmp_path / "out"
    ice.execute(f"copy (select range as id, 'v' || range as v from range(5)) to '{out}' (format iceberg)")
    files = sorted(os.path.relpath(p, out) for p in glob.glob(f"{out}/**/*", recursive=True) if os.path.isfile(p))
    assert [f.split("/")[0] for f in files] == ["data", "metadata", "metadata", "metadata", "metadata"] and files[-1] == "metadata/version-hint.text"
    mj = glob.glob(f"{out}/metadata/*.metadata.json")[0]
    assert json.load(open(mj))["format-version"] == 2
    assert one(ice, f"select count(*) from iceberg_scan('{out}')") == 5                 # version-hint 가 있으니 디렉터리로 읽힌다
    with pytest.raises(duckdb.IOException, match="only creates new tables"):
        ice.execute(f"copy (select 9 as id, 'z' as v) to '{out}' (format iceberg)")
    cat = SqlCatalog("c", uri=f"sqlite:///{tmp_path}/cat.db", warehouse=f"file://{tmp_path}/wh")
    cat.create_namespace("ns")
    assert cat.register_table("ns.out", mj).scan().to_arrow().num_rows == 5


def test_rest_catalog_writes_merge_on_read_and_pyiceberg_reads(ice, iceberg_rest):
    """ATTACH (TYPE iceberg, AUTHORIZATION_TYPE none) 뒤 CREATE/INSERT/UPDATE/DELETE/MERGE. UPDATE/DELETE 는 positional delete 파일(merge-on-read). AT (VERSION =>), rollback, pyiceberg RestCatalog 가 같은 결과."""
    from pyiceberg.catalog.rest import RestCatalog
    iceberg_attach(ice, iceberg_rest)
    ns = f"learn_{uuid.uuid4().hex[:8]}"
    ice.execute(f"create schema ice.{ns}")
    try:
        ice.execute(f"create table ice.{ns}.ev (id bigint, v varchar)")
        ice.execute(f"insert into ice.{ns}.ev select range, 'v' || range from range(10)")
        ice.execute(f"update ice.{ns}.ev set v = 'upd' where id = 3")
        ice.execute(f"delete from ice.{ns}.ev where id in (7, 8)")
        ice.execute(f"merge into ice.{ns}.ev as t using (select 3 as id, 'm' as v union all select 99, 'new') as s on t.id = s.id "
                    "when matched then update set v = s.v when not matched then insert (id, v) values (s.id, s.v)")
        assert q(ice, f"select id, v from ice.{ns}.ev where id in (3, 7, 99) order by 1") == [(3, "m"), (99, "new")] and one(ice, f"select count(*) from ice.{ns}.ev") == 9
        files = q(ice, f"select content, record_count from iceberg_files(ice.{ns}.ev) order by 1, 2")
        assert files == [(0, 1), (0, 1), (0, 1), (0, 10), (1, 1), (1, 1), (1, 2)]       # 데이터 4 (10 + update 1 + merge update 1 + merge insert 1), positional delete 3 (update 1, delete 2, merge 1)
        snaps = q(ice, f"select snapshot_id from iceberg_snapshots(ice.{ns}.ev) order by sequence_number")
        assert len(snaps) == 4
        assert one(ice, f"select count(*) from ice.{ns}.ev at (version => {snaps[0][0]})") == 10
        assert q(ice, f"select name, type, snapshot_id from iceberg_refs(ice.{ns}.ev)") == [("main", "BRANCH", snaps[-1][0])]
        assert dict(q(ice, f"select * from iceberg_table_properties(ice.{ns}.ev)"))["write.parquet.compression-codec"] == "zstd"
        wh_files = sorted(os.path.relpath(p, ICEBERG_WAREHOUSE) for p in glob.glob(f"{ICEBERG_WAREHOUSE}/{ns}/ev/data/*"))
        assert len(wh_files) == 7 and sum(f.endswith("-deletes.parquet") for f in wh_files) == 3
        # pyiceberg 도 같은 카탈로그에서 같은 행을 읽는다 (positional delete 적용)
        t = RestCatalog("r", uri=iceberg_rest).load_table(f"{ns}.ev")
        assert t.metadata.format_version == 2 and sorted(t.scan().to_arrow().column("id").to_pylist()) == [0, 1, 2, 3, 4, 5, 6, 9, 99]
        assert q(ice, f"call iceberg_rollback_to_snapshot('ice.{ns}.ev', {snaps[0][0]})") == [(snaps[-1][0], snaps[0][0])]
        assert one(ice, f"select count(*) from ice.{ns}.ev") == 10
        with pytest.raises(duckdb.Error):                                              # iceberg_scan 으로 연 테이블엔 쓸 수 없다 (카탈로그가 커밋한다)
            ice.execute(f"insert into iceberg_scan('{ICEBERG_WAREHOUSE}/{ns}/ev') values (1, 'x')")
    finally:
        ice.execute(f"drop table if exists ice.{ns}.ev")
        ice.execute(f"drop schema if exists ice.{ns}")
    assert ns not in [r[0] for r in RestCatalog("r", uri=iceberg_rest).list_namespaces()]
