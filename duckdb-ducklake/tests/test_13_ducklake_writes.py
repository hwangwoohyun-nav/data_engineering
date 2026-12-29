"""notes/13-ducklake-writes.md 의 증거. 트랜잭션=스냅샷 하나·롤백은 파일 삭제, 커밋 메시지, 파티셔닝(hive 경로·변환·프루닝·재파티셔닝), 컴팩션/스냅샷 만료/정리,
delete 비율로 파일 재작성, 기존 parquet 등록, 고아 파일, 암호화, 전역/테이블 옵션(압축·파일 크기·row group), 지원 안 하는 제약, 스냅샷 격리와 커밋 충돌."""
from __future__ import annotations

import glob
import os
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest

from conftest import ducklake_attach, one, operators, profile, q

M = "__ducklake_metadata_lake"


@pytest.fixture
def lake(con, tmp_path: Path):
    cat, data = ducklake_attach(con, tmp_path)
    con.execute("call lake.set_option('data_inlining_row_limit', 0)")       # 이 장은 파일을 보려고 인라인을 끈다
    return con, cat, data


def pfiles(data: Path, table: str) -> list[str]:
    return sorted(os.path.relpath(f, data) for f in glob.glob(f"{data}/main/{table}/**/*.parquet", recursive=True))


def table_id(con, name: str) -> int:
    return one(con, f"select table_id from {M}.ducklake_table where table_name = '{name}'")


def test_transaction_is_one_snapshot_and_rollback_deletes_files(lake):
    con, cat, data = lake
    con.execute("begin")
    con.execute("create table lake.a (id int)")
    con.execute("insert into lake.a select range from range(100)")
    con.execute("create table lake.b (id int)")
    con.execute("commit")
    last = q(con, f"select snapshot_id, changes_made from {M}.ducklake_snapshot_changes order by 1 desc limit 1")[0]
    assert last[0] == 1 and last[1].startswith('created_table:"main"."a",created_table:"main"."b",inserted_into_table:')      # 문장 3개 = 스냅샷 하나 (set_option 은 스냅샷이 아니다)
    con.execute("begin")
    con.execute("insert into lake.a select range from range(1000)")
    assert len(pfiles(data, "a")) == 2                                                  # 커밋 전에 parquet 은 이미 써졌다
    con.execute("rollback")
    assert len(pfiles(data, "a")) == 1 and one(con, "select count(*) from lake.a") == 100   # 롤백이 파일을 지운다
    con.execute("begin")
    con.execute("call ducklake_set_commit_message('lake', 'claude', 'load batch 1')")
    con.execute("insert into lake.b values (1)")
    con.execute("commit")
    assert q(con, "select author, commit_message from lake.snapshots() order by snapshot_id desc limit 1") == [("claude", "load batch 1")]


def test_partitioning_layout_pruning_and_repartition(lake):
    con, cat, data = lake
    con.execute("create table lake.p (id int, d date, region varchar)")
    con.execute("alter table lake.p set partitioned by (year(d), region)")
    con.execute("insert into lake.p select range, date '2026-01-01' + interval (range * 40) day, ['eu', 'us'][range % 2 + 1] from range(100)")
    dirs = sorted({os.path.dirname(f) for f in pfiles(data, "p")})
    assert dirs[:2] == ["main/p/year=2026/region=eu", "main/p/year=2026/region=us"] and len(dirs) == 22      # hive 스타일 경로 (읽을 땐 카탈로그만 본다)
    assert q(con, f"select partition_key_index, column_id, transform from {M}.ducklake_partition_column order by 1") == [(0, 2, "year"), (1, 3, "identity")]
    assert q(con, f"select partition_key_index, partition_value from {M}.ducklake_file_partition_value where data_file_id = 0 order by 1") == [(0, "2026"), (1, "eu")]
    scan = operators(profile(con, "select sum(id) from lake.p where region = 'eu' and year(d) = 2027"), "SCAN")[0]
    assert scan["extra_info"]["Total Files Read"] == "1" and scan["intermediate_rows"] == 5
    scan = operators(profile(con, "select sum(id) from lake.p where d between '2027-01-01' and '2027-12-31'"), "SCAN")[0]
    assert scan["extra_info"]["Total Files Read"] == "2"                                 # 파티션 값이 아니라 d 의 min/max 통계로도 걸러진다
    con.execute("alter table lake.p set partitioned by (region)")                         # 기존 파일은 그대로, 새 파일만 새 레이아웃
    con.execute("insert into lake.p select range, date '2031-01-01', 'eu' from range(20)")
    assert q(con, f"select end_snapshot is null from {M}.ducklake_partition_info where table_id = {table_id(con, 'p')} order by partition_id") == [(False,), (True,)]
    assert len(pfiles(data, "p")) == 23 and glob.glob(f"{data}/main/p/region=eu/*.parquet")
    assert one(con, "select count(*) from lake.p where region = 'eu'") == 70


def test_merge_adjacent_files_expire_snapshots_cleanup(lake):
    """작은 INSERT 5번 = 파일 5개 → merge_adjacent_files 가 새 파일 하나로 (옛 파일은 end_snapshot 만 닫힘) → expire_snapshots 로 옛 스냅샷 제거 → cleanup_old_files 가 디스크에서 지운다."""
    con, cat, data = lake
    con.execute("create table lake.m (id int)")
    for i in range(5):
        con.execute(f"insert into lake.m select range from range({i * 10}, {i * 10 + 10})")
    assert len(pfiles(data, "m")) == 5
    assert q(con, "call ducklake_merge_adjacent_files('lake')") == [("main", "m", 5, 1)]
    assert len(pfiles(data, "m")) == 6
    first_insert = one(con, f"select min(snapshot_id) from {M}.ducklake_snapshot_changes where changes_made like 'inserted_into_table:%'")
    assert q(con, f"select begin_snapshot, end_snapshot, record_count from {M}.ducklake_data_file where table_id = {table_id(con, 'm')}") == [(first_insert, None, 50)]      # 옛 5개 항목은 바로 빠지고
    assert one(con, f"select count(*) from {M}.ducklake_files_scheduled_for_deletion") == 5                                                                      # 삭제 예약 목록으로 간다
    assert q(con, f"select changes_made from {M}.ducklake_snapshot_changes order by snapshot_id desc limit 1") == [(f"merge_adjacent:{table_id(con, 'm')}",)]
    assert one(con, "select count(*) from lake.m") == 50 and one(con, f"select count(*) from lake.m at (version => {first_insert + 1})") == 20      # 합친 파일 안에서 스냅샷 범위로 시간 여행이 계속 된다
    n = one(con, "select count(*) from lake.snapshots()")
    expired = q(con, "call ducklake_expire_snapshots('lake', older_than => now())")
    assert len(expired) == n - 1 and one(con, "select count(*) from lake.snapshots()") == 1
    assert one(con, f"select count(*) from {M}.ducklake_files_scheduled_for_deletion") == 5
    with pytest.raises(duckdb.InvalidInputException, match="No snapshot found at version"):
        con.execute(f"select count(*) from lake.m at (version => {first_insert + 1})").fetchall()
    assert len(q(con, "call ducklake_cleanup_old_files('lake', dry_run => true, cleanup_all => true)")) == 5 and len(pfiles(data, "m")) == 6
    q(con, "call ducklake_cleanup_old_files('lake', cleanup_all => true)")
    assert len(pfiles(data, "m")) == 1 and one(con, "select count(*) from lake.m") == 50


def test_rewrite_data_files_by_delete_ratio(lake):
    con, cat, data = lake
    con.execute("create table lake.r (id int)")
    con.execute("insert into lake.r select range from range(1000)")
    con.execute("delete from lake.r where id < 900")
    assert q(con, "call ducklake_rewrite_data_files('lake', 'r')") == []                   # 90% 삭제로는 기본 임계값에 못 미친다
    assert q(con, "call ducklake_rewrite_data_files('lake', 'r', delete_threshold => 0.5)") == [("main", "r", 1, 1)]
    assert q(con, f"select end_snapshot is null, record_count from {M}.ducklake_data_file where table_id = {table_id(con, 'r')} order by data_file_id") == [(False, 1000), (True, 100)]
    assert one(con, "select count(*) from lake.r") == 100


def test_add_existing_parquet_and_orphans(lake):
    con, cat, data = lake
    con.execute(f"copy (select range as id from range(50)) to '{data.parent}/ext.parquet'")
    con.execute("create table lake.x (id bigint)")
    con.execute(f"call ducklake_add_data_files('lake', 'x', '{data.parent}/ext.parquet')")
    assert one(con, "select count(*) from lake.x") == 50
    assert q(con, f"select path_is_relative, path from {M}.ducklake_data_file where table_id = {table_id(con, 'x')}") == [(False, f"{data.parent}/ext.parquet")]      # 복사하지 않고 절대 경로로 등록
    (data / "main").mkdir(parents=True, exist_ok=True)
    (data / "main" / "orphan.parquet").write_bytes(b"PAR1")
    assert q(con, "call ducklake_delete_orphaned_files('lake', dry_run => true, older_than => now())") == [(f"{data}/main/orphan.parquet",)]


def test_encryption(con, tmp_path: Path):
    cat, data = ducklake_attach(con, tmp_path, name="enc", ENCRYPTED="")
    con.execute("create table enc.t as select range as id from range(100)")
    f = glob.glob(f"{data}/**/*.parquet", recursive=True)[0]
    with pytest.raises(Exception, match="encrypted"):
        pq.read_metadata(f)
    assert q(con, "select data_file_encryption_key is not null from ducklake_list_files('enc', 't')") == [(True,)]      # 키는 카탈로그에 (파일마다)
    assert one(con, "select count(*) from enc.t") == 100 and dict(q(con, "select option_name, value from enc.options()"))["encrypted"] == "true"


def test_options_global_and_per_table(lake):
    con, cat, data = lake
    con.execute("call lake.set_option('parquet_compression', 'zstd')")
    con.execute("call lake.set_option('target_file_size', '100KB')")
    con.execute("call lake.set_option('parquet_row_group_size', 10000)")
    assert q(con, "select option_name, value from lake.options() where option_name in ('parquet_compression', 'target_file_size', 'parquet_row_group_size') order by 1") == [
        ("parquet_compression", "zstd"), ("parquet_row_group_size", "10000"), ("target_file_size", "100000")]
    con.execute("create table lake.a (id int)")
    con.execute("insert into lake.a select range from range(1000000)")
    fs = [data / f for f in pfiles(data, "a")]
    sizes = sorted(os.path.getsize(f) for f in fs)
    assert 20 <= len(fs) <= 30 and sizes[-1] < 130_000 and 80_000 < sizes[len(fs) // 2] < 130_000      # ≈100KB 마다 파일을 끊는다 (마지막 조각만 작다)
    md = pq.read_metadata(fs[0])
    assert md.row_group(0).column(0).compression == "ZSTD" and md.num_row_groups == 5
    con.execute("call lake.set_option('parquet_compression', 'snappy', table_name => 'a')")
    assert q(con, "select value, scope, scope_entry from lake.options() where option_name = 'parquet_compression' order by scope") == [("zstd", "GLOBAL", None), ("snappy", "TABLE", "main.a")]


def test_supported_and_unsupported_ddl(lake):
    con, cat, data = lake
    con.execute("create table lake.a (id int)")
    con.execute("insert into lake.a select range from range(10)")
    con.execute("merge into lake.a as t using (select 1 as id union all select 99) as s on t.id = s.id when matched then delete when not matched then insert values (s.id)")
    assert q(con, "select count(*), max(id) from lake.a") == [(10, 99)]
    for sql in ["create table lake.nn (id int not null)", "create table lake.dflt (id int, c int default 5)", "create view lake.v as select * from lake.a", "create macro lake.mm(x) as x + 1"]:
        con.execute(sql)
    for sql, err in [("create table lake.pk (id int primary key)", "PRIMARY KEY/UNIQUE constraints are not supported"), ("create index i on lake.a(id)", "does not support indexes"),
                     ("create table lake.chk (id int check (id > 0))", "CHECK constraints are not supported"), ("create sequence lake.s", "does not support sequences")]:
        with pytest.raises(duckdb.NotImplementedException, match=err):
            con.execute(sql)


def test_snapshot_isolation_and_commit_conflict(lake):
    """같은 카탈로그를 쓰는 두 커넥션: 커밋 전 변경은 서로 안 보이고(스냅샷 격리), 서로 다른 행 INSERT 는 둘 다 커밋되지만 같은 파일에서 지우면 뒤 커밋이 충돌한다."""
    con, cat, data = lake
    con.execute("create table lake.tx (id int)")
    con.execute("insert into lake.tx values (1)")
    c2 = con.cursor()
    con.execute("begin")
    con.execute("insert into lake.tx values (2)")
    assert one(con, "select count(*) from lake.tx") == 2 and one(c2, "select count(*) from lake.tx") == 1
    c2.execute("insert into lake.tx values (3)")
    con.execute("commit")
    assert one(con, "select count(*) from lake.tx") == 3
    con.execute("begin"); con.execute("delete from lake.tx where id = 1")
    c2.execute("begin"); c2.execute("delete from lake.tx where id = 1")
    con.execute("commit")
    with pytest.raises(duckdb.TransactionException, match="another transaction has deleted from it"):
        c2.execute("commit")
    c2.execute("rollback") if False else None
    assert one(con, "select count(*) from lake.tx") == 2
