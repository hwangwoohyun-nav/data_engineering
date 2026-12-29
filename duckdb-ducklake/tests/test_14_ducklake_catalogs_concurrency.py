"""notes/14-ducklake-catalogs-concurrency.md 의 증거. 카탈로그를 DuckDB 파일/SQLite/PostgreSQL 로 바꿔 가며 여러 프로세스가 같은 DuckLake 에 쓸 때
무엇이 되고 안 되는지(파일 카탈로그는 단일 프로세스, SQLite 는 읽기 트랜잭션이 남의 커밋을 막음, PostgreSQL 은 진짜 다중 writer), ATTACH 옵션, iceberg_to_ducklake 의 버전 제한."""
from __future__ import annotations

import sqlite3
import subprocess
import sys
import textwrap
import uuid
from pathlib import Path

import duckdb
import psycopg
import pytest

from conftest import ducklake_attach, iceberg_attach, one, q

WORKER = textwrap.dedent('''
    import duckdb, sys, time
    target, data, tag, op, hold, extra = sys.argv[1:7]
    c = duckdb.connect(); c.execute("load ducklake")
    try:
        c.execute(f"attach '{target}' as lk (data_path '{data}'{extra})")
        c.execute("begin")
        if op == "insert": c.execute("insert into lk.t select range from range(10)")
        else: c.execute("delete from lk.t where id = 1")
        time.sleep(float(hold))
        c.execute("commit"); print(tag, "committed")
    except Exception as e: print(tag, "FAILED:", " ".join(str(e).split()))
''')


def run_workers(tmp_path: Path, target: str, data: Path, op: str, n: int = 2, hold: float = 1.5, extra: str = "") -> list[str]:
    """프로세스 n개가 동시에 같은 트랜잭션을 수행하고 결과 줄을 돌려준다."""
    w = tmp_path / "worker.py"
    w.write_text(WORKER)
    ps = [subprocess.Popen([sys.executable, str(w), target, str(data), f"p{i}", op, str(hold), extra], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) for i in range(n)]
    return sorted(p.communicate()[0].strip().splitlines()[-1] for p in ps)


def test_duckdb_file_catalog_is_single_process(con, tmp_path: Path):
    cat, data = ducklake_attach(con, tmp_path)
    con.execute("create table lake.t as select range as id from range(10)")
    out = run_workers(tmp_path, f"ducklake:{cat}", data, "insert", n=1, hold=0)
    assert "Could not set lock on file" in out[0] and "FAILED" in out[0]                 # 붙여 둔 동안 다른 프로세스는 열 수도 없다
    con.execute("detach lake")
    assert run_workers(tmp_path, f"ducklake:{cat}", data, "insert", n=1, hold=0) == ["p0 committed"]


def test_sqlite_catalog_cross_process(con, tmp_path: Path):
    """SQLite 카탈로그: 두 프로세스의 append 는 둘 다 커밋, 같은 파일 delete 는 하나만. 단, 한쪽이 읽기 트랜잭션을 열어 둔 동안은 다른 프로세스의 커밋이 'database is locked' 로 실패한다."""
    target = f"ducklake:sqlite:{tmp_path}/cat.sqlite"
    data = tmp_path / "data"
    con.execute("install ducklake; load ducklake")
    con.execute(f"attach '{target}' as lk (data_path '{data}')")
    con.execute("create table lk.t as select range as id from range(1000)")
    assert q(con, "select catalog_type from ducklake_settings('lk')") == [("sqlite",)]
    names = [r[0] for r in sqlite3.connect(tmp_path / "cat.sqlite").execute("select name from sqlite_master where type = 'table' and name like 'ducklake_%'")]
    assert {"ducklake_snapshot", "ducklake_table", "ducklake_data_file", "ducklake_column"} <= set(names)
    assert run_workers(tmp_path, target, data, "insert") == ["p0 committed", "p1 committed"]
    assert one(con, "select count(*) from lk.t") == 1020                                 # 이미 붙여 둔 연결에도 바로 보인다
    out = run_workers(tmp_path, target, data, "delete")
    assert sorted(o.split(" ", 1)[1][:9] for o in out) == ["FAILED: T", "committed"] and any("another transaction has deleted from it" in o for o in out)
    assert one(con, "select count(*) from lk.t") == 1017
    con.execute("begin")
    assert one(con, "select count(*) from lk.t") == 1017
    out = run_workers(tmp_path, target, data, "insert", n=1, hold=0)
    assert len(out) == 1 and "database is locked" in out[0] and "META_JOURNAL_MODE 'WAL'" in out[0]      # 오류 메시지가 해법까지 알려 준다
    con.execute("commit")
    assert run_workers(tmp_path, target, data, "insert", n=1, hold=0) == ["p0 committed"] and one(con, "select count(*) from lk.t") == 1027
    # WAL 저널 모드로 만든 카탈로그는 읽기 트랜잭션과 남의 커밋이 공존한다
    wal = f"ducklake:sqlite:{tmp_path}/wal.sqlite"
    con.execute(f"attach '{wal}' as w (data_path '{tmp_path}/wdata', meta_journal_mode 'WAL')")
    con.execute("create table w.t as select range as id from range(1000)")
    assert sqlite3.connect(tmp_path / "wal.sqlite").execute("pragma journal_mode").fetchone() == ("wal",)
    con.execute("begin")
    assert one(con, "select count(*) from w.t") == 1000
    assert run_workers(tmp_path, wal, tmp_path / "wdata", "insert", n=1, hold=0) == ["p0 committed"]
    assert one(con, "select count(*) from w.t") == 1000
    con.execute("commit")
    assert one(con, "select count(*) from w.t") == 1010


def test_postgres_catalog_multi_writer(con, tmp_path: Path, pg_dsn: str):
    """PostgreSQL 카탈로그: 메타데이터는 지정한 스키마의 테이블. 열린 읽기 트랜잭션이 남의 커밋을 막지 않고(스냅샷 격리만), append 동시 커밋·delete 충돌은 같다."""
    schema = f"lk14_{uuid.uuid4().hex[:8]}"
    target = f"ducklake:postgres:{pg_dsn}"
    data = tmp_path / "data"
    con.execute("install ducklake; load ducklake")
    con.execute(f"attach '{target}' as lk (data_path '{data}', metadata_schema '{schema}')")
    try:
        con.execute("create table lk.t as select range as id from range(1000)")
        assert q(con, "select catalog_type from ducklake_settings('lk')") == [("postgres",)]
        with psycopg.connect(pg_dsn) as pc:
            tables = [r[0] for r in pc.execute("select table_name from information_schema.tables where table_schema = %s", (schema,))]
            assert {"ducklake_snapshot", "ducklake_table", "ducklake_data_file"} <= set(tables)
            assert pc.execute(f"select changes_made from {schema}.ducklake_snapshot_changes where snapshot_id = 1").fetchone() == ('created_table:"main"."t",inserted_into_table:1',)
            assert pc.execute(f"select path, record_count from {schema}.ducklake_data_file").fetchone()[1] == 1000
        extra = f", metadata_schema '{schema}'"
        assert run_workers(tmp_path, target, data, "insert", extra=extra) == ["p0 committed", "p1 committed"]
        out = run_workers(tmp_path, target, data, "delete", extra=extra)
        assert any("another transaction has deleted from it" in o for o in out) and any(o.endswith("committed") for o in out)
        con.execute("begin")
        assert one(con, "select count(*) from lk.t") == 1017                                      # id=1 이 3개(원본 + insert 2번) 라 3행이 지워졌다
        assert run_workers(tmp_path, target, data, "insert", n=1, hold=0, extra=extra) == ["p0 committed"]      # SQLite 와 달리 막히지 않는다
        assert one(con, "select count(*) from lk.t") == 1017                                      # 내 스냅샷은 그대로
        con.execute("commit")
        assert one(con, "select count(*) from lk.t") == 1027
    finally:
        con.execute("detach lk")
        with psycopg.connect(pg_dsn, autocommit=True) as pc:
            pc.execute(f"drop schema if exists {schema} cascade")


def test_attach_options(con, tmp_path: Path):
    con.execute("install ducklake; load ducklake")
    target = f"ducklake:sqlite:{tmp_path}/cat.sqlite"
    with pytest.raises(duckdb.InvalidInputException, match="data_path is not set"):
        con.execute(f"attach '{target}' as a (metadata_schema 'x')")
    with pytest.raises(duckdb.NotImplementedException, match="Unsupported option foo"):
        con.execute(f"attach '{target}' as a (data_path '{tmp_path}/d', foo 1)")
    con.execute(f"attach '{target}' as lk (data_path '{tmp_path}/d')")
    con.execute("create table lk.t as select range as id from range(10)")
    con.execute("insert into lk.t values (99)")
    con.execute(f"attach '{target}' as pinned (data_path '{tmp_path}/d', snapshot_version 1)")
    assert one(con, "select count(*) from pinned.t") == 10 and one(con, "select count(*) from lk.t") == 11
    with pytest.raises(duckdb.Error):
        con.execute("insert into pinned.t values (1)")
    con.execute(f"attach '{target}' as ro (data_path '{tmp_path}/d', read_only)")
    with pytest.raises(duckdb.Error):
        con.execute("insert into ro.t values (1)")
    with pytest.raises(duckdb.Error):
        con.execute(f"attach 'ducklake:sqlite:{tmp_path}/none.sqlite' as nope (data_path '{tmp_path}/d', create_if_not_exists false)")
    con.execute(f"attach 'ducklake:{tmp_path}/v10.ducklake' as v10 (data_path '{tmp_path}/v10d', ducklake_version '1.0')")
    assert dict(q(con, "select option_name, value from v10.options()"))["version"] == "1.0"
    with pytest.raises(duckdb.InvalidInputException, match="must be '1.0' or '1.1'"):
        con.execute(f"attach 'ducklake:{tmp_path}/v04.ducklake' as v04 (data_path '{tmp_path}/v04d', ducklake_version '0.4')")


def test_iceberg_to_ducklake_only_supports_0_4_so_copy_instead(con, tmp_path: Path, iceberg_rest: str):
    """2.0.1 의 iceberg_to_ducklake 는 DuckLake 0.4 카탈로그만 받는다(1.1 은 거부). 대신 CREATE TABLE ... AS FROM 으로 데이터를 복사하면 positional delete 가 적용된 현재 상태만 넘어온다."""
    iceberg_attach(con, iceberg_rest)
    ns = f"learn_{uuid.uuid4().hex[:8]}"
    con.execute(f"create schema ice.{ns}")
    try:
        con.execute(f"create table ice.{ns}.ev (id bigint, v varchar)")
        con.execute(f"insert into ice.{ns}.ev select range, 'v' || range from range(100)")
        con.execute(f"delete from ice.{ns}.ev where id < 10")
        ducklake_attach(con, tmp_path, name="mig")
        with pytest.raises(duckdb.InvalidInputException, match="only support version 0.4 currently, detected '1.1'"):
            con.execute("call iceberg_to_ducklake('ice', 'mig')")
        con.execute(f"create table mig.ev as from ice.{ns}.ev")
        assert q(con, "select count(*), min(id) from mig.ev") == [(90, 10)]
        assert q(con, "select changes from mig.snapshots() order by snapshot_id desc limit 1") == [({"tables_created": ["main.ev"], "tables_inserted_into": ["1"]},)]
    finally:
        con.execute(f"drop table if exists ice.{ns}.ev")
        con.execute(f"drop schema if exists ice.{ns}")
