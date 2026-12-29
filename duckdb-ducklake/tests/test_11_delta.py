"""notes/11-delta.md 의 증거. deltalake(delta-rs) 가 만든 테이블을 delta_scan/ATTACH 로 읽기, 시간 여행, add.stats 로 파일 skipping,
2.0 쓰기(ATTACH 뒤 CREATE TABLE PARTITIONED BY + INSERT 만, UPDATE/DELETE/ALTER/DROP 불가), 멱등 append(delta_set_transaction_version), COPY TO (FORMAT delta), CHECKPOINT, column mapping."""
from __future__ import annotations

import glob
import json
import os
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from deltalake import DeltaTable, write_deltalake

from conftest import one, operators, profile, q


@pytest.fixture(scope="module")
def table(tmp_path_factory) -> Path:
    """deltalake 로: write 3행 → append 2행 → delete id=2 → update id=3 (버전 0~3)."""
    p = tmp_path_factory.mktemp("delta") / "t"
    write_deltalake(p, pa.table({"id": pa.array([1, 2, 3], pa.int64()), "v": ["a", "b", "c"]}))
    write_deltalake(p, pa.table({"id": pa.array([4, 5], pa.int64()), "v": ["d", "e"]}), mode="append")
    DeltaTable(p).delete("id = 2")
    DeltaTable(p).update(predicate="id = 3", updates={"v": "'upd'"})
    return p


@pytest.fixture
def dl(con):
    con.execute("INSTALL delta; LOAD delta")
    return con


def test_delta_scan_and_time_travel(dl, table):
    """_delta_log 의 JSON 커밋을 재생해 살아 있는 add 파일만 읽는다. 파일은 4개 남아 있지만(delete/update 가 새 파일을 쓰고 옛 파일은 remove) 현재 버전은 2개."""
    assert [h["operation"] for h in DeltaTable(table).history()] == ["UPDATE", "DELETE", "WRITE", "WRITE"]
    assert q(dl, f"select * from delta_scan('{table}') order by id") == [(1, "a"), (3, "upd"), (4, "d"), (5, "e")]
    assert len(glob.glob(f"{table}/*.parquet")) == 4
    assert q(dl, f"select cardinality, have_deletes from delta_list_files('{table}') order by 1") == [(2, False), (2, False)]
    assert [one(dl, f"select count(*) from delta_scan('{table}', version => {v})") for v in range(4)] == [3, 5, 4, 4]
    dl.execute(f"attach '{table}' as t (type delta)")
    assert q(dl, "select type, readonly from duckdb_databases() where database_name = 't'") == [("delta", False)]
    assert one(dl, "select count(*) from t") == 4 and one(dl, "select count(*) from t at (version => 1)") == 5
    dl.execute(f"attach '{table}' as t1 (type delta, version 1)")                      # 버전을 고정해 붙이면 읽기 전용
    assert one(dl, "select count(*) from t1") == 5
    with pytest.raises(duckdb.InvalidInputException, match="read only table"):
        dl.execute("insert into t1 values (9, 'z')")


def test_file_skipping_uses_add_stats(dl, table):
    """add 액션의 stats(minValues/maxValues) 로 parquet 을 열기 전에 파일을 거른다: EXPLAIN ANALYZE 의 File Filters / Scanning Files 1/2."""
    stats = [json.loads(json.loads(line)["add"]["stats"]) for f in sorted(glob.glob(f"{table}/_delta_log/*.json")) for line in open(f) if '"add"' in line]
    assert {"numRecords", "minValues", "maxValues", "nullCount"} <= set(stats[0]) and stats[0]["minValues"] == {"id": 1, "v": "a"}
    scan = operators(profile(dl, f"select sum(id) from delta_scan('{table}') where id > 3"), "SCAN")[0]
    info = scan["extra_info"]
    assert info["File Filters"] == "(id > 3)" and info["Scanning Files"] == "1/2" and info["Total Files Read"] == "1" and scan["intermediate_rows"] == 2
    scan = operators(profile(dl, f"select sum(id) from delta_scan('{table}')"), "SCAN")[0]
    assert scan["extra_info"]["Total Files Read"] == "2" and "File Filters" not in scan["extra_info"]
    scan = operators(profile(dl, f"select count(*) from delta_scan('{table}')"), "SCAN")[0]
    assert scan["extra_info"]["Total Files Read"] == "2"                                 # Iceberg 와 달리 count(*) 도 파일을 연다 (add.stats 의 numRecords 를 안 쓴다)
    assert one(dl, "select current_setting('delta_scan_explain_files_filtered')") is True


def test_create_partitioned_table_and_insert_only(dl, tmp_path: Path):
    """2.0: ATTACH 한 경로에 CREATE TABLE <attached>.<attached> (...) PARTITIONED BY (...) WITH (속성) 과 INSERT(blind append). UPDATE/DELETE/ALTER/DROP 은 안 된다. deltalake 가 그대로 읽는다."""
    p = tmp_path / "ev"
    dl.execute(f"attach '{p}' as ev (type delta)")
    with pytest.raises(duckdb.NotImplementedException, match="must use the attached name"):
        dl.execute("create table ev.other (id bigint)")
    dl.execute("create table ev.ev (id bigint, region varchar) partitioned by (region) with ('delta.appendOnly' = 'true')")
    dl.execute("insert into ev select range, ['eu', 'us'][range % 2 + 1] from range(10)")
    files = sorted(os.path.relpath(f, p) for f in glob.glob(f"{p}/**/*", recursive=True) if os.path.isfile(f))
    assert [f.split("/")[0] for f in files] == ["_delta_log", "_delta_log", "region=eu", "region=us"]
    commits = [json.loads(open(f).readline())["commitInfo"] for f in sorted(glob.glob(f"{p}/_delta_log/*.json"))]
    assert [c["operation"] for c in commits] == ["CREATE TABLE", "WRITE"] and commits[0]["engineInfo"] == "DuckDB" and commits[0]["kernelVersion"] == "v0.30.1"
    dt = DeltaTable(p)
    assert dt.version() == 1 and dt.metadata().partition_columns == ["region"] and dt.metadata().configuration == {"delta.appendOnly": "true"}
    assert dt.protocol().writer_features == ["appendOnly"] and dt.to_pyarrow_table(engine="datafusion").num_rows == 10
    scan = operators(profile(dl, "select sum(id) from ev where region = 'eu'"), "SCAN")[0]
    assert scan["extra_info"]["File Filters"] == "(region = 'eu')" and scan["extra_info"]["Scanning Files"] == "1/2" and scan["intermediate_rows"] == 5
    for sql, err in [("update ev set id = 0 where id = 1", "Can only update base table"), ("delete from ev where id = 1", "Can only delete from base table"),
                     ("alter table ev.ev add column x int", "do not support altering"), ("drop table ev.ev", "do not support dropping")]:
        with pytest.raises(duckdb.Error, match=err):
            dl.execute(sql)


def test_idempotent_append_with_transaction_version(dl, tmp_path: Path):
    """delta_set_transaction_version(table, app_id, version, expected_prev) 를 트랜잭션 안에서 INSERT 와 함께 커밋하면 txn 액션이 남고, 같은 버전을 다시 커밋하면 COMMIT 이 실패한다(재시도 중복 방지)."""
    p = tmp_path / "idem"
    dl.execute(f"attach '{p}' as idem (type delta)")
    dl.execute("create table idem.idem (id bigint)")
    assert q(dl, "call delta_get_transaction_version('idem', 'app1')") == [(None,)]
    dl.execute("begin")
    dl.execute("call delta_set_transaction_version('idem', 'app1', 1::ubigint, null::ubigint)")
    dl.execute("insert into idem values (1)")
    dl.execute("commit")
    assert q(dl, "call delta_get_transaction_version('idem', 'app1')") == [(1,)]
    dl.execute("begin")
    dl.execute("call delta_set_transaction_version('idem', 'app1', 1::ubigint, null::ubigint)")
    dl.execute("insert into idem values (2)")
    with pytest.raises(duckdb.TransactionException, match="did not match the expected previous version of 'NULL' \\(found: '1'\\)"):
        dl.execute("commit")
    assert one(dl, "select count(*) from idem") == 1
    txn = [json.loads(line)["txn"] for f in glob.glob(f"{p}/_delta_log/*.json") for line in open(f) if '"txn"' in line]
    assert len(txn) == 1 and txn[0]["appId"] == "app1" and txn[0]["version"] == 1 and "lastUpdated" in txn[0]


def test_copy_to_format_delta_and_checkpoint(dl, tmp_path: Path):
    """COPY ... TO dir (FORMAT delta, PARTITION_BY (k)) 는 새 테이블만 만든다. CHECKPOINT <attached> 는 로그를 parquet 체크포인트로 접는다(_last_checkpoint)."""
    out = tmp_path / "out"
    dl.execute(f"copy (select range as i, 'c' || range % 2 as k from range(6)) to '{out}' (format delta, partition_by (k))")
    assert sorted(os.listdir(out)) == ["_delta_log", "k=c0", "k=c1"]
    assert one(dl, f"select count(*) from delta_scan('{out}')") == 6 and DeltaTable(out).metadata().partition_columns == ["k"]
    with pytest.raises(duckdb.CatalogException, match="already holds one"):
        dl.execute(f"copy (select 9 as i, 'c9' as k) to '{out}' (format delta)")
    dl.execute(f"attach '{out}' as o (type delta)")
    dl.execute("insert into o values (7, 'c1')")
    dl.execute("checkpoint o")
    assert set(os.listdir(out / "_delta_log")) == {"00000000000000000000.json", "00000000000000000001.json", "00000000000000000001.checkpoint.parquet", "_last_checkpoint"}
    assert json.load(open(out / "_delta_log" / "_last_checkpoint"))["version"] == 1
    assert DeltaTable(out).to_pyarrow_table(engine="datafusion").num_rows == 7 and one(dl, "select count(*) from o") == 7


def test_column_mapping_name_mode(dl, tmp_path: Path):
    """columnMapping.mode=name: parquet 의 물리 열 이름(col-<uuid>) 과 논리 이름이 다르다. delta_scan 은 논리 이름으로 보여 주고, 2.0 기본 정책은 strict."""
    p = tmp_path / "cm"
    write_deltalake(p, pa.table({"id": pa.array([1, 2], pa.int64()), "v": ["a", "b"]}), configuration={"delta.columnMapping.mode": "name"})
    physical = pq.read_schema(glob.glob(f"{p}/**/*.parquet", recursive=True)[0]).names
    assert all(n.startswith("col-") for n in physical)
    assert q(dl, f"select * from delta_scan('{p}') order by id") == [(1, "a"), (2, "b")]
    assert q(dl, f"select column_name from (describe select * from delta_scan('{p}'))") == [("id",), ("v",)]
    assert one(dl, "select current_setting('delta_column_mapping_policy')") == "strict"
