"""notes/06-dml.md 의 증거. UPDATE/DELETE/MERGE 는 전부 copy-on-write: 건드린 파일을 통째로 다시 쓰고 add + remove 를 커밋한다."""
import json

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from deltalake import DeltaTable, write_deltalake

from conftest import read


def acts(path, version):
    return [next(iter(json.loads(l))) for l in (path / "_delta_log" / f"{version:020d}.json").read_text().splitlines()]


@pytest.fixture
def table(tmp_path):
    """파일 2개: id 0..9 와 100..109."""
    t = tmp_path / "t"
    for lo in (0, 100):
        write_deltalake(t, pa.table({"id": list(range(lo, lo + 10)), "v": ["x"] * 10}), mode="append" if lo else "error")
    return t


def test_delete_rewrites_only_the_file_that_holds_the_row(table):
    m = DeltaTable(table).delete("id = 5")
    assert {k: m[k] for k in ("num_removed_files", "num_added_files", "num_deleted_rows", "num_copied_rows")} == {
        "num_removed_files": 1, "num_added_files": 1, "num_deleted_rows": 1, "num_copied_rows": 9}   # 1행 지우려고 9행을 복사
    assert sorted(acts(table, 2)) == ["add", "commitInfo", "remove"]
    assert len(list(table.glob("*.parquet"))) == 3 and len(DeltaTable(table).file_uris()) == 2   # 디스크 3, 활성 2
    assert read(table).num_rows == 19 and 5 not in read(table).column("id").to_pylist()
    assert read(DeltaTable(table, version=1)).num_rows == 20                 # 지운 행은 옛 버전에 남아 있다


def test_update_with_sql_expression_or_python_values(table):
    m = DeltaTable(table).update(updates={"v": "'y'"}, predicate="id = 100")   # SQL 식 (문자열 리터럴은 따옴표)
    assert (m["num_updated_rows"], m["num_copied_rows"], m["num_removed_files"]) == (1, 9, 1)
    DeltaTable(table).update(new_values={"v": "z"}, predicate="id = 101")       # Python 값
    got = read(table).filter(pc.field("id") >= 100)
    assert got.column("v").to_pylist()[:3] == ["y", "z", "x"]
    assert [h["operation"] for h in DeltaTable(table).history()][:2] == ["UPDATE", "UPDATE"]


def test_merge_upsert_inserts_new_and_updates_matched(table):
    source = pa.table({"id": [101, 999], "v": ["upd", "new"]})
    m = (DeltaTable(table).merge(source=source, predicate="t.id = s.id", source_alias="s", target_alias="t")
         .when_matched_update(updates={"v": "s.v"})
         .when_not_matched_insert(updates={"id": "s.id", "v": "s.v"})
         .execute())
    assert {k: m[k] for k in ("num_source_rows", "num_target_rows_inserted", "num_target_rows_updated", "num_target_rows_copied",
                              "num_target_files_scanned", "num_target_files_removed", "num_target_files_added")} == {
        "num_source_rows": 2, "num_target_rows_inserted": 1, "num_target_rows_updated": 1, "num_target_rows_copied": 9,
        "num_target_files_scanned": 2, "num_target_files_removed": 1, "num_target_files_added": 1}   # 0..9 파일은 건드리지 않았다
    got = read(table).filter(pc.field("id") >= 101)
    assert got.column("id").to_pylist() == list(range(101, 110)) + [999]
    assert got.column("v").to_pylist() == ["upd"] + ["x"] * 8 + ["new"]
    assert next(iter(DeltaTable(table).history()))["operation"] == "MERGE"


def test_merge_can_delete_matched_and_not_matched_by_source(table):
    m = (DeltaTable(table).merge(source=pa.table({"id": [5]}), predicate="t.id = s.id", source_alias="s", target_alias="t")
         .when_matched_delete().execute())
    assert m["num_target_rows_deleted"] == 1
    keep = pa.table({"id": [0, 1]})                                           # 소스에 없는 target 행(id<100)을 지운다 = 동기화
    m = (DeltaTable(table).merge(source=keep, predicate="t.id = s.id", source_alias="s", target_alias="t")
         .when_not_matched_by_source_delete(predicate="t.id < 100").execute())
    assert m["num_target_rows_deleted"] == 7                                  # 2..4, 6..9
    assert read(table).filter(pc.field("id") < 100).column("id").to_pylist() == [0, 1]
    assert read(table).filter(pc.field("id") >= 100).num_rows == 10           # predicate 밖은 건드리지 않았다


def test_one_row_delete_rewrites_the_whole_file(tmp_path):
    t = tmp_path / "big"
    write_deltalake(t, pa.table({"id": list(range(100_000)), "v": ["payload" * 5] * 100_000}))
    [(old, size_before)] = [(p.name, p.stat().st_size) for p in t.glob("*.parquet")]
    DeltaTable(t).delete("id = 42")
    sizes = {p.name: p.stat().st_size for p in t.glob("*.parquet")}
    [new] = [n for n in sizes if n != old]
    assert sizes[new] == pytest.approx(size_before, rel=0.01)                # 1행 지우려고 파일 전체(600KB)를 다시 썼다
    assert sizes[old] == size_before                                          # 옛 파일은 그대로 남는다 (vacuum 전까지)
