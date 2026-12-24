"""notes/09-optimize.md 의 증거. 작은 파일 → 큰 파일(compact), 두 열 동시 skipping(z-order)."""
import json
import random

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

N = 100_000


def small_files(path, n=50):
    for i in range(n):
        write_deltalake(path, pa.table({"id": [i * 10 + j for j in range(10)], "v": ["x"] * 10}), mode="append" if i else "error")


def prune_counts(path):
    dt = DeltaTable(path)
    return {"files": len(dt.file_uris()),
            "x<100": len(dt.file_uris(file_pruning_predicate="x < 100")),
            "y<100": len(dt.file_uris(file_pruning_predicate="y < 100")),
            "both": len(dt.file_uris(file_pruning_predicate="x < 100 and y < 100"))}


@pytest.fixture(scope="module")
def xy():
    random.seed(0)
    return pa.table({"x": [random.randint(0, 999) for _ in range(N)], "y": [random.randint(0, 999) for _ in range(N)], "pad": ["p" * 20] * N})


def write_in_10_files(path, tbl):
    for i in range(10):
        write_deltalake(path, tbl.slice(i * N // 10, N // 10), mode="append" if i else "error")


def test_compact_merges_small_files_into_one_without_changing_data(tmp_path):
    t = tmp_path / "t"
    small_files(t)
    assert len(DeltaTable(t).file_uris()) == 50
    m = DeltaTable(t).optimize.compact()
    assert (m["numFilesAdded"], m["numFilesRemoved"], m["partitionsOptimized"]) == (1, 50, 1)
    dt = DeltaTable(t)
    assert len(dt.file_uris()) == 1 and dt.count() == 500
    assert len(list(t.glob("*.parquet"))) == 51                              # 옛 50개는 디스크에 남는다 (vacuum 몫)
    assert DeltaTable(t).optimize.compact()["numFilesAdded"] == 0            # 할 일이 없으면 커밋도 없다


def test_optimize_commit_is_marked_as_no_data_change(tmp_path):
    t = tmp_path / "t"
    small_files(t)
    DeltaTable(t).optimize.compact()
    last = sorted((t / "_delta_log").glob("*.json"))[-1]
    acts = [json.loads(l) for l in last.read_text().splitlines()]
    assert [a["commitInfo"]["operation"] for a in acts if "commitInfo" in a] == ["OPTIMIZE"]
    assert {a["add"]["dataChange"] for a in acts if "add" in a} == {False}   # 데이터는 안 바뀌었다 → CDF/스트리밍은 무시
    assert {a["remove"]["dataChange"] for a in acts if "remove" in a} == {False}


def test_target_size_controls_how_many_files_come_out(tmp_path):
    t = tmp_path / "t"
    for i in range(20):
        write_deltalake(t, pa.table({"id": list(range(i * 5000, (i + 1) * 5000)), "v": ["payload" * 4] * 5000}), mode="append" if i else "error")
    before = sorted(p.stat().st_size for p in t.glob("*.parquet"))
    assert 25_000 < before[0] and before[-1] < 35_000                         # 약 29KB 파일 20개
    m = DeltaTable(t).optimize.compact(target_size=100_000)
    assert (m["numFilesAdded"], m["numFilesRemoved"]) == (7, 20)              # 29KB*3~4 ≈ 100KB 묶음 7개
    assert DeltaTable(t).count() == 100_000


def test_random_layout_cannot_skip_anything(tmp_path, xy):
    t = tmp_path / "r"
    write_in_10_files(t, xy)
    assert prune_counts(t) == {"files": 10, "x<100": 10, "y<100": 10, "both": 10}   # 모든 파일의 min/max 가 0..999


def test_sorting_by_one_column_only_helps_that_column(tmp_path, xy):
    t = tmp_path / "s"
    write_in_10_files(t, xy.sort_by("x"))
    assert prune_counts(t) == {"files": 10, "x<100": 1, "y<100": 10, "both": 1}


def test_z_order_lets_both_columns_skip(tmp_path, xy):
    t = tmp_path / "z"
    write_in_10_files(t, xy)
    m = DeltaTable(t).optimize.z_order(["x", "y"], target_size=40_000)
    assert m["numFilesRemoved"] == 10 and 2 <= m["numFilesAdded"] <= 6         # 묶음 수는 target_size 와 압축률에 따라 조금 흔들린다
    c = prune_counts(t)
    assert c["x<100"] < c["files"] and c["y<100"] < c["files"]                  # 두 열 모두 일부 파일을 건너뛴다 (단순 정렬은 한 열만)
    assert c["both"] <= min(c["x<100"], c["y<100"])
    assert next(iter(DeltaTable(t).history()))["operation"] == "OPTIMIZE"
    assert DeltaTable(t).count() == N
