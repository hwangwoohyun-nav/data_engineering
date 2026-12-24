"""notes/02-checkpoint.md 의 증거."""
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError


def append_n(path: Path, n: int, start: int = 0, **first_kwargs):
    for i in range(start, start + n):
        if i == 0:
            write_deltalake(path, pa.table({"id": [0]}), **first_kwargs)
        else:
            write_deltalake(path, pa.table({"id": [i]}), mode="append")


def log_names(path: Path, contains: str = "") -> list[str]:
    return sorted(p.name for p in (path / "_delta_log").iterdir() if contains in p.name)


def nrows(path: Path, **kw) -> int:
    return DeltaTable(path, **kw).to_pyarrow_table(engine="datafusion").num_rows


def test_default_checkpoint_interval_is_100_commits(tmp_path):
    t = tmp_path / "t"
    append_n(t, 12)
    assert log_names(t, "checkpoint") == []                                 # 12 커밋으로는 체크포인트가 없다
    append_n(t, 88, start=12)                                               # 버전 0..99
    assert log_names(t, "checkpoint") == ["00000000000000000099.checkpoint.parquet", "_last_checkpoint"]


def test_checkpoint_interval_is_a_table_property(tmp_path):
    t = tmp_path / "t"
    append_n(t, 12, configuration={"delta.checkpointInterval": "5"})        # 버전 0..11
    assert log_names(t, "checkpoint.parquet") == ["00000000000000000004.checkpoint.parquet", "00000000000000000009.checkpoint.parquet"]
    assert json.loads((t / "_delta_log" / "_last_checkpoint").read_text())["version"] == 9
    assert DeltaTable(t).metadata().configuration == {"delta.checkpointInterval": "5"}   # metaData 액션에 저장된다


def test_checkpoint_parquet_is_the_replayed_snapshot(tmp_path):
    t = tmp_path / "t"
    append_n(t, 12)
    DeltaTable(t).create_checkpoint()
    cp = pq.read_table(t / "_delta_log" / "00000000000000000011.checkpoint.parquet")
    assert {"add", "remove", "metaData", "protocol", "txn"} <= set(cp.column_names)   # 액션 종류가 열, 액션 하나가 행
    assert cp.num_rows == 14                                                # add 12 + metaData 1 + protocol 1
    assert cp.num_rows - cp.column("add").null_count == 12
    assert json.loads((t / "_delta_log" / "_last_checkpoint").read_text()) == {
        "version": 11, "size": 14, "sizeInBytes": pytest.approx(15000, abs=3000), "numOfAddFiles": 12}


def test_table_loads_from_checkpoint_even_if_older_json_logs_are_gone(tmp_path):
    t = tmp_path / "t"
    append_n(t, 12)
    DeltaTable(t).create_checkpoint()
    for name in log_names(t, ".json")[:-1]:                                 # 0..10 JSON 을 손으로 지운다 (11.json 만 남김)
        (t / "_delta_log" / name).unlink()
    assert DeltaTable(t).version() == 11 and nrows(t) == 12                 # 체크포인트가 0..11 을 대신한다
    with pytest.raises(TableNotFoundError):
        DeltaTable(t, version=3)                                            # 지워진 구간의 타임 트래블은 불가


def test_cleanup_metadata_deletes_logs_older_than_retention(tmp_path):
    t = tmp_path / "t"
    append_n(t, 12)
    dt = DeltaTable(t)
    dt.create_checkpoint()
    dt.cleanup_metadata()
    assert len(log_names(t, ".json")) == 12                                 # 기본 logRetentionDuration 30일 → 아무것도 안 지운다
    dt.alter.set_table_properties({"delta.logRetentionDuration": "interval 0 seconds"})   # 버전 12
    dt = DeltaTable(t)
    dt.create_checkpoint()
    dt.cleanup_metadata()
    assert log_names(t) == ["00000000000000000012.checkpoint.parquet", "00000000000000000012.json", "_last_checkpoint"]
    assert nrows(t) == 12 and len(list(t.glob("*.parquet"))) == 12         # 데이터 parquet 은 건드리지 않는다
    with pytest.raises(TableNotFoundError, match="No table version found"):
        DeltaTable(t, version=0)                                            # 로그가 없으니 과거 버전은 못 읽는다


def test_compact_logs_merges_a_version_range_into_one_file(tmp_path):
    t = tmp_path / "t"
    append_n(t, 12)
    DeltaTable(t).compact_logs(0, 4)
    [name] = log_names(t, "compacted")
    assert name == "00000000000000000000.00000000000000000004.compacted.json"
    acts = [next(iter(json.loads(l))) for l in (t / "_delta_log" / name).read_text().splitlines()]
    assert sorted(acts) == ["add"] * 5 + ["metaData", "protocol"]           # commitInfo 는 빠지고 상태 액션만 남는다
    assert len(log_names(t, ".json")) == 13 and nrows(t) == 12              # 원본 JSON 은 그대로, 읽기 결과도 같다
