"""notes/08-idempotent-writes.md 의 증거. 같은 배치를 두 번 돌려도 테이블이 같으려면 (1) 범위를 통째로 교체하거나 (2) 배치 번호를 기록해야 한다."""
import json

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from deltalake import CommitProperties, DeltaTable, Transaction, write_deltalake
from deltalake.exceptions import DeltaError

from conftest import read

DAYS = pa.table({"id": [1, 2, 3, 4], "day": ["d1", "d1", "d2", "d2"], "v": ["a", "b", "c", "d"]})


def acts(path, version):
    return [json.loads(l) for l in (path / "_delta_log" / f"{version:020d}.json").read_text().splitlines()]


@pytest.fixture
def table(tmp_path):
    t = tmp_path / "t"
    write_deltalake(t, DAYS, partition_by=["day"])
    return t


def test_predicate_overwrite_replaces_only_the_matching_range(table):
    new_d1 = pa.table({"id": [10, 11], "day": ["d1", "d1"], "v": ["A", "B"]})
    write_deltalake(table, new_d1, mode="overwrite", predicate="day = 'd1'")        # replaceWhere
    assert read(table).to_pydict() == {"id": [3, 4, 10, 11], "day": ["d2", "d2", "d1", "d1"], "v": ["c", "d", "A", "B"]}
    a = acts(table, 1)
    assert [a_["remove"]["partitionValues"] for a_ in a if "remove" in a_] == [{"day": "d1"}]   # d2 파일은 건드리지 않았다
    assert [a_["commitInfo"]["operationParameters"]["predicate"] for a_ in a if "commitInfo" in a_] == ["day = 'd1'"]
    write_deltalake(table, new_d1, mode="overwrite", predicate="day = 'd1'")        # 같은 배치를 다시 돌려도
    assert read(table).num_rows == 4                                                 # 결과는 같다 (멱등)


def test_data_outside_the_predicate_is_rejected(table):
    with pytest.raises(DeltaError, match="write predicate"):
        write_deltalake(table, pa.table({"id": [99], "day": ["d2"], "v": ["z"]}), mode="overwrite", predicate="day = 'd1'")
    assert DeltaTable(table).version() == 0


def test_predicate_can_be_a_non_partition_column(table):
    write_deltalake(table, pa.table({"id": [3], "day": ["d2"], "v": ["C"]}), mode="overwrite", predicate="id = 3")
    assert read(table).filter(pc.field("day") == "d2").to_pydict() == {"id": [3, 4], "day": ["d2", "d2"], "v": ["C", "d"]}
    m = next(iter(DeltaTable(table).history()))["operationMetrics"]
    assert (m["num_removed_files"], m["num_added_files"]) == (1, 1)                  # 조건이 걸린 파일만 재작성 (06장과 같은 원리)


def test_plain_append_is_not_idempotent(table):
    batch = pa.table({"id": [5], "day": ["d2"], "v": ["e"]})
    write_deltalake(table, batch, mode="append")
    write_deltalake(table, batch, mode="append")                                     # 재실행
    assert read(table).filter(pc.field("id") == 5).num_rows == 2                     # 중복


def test_app_transaction_records_the_batch_version_but_does_not_enforce_it(tmp_path):
    t = tmp_path / "t"
    write_deltalake(t, pa.table({"id": [0]}))

    def run_batch(n):
        write_deltalake(t, pa.table({"id": [n]}), mode="append",
                        commit_properties=CommitProperties(app_transactions=[Transaction(app_id="etl_job", version=n)]))

    run_batch(1)
    run_batch(2)
    assert DeltaTable(t).transaction_version("etl_job") == 2                         # 테이블이 "etl_job 은 2까지 반영" 을 기억
    assert [a for a in acts(t, 2) if "txn" in a] == [{"txn": {"appId": "etl_job", "version": 2}}]
    run_batch(2)                                                                     # delta-rs 1.7 은 중복을 막지 않는다
    assert read(t).num_rows == 4
    assert DeltaTable(t).transaction_version("nope") is None


def test_idempotent_append_is_the_caller_checking_transaction_version(tmp_path):
    t = tmp_path / "t"
    write_deltalake(t, pa.table({"id": [0]}))

    def run_batch(n):
        dt = DeltaTable(t)
        last = dt.transaction_version("etl_job") or 0
        if n <= last:
            return "skipped"                                                         # 이미 반영된 배치
        write_deltalake(dt, pa.table({"id": [n]}), mode="append",
                        commit_properties=CommitProperties(app_transactions=[Transaction(app_id="etl_job", version=n)]))
        return "written"

    assert [run_batch(1), run_batch(2), run_batch(2), run_batch(1), run_batch(3)] == ["written", "written", "skipped", "skipped", "written"]
    assert read(t).column("id").to_pylist() == [0, 1, 2, 3]
    DeltaTable(t).create_checkpoint()
    assert DeltaTable(t).transaction_version("etl_job") == 3                         # txn 은 체크포인트에도 남는다
