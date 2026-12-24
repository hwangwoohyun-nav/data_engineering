"""08. 트랜잭션과 낙관적 동시성 — 커밋은 '내가 본 metadata_location 이 아직 현재인가' 의 compare-and-swap."""
import random
import time
from concurrent.futures import ProcessPoolExecutor

import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from conftest import files, rows, table_dir

SCHEMA = Schema(NestedField(1, "id", LongType(), required=True), NestedField(2, "name", StringType()))


def reopen(warehouse):
    return SqlCatalog("learn", uri=f"sqlite:///{warehouse.parent}/catalog.db", warehouse=f"file://{warehouse}")


def test_transaction_groups_updates_into_one_metadata_file(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    n_meta = len(files(table_dir(t), ".metadata.json"))
    with t.transaction() as tx:
        tx.append(rows(2))
        tx.append(rows(2, start=2))
        tx.set_properties({"owner": "me"})
        tx.update_schema().add_column("age", LongType()).commit()
    assert len(files(table_dir(t), ".metadata.json")) == n_meta + 1       # metadata.json 은 한 번
    assert len(t.snapshots()) == 2                                         # 스냅샷은 append 마다
    assert t.properties["owner"] == "me" and "age" in t.schema().column_names
    assert t.scan().count() == 4


def test_exception_inside_transaction_commits_nothing(catalog):
    t = catalog.create_table("db.t", schema=SCHEMA)
    t.append(rows(1))
    [p0] = files(table_dir(t), ".parquet")
    with pytest.raises(RuntimeError, match="boom"):
        with t.transaction() as tx:
            tx.append(rows(1, start=1))
            raise RuntimeError("boom")
    assert len(t.snapshots()) == 1 and t.scan().count() == 1
    assert len(files(table_dir(t), ".parquet")) == 2                       # parquet 은 이미 썼다 (고아 파일) — 메타데이터에서만 안 보인다
    assert files(table_dir(t), ".parquet") != [p0]


NO_RETRY = {"commit.retry.num-retries": "0"}


def test_stale_object_commit_is_retried_and_rebased(catalog, warehouse, caplog):
    t1 = catalog.create_table("db.t", schema=SCHEMA)
    t2 = reopen(warehouse).load_table("db.t")                             # 같은 테이블을 보는 두 번째 객체
    t1.append(rows(1))
    s1 = t1.current_snapshot().snapshot_id
    assert t2.scan().count() == 0                                          # 오래된 객체는 옛 metadata.json 을 본다
    with caplog.at_level("WARNING"):
        t2.append(rows(1, start=1))                                        # 기본값: 충돌을 감지하면 refresh 하고 다시 적용한다
    assert "Commit failed due to a concurrent update, retrying (1/4)" in caplog.text
    assert t2.current_snapshot().parent_snapshot_id == s1                  # t1 의 커밋 위에 올라탔다
    assert t2.scan().count() == 2 and reopen(warehouse).load_table("db.t").scan().count() == 2
    assert t1.scan().count() == 1                                          # t1 은 여전히 오래됐다
    t1.refresh()
    assert t1.scan().count() == 2


def test_without_retry_stale_commit_fails_until_refresh(catalog, warehouse):
    t1 = catalog.create_table("db.t", schema=SCHEMA, properties=NO_RETRY)
    t2 = reopen(warehouse).load_table("db.t")
    t1.append(rows(1))
    n_meta, n_parquet = len(files(table_dir(t1), ".metadata.json")), len(files(table_dir(t1), ".parquet"))
    with pytest.raises(CommitFailedException, match="Requirement failed"):
        t2.append(rows(1, start=1))
    assert len(files(table_dir(t1), ".metadata.json")) == n_meta           # 요구조건 검사에서 떨어지면 metadata.json 은 안 쓴다
    assert len(files(table_dir(t1), ".parquet")) == n_parquet + 1          # parquet 은 커밋 전에 이미 썼다 → 고아 파일
    assert t1.metadata_location == reopen(warehouse).load_table("db.t").metadata_location
    assert reopen(warehouse).load_table("db.t").scan().count() == 1
    t2.refresh()
    t2.append(rows(1, start=1))
    assert reopen(warehouse).load_table("db.t").scan().count() == 2


def test_schema_change_then_stale_append_is_rebased_by_column_id(catalog, warehouse):
    t1 = catalog.create_table("db.t", schema=SCHEMA)
    t2 = reopen(warehouse).load_table("db.t")
    with t1.update_schema() as u:
        u.rename_column("name", "nick")
    t2.append(rows(1))                                                     # 옛 스키마('name') 로 쓴 parquet 이지만 열 ID 2 로 맞는다
    assert t2.schema().column_names == ["id", "nick"]
    assert reopen(warehouse).load_table("db.t").scan().to_arrow().to_pylist() == [{"id": 0, "nick": "n0"}]


def test_overlapping_deletes_conflict_disjoint_do_not(catalog, warehouse):
    t1 = catalog.create_table("db.t", schema=SCHEMA)
    t1.append(rows(10))
    t2 = reopen(warehouse).load_table("db.t")
    t1.delete("id < 5")                                                    # 파일 재작성 → id 5..9 가 든 새 파일이 생김
    with pytest.raises(Exception, match="Added data files were found matching the filter"):   # 재시도하면서 겹침을 발견 → ValidationException
        t2.delete("id >= 5")
    t2.refresh()
    t2.delete("id >= 5")
    assert reopen(warehouse).load_table("db.t").scan().count() == 0
    t3 = catalog.create_table("db.u", schema=SCHEMA)
    t3.append(rows(10))
    t3.append(rows(10, start=100))                                         # 파일 둘
    t4 = reopen(warehouse).load_table("db.u")
    t3.delete("id < 100")
    t4.delete("id >= 100")                                                 # 서로 다른 파일 → 재시도로 통과
    assert reopen(warehouse).load_table("db.u").scan().count() == 0


def _worker(args):
    warehouse, k, n = args
    t = reopen(warehouse).load_table("db.t")                              # NO_RETRY 테이블: 재시도는 우리가 한다
    retries = 0
    for i in range(n):
        while True:
            try:
                t.append(rows(1, start=k * 1000 + i))
                break
            except CommitFailedException:
                retries += 1
                time.sleep(random.uniform(0.01, 0.05))
                t.refresh()
    return retries


def test_two_processes_append_with_retry_lose_nothing(catalog, warehouse):
    catalog.create_table("db.t", schema=SCHEMA, properties=NO_RETRY)
    with ProcessPoolExecutor(2) as ex:
        retries = list(ex.map(_worker, [(warehouse, 1, 20), (warehouse, 2, 20)]))
    t = reopen(warehouse).load_table("db.t")
    assert t.scan().count() == 40 and len(t.snapshots()) == 40             # 한 건도 잃지 않았다
    assert sum(retries) > 0                                                # 충돌은 실제로 났다 (재시도로 해결)
    assert sorted(s.sequence_number for s in t.snapshots()) == list(range(1, 41))   # sequence number 도 빈틈 없이
