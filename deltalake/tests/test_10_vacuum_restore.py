"""notes/10-vacuum-restore.md 의 증거. vacuum 은 로그가 더 이상 가리키지 않는 parquet 을 물리 삭제하고, restore 는 옛 버전을 새 커밋으로 되살린다."""
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import DeltaError

from conftest import read


@pytest.fixture
def table(tmp_path):
    """v0: [1,2] → v1: overwrite [3] → v2: overwrite [4]. 디스크 parquet 3개, 활성 1개."""
    t = tmp_path / "t"
    write_deltalake(t, pa.table({"id": [1, 2]}))
    write_deltalake(t, pa.table({"id": [3]}), mode="overwrite")
    write_deltalake(t, pa.table({"id": [4]}), mode="overwrite")
    return t


def test_vacuum_is_dry_run_by_default_and_refuses_short_retention(table):
    dt = DeltaTable(table)
    assert dt.vacuum() == []                                                  # 기본 168시간 보존: 방금 만든 파일은 대상이 아니다
    with pytest.raises(DeltaError, match="minimum retention for vacuum is configured to be greater than 168 hours"):
        dt.vacuum(retention_hours=0)                                          # 안전장치
    assert len(list(table.glob("*.parquet"))) == 3


def test_vacuum_deletes_unreferenced_files_and_breaks_time_travel(table):
    candidates = DeltaTable(table).vacuum(retention_hours=0, enforce_retention_duration=False)   # dry_run=True
    assert len(candidates) == 2 and len(list(table.glob("*.parquet"))) == 3   # 후보만 보여 준다
    deleted = DeltaTable(table).vacuum(retention_hours=0, enforce_retention_duration=False, dry_run=False)
    assert sorted(deleted) == sorted(candidates) and len(list(table.glob("*.parquet"))) == 1
    assert read(table).column("id").to_pylist() == [4]                        # 최신은 멀쩡
    assert [h["operation"] for h in DeltaTable(table).history()][:2] == ["VACUUM END", "VACUUM START"]   # 로그에 기록된다
    old = DeltaTable(table, version=0)                                        # 로그는 남아 있어 객체는 만들어지지만
    assert old.version() == 0
    with pytest.raises(Exception, match="Failed to fetch metadata for file|No such file|not found"):
        old.to_pyarrow_table(engine="datafusion")                             # 파일이 없어 읽기는 실패


def test_restore_is_a_new_commit_that_re_adds_old_files(table):
    m = DeltaTable(table).restore(0)
    assert m == {"numRemovedFile": 1, "numRestoredFile": 1}
    dt = DeltaTable(table)
    assert dt.version() == 3 and read(dt).column("id").to_pylist() == [1, 2]  # 버전이 뒤로 가는 게 아니라 앞으로 간다
    assert [(h["version"], h["operation"]) for h in dt.history()][:2] == [(3, "RESTORE"), (2, "WRITE")]
    assert len(list(table.glob("*.parquet"))) == 3                            # 파일을 복사하지 않고 로그만 바꿨다
    DeltaTable(table).restore(2)                                              # 되돌리기도 그냥 또 다른 restore
    assert read(table).column("id").to_pylist() == [4] and DeltaTable(table).version() == 4


def test_restore_after_vacuum_cannot_bring_the_data_back(table):
    DeltaTable(table).vacuum(retention_hours=0, enforce_retention_duration=False, dry_run=False)
    with pytest.raises(DeltaError, match="Find missing file .* when restore"):
        DeltaTable(table).restore(0)                                          # 로그는 있어도 파일이 없다
    m = DeltaTable(table).restore(0, ignore_missing_files=True)               # 커밋은 되지만
    assert m == {"numRemovedFile": 1, "numRestoredFile": 1} and DeltaTable(table).version() == 5
    with pytest.raises(Exception, match="not found|No such file"):
        read(table)                                                           # 없는 파일을 가리키는 깨진 버전이 된다
    DeltaTable(table).restore(2)                                              # 최신 데이터는 파일이 남아 있어 복구 가능
    assert read(table).column("id").to_pylist() == [4]


def test_vacuum_after_optimize_reclaims_the_small_files(tmp_path):
    t = tmp_path / "o"
    for i in range(20):
        write_deltalake(t, pa.table({"id": [i]}), mode="append" if i else "error")
    DeltaTable(t).optimize.compact()
    assert len(list(t.glob("*.parquet"))) == 21
    deleted = DeltaTable(t).vacuum(retention_hours=0, enforce_retention_duration=False, dry_run=False)
    assert len(deleted) == 20 and len(list(t.glob("*.parquet"))) == 1 and DeltaTable(t).count() == 20
