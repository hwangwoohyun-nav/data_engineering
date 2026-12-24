"""notes/03-concurrency.md 의 증거. DeltaTable 객체 두 개가 같은 스냅샷을 보고 각자 쓰면 무슨 일이 생기는지 본다."""
import threading

import pyarrow as pa
import pytest
from deltalake import CommitProperties, DeltaTable, write_deltalake
from deltalake.exceptions import CommitFailedError


def ids(path) -> list[int]:
    return sorted(DeltaTable(path).to_pyarrow_table(engine="datafusion").column("id").to_pylist())


@pytest.fixture
def table(tmp_path):
    t = tmp_path / "t"
    write_deltalake(t, pa.table({"id": [1, 2], "k": ["a", "b"]}))
    return t


def test_stale_append_after_append_is_rebased_not_rejected(table):
    a, b = DeltaTable(table), DeltaTable(table)                              # 둘 다 버전 0 을 본다
    write_deltalake(a, pa.table({"id": [3], "k": ["c"]}), mode="append")
    write_deltalake(b, pa.table({"id": [4], "k": ["d"]}), mode="append")     # b 는 버전 1 의 존재를 몰랐다
    assert (a.version(), b.version(), DeltaTable(table).version()) == (1, 2, 2)   # 거부 대신 버전 2 로 재시도
    assert ids(table) == [1, 2, 3, 4]                                        # 양쪽 다 들어갔다


def test_append_after_a_concurrent_overwrite_is_rejected(table):
    a, b = DeltaTable(table), DeltaTable(table)
    write_deltalake(a, pa.table({"id": [9], "k": ["z"]}), mode="overwrite")  # 버전 0 의 파일을 remove
    with pytest.raises(CommitFailedError, match="a concurrent transaction deleted data this operation read"):
        write_deltalake(b, pa.table({"id": [5], "k": ["e"]}), mode="append")
    assert ids(table) == [9] and DeltaTable(table).version() == 1            # b 의 쓰기는 흔적이 없다


def test_two_deletes_on_the_same_rows_conflict_but_delete_after_append_does_not(table):
    a, b = DeltaTable(table), DeltaTable(table)
    a.delete("id = 1")
    with pytest.raises(CommitFailedError, match="deleted data this operation read"):
        b.delete("id = 1")                                                   # 같은 파일을 둘 다 다시 쓰려 했다
    a, b = DeltaTable(table), DeltaTable(table)
    write_deltalake(a, pa.table({"id": [3], "k": ["c"]}), mode="append")
    b.delete("id = 2")                                                       # append 는 새 파일만 추가 → 충돌 없음
    assert ids(table) == [3] and DeltaTable(table).version() == 3


def test_parallel_appends_all_succeed_with_automatic_retries(table):
    errors = []

    def writer(i):
        try:
            write_deltalake(table, pa.table({"id": [i], "k": ["p"]}), mode="append")
        except Exception as e:
            errors.append(type(e).__name__)

    threads = [threading.Thread(target=writer, args=(i,)) for i in range(10, 18)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    assert errors == [] and DeltaTable(table).version() == 8 and ids(table) == [1, 2] + list(range(10, 18))
    retries = [h["operationMetrics"]["num_retries"] for h in DeltaTable(table).history() if h["version"] > 0]
    assert max(retries) >= 1                                                 # 누군가는 한 번 이상 재시도했다


def test_max_commit_retries_zero_turns_the_race_into_an_error(table):
    a, b = DeltaTable(table), DeltaTable(table)
    write_deltalake(a, pa.table({"id": [3], "k": ["c"]}), mode="append")
    with pytest.raises(CommitFailedError):
        write_deltalake(b, pa.table({"id": [4], "k": ["d"]}), mode="append",
                        commit_properties=CommitProperties(max_commit_retries=0))
    assert ids(table) == [1, 2, 3]


def test_the_log_file_name_is_the_version_and_the_lock(table):
    """버전 N 의 커밋 = `_delta_log/N.json` 을 '없을 때만 생성'. 누가 먼저 그 이름을 만들었으면 writer 는 그것을
    커밋으로 읽고 N+1 을 쓴다. 같은 이름을 두 번 만드는 일은 없다 (로컬 FS 는 atomic rename, S3 는 conditional put)."""
    log = table / "_delta_log"
    (log / "00000000000000000001.json").write_text("")                      # 다른 writer 가 버전 1 을 선점했다고 치자
    assert DeltaTable(table).version() == 1                                  # 빈 커밋이라도 버전으로 센다
    write_deltalake(table, pa.table({"id": [3], "k": ["c"]}), mode="append")
    assert DeltaTable(table).version() == 2                                  # 1 을 덮지 않고 2 를 쓴다
    assert sorted(p.name for p in log.iterdir()) == [f"{i:020d}.json" for i in range(3)]
