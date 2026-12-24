"""notes/02-write-operations.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import pytest

from tests.test_01_table_and_timeline import SCHEMA, props, timeline, write

OP = "hoodie.datasource.write.operation"


def rows(spark, path, *cols):
    cols = cols or ("id", "name", "ts")
    return sorted(tuple(r) for r in spark.read.format("hudi").load(str(path)).select(*cols).collect())


def parquets(path):
    return sorted(p for p in path.rglob("*.parquet") if ".hoodie" not in p.parts)


def test_default_operation_is_upsert_and_dedups_batch(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite")
    # 배치 안에 같은 키 두 번: precombine(ts) 가 큰 쪽만 남는다
    write(spark, path, [(1, "x", 50, "p1"), (1, "y", 300, "p1")])
    assert rows(spark, path) == [(1, "y", 300)]
    assert props(path)["hoodie.record.merge.mode"] == "EVENT_TIME_ORDERING"


def test_event_time_ordering_rejects_older_record(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "new", 200, "p1")], mode="overwrite")
    write(spark, path, [(1, "late-old", 100, "p1")])              # 나중 커밋이지만 ts 가 작다
    assert rows(spark, path) == [(1, "new", 200)]                   # 기존 값이 이긴다
    assert len([t for t in timeline(path) if t.endswith(".commit")]) == 2   # 커밋은 됐다 (내용만 안 바뀜)


def test_commit_time_ordering_always_takes_latest_commit(spark, tmp_dir):
    # 테이블 속성 키(hoodie.record.merge.mode)를 쓰기 옵션으로 주면 precombine 이 있을 때 조용히 무시된다
    ignored = tmp_dir / "ignored"
    write(spark, ignored, [(1, "new", 200, "p1")], mode="overwrite", **{"hoodie.record.merge.mode": "COMMIT_TIME_ORDERING"})
    assert props(ignored)["hoodie.record.merge.mode"] == "EVENT_TIME_ORDERING"

    # 쓰기 쪽 키는 hoodie.write.record.merge.mode
    path = tmp_dir / "t"
    write(spark, path, [(1, "new", 200, "p1")], mode="overwrite", **{"hoodie.write.record.merge.mode": "COMMIT_TIME_ORDERING"})
    assert props(path)["hoodie.record.merge.mode"] == "COMMIT_TIME_ORDERING"
    write(spark, path, [(1, "late-old", 100, "p1")])
    assert rows(spark, path) == [(1, "late-old", 100)]              # 커밋 순서만 본다

    # precombine 필드가 없으면 기본이 COMMIT_TIME_ORDERING 이다
    nopre = tmp_dir / "nopre"
    (spark.createDataFrame([(1, "new", 200, "p1")], SCHEMA).write.format("hudi").option("hoodie.table.name", "t")
     .option("hoodie.datasource.write.recordkey.field", "id").mode("overwrite").save(str(nopre)))
    assert props(nopre)["hoodie.record.merge.mode"] == "COMMIT_TIME_ORDERING"
    assert "hoodie.table.ordering.fields" not in props(nopre)


def test_merge_mode_is_table_property_not_per_write(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "new", 200, "p1")], mode="overwrite")   # EVENT_TIME_ORDERING 으로 만들어짐
    with pytest.raises(Exception, match="Config conflict.*\n.*merge.mode"):   # 쓰기마다 바꿀 수 없다
        write(spark, path, [(1, "late-old", 100, "p1")], **{"hoodie.write.record.merge.mode": "COMMIT_TIME_ORDERING"})
    assert rows(spark, path) == [(1, "new", 200)]


def test_insert_skips_index_and_allows_duplicates(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite")
    write(spark, path, [(1, "b", 200, "p1"), (1, "c", 300, "p1")], **{OP: "insert"})
    assert rows(spark, path) == [(1, "a", 100), (1, "b", 200), (1, "c", 300)]   # 같은 키 3행
    groups = {r[0].split("_")[0] for r in rows(spark, path, "_hoodie_file_name")}
    assert len(groups) == 1                                           # 작은 파일 그룹에 끼워 넣는다 (small file handling)
    # 이후 upsert 는 파일 그룹 안에서 처음 만난 같은 키 하나만 바꾸고 나머지 중복은 그대로 둔다
    write(spark, path, [(1, "d", 400, "p1")])
    assert rows(spark, path) == [(1, "b", 200), (1, "c", 300), (1, "d", 400)]


def test_bulk_insert_writes_without_index(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite", **{OP: "bulk_insert"})
    write(spark, path, [(1, "b", 200, "p1")], **{OP: "bulk_insert"})
    assert rows(spark, path) == [(1, "a", 100), (1, "b", 200)]
    assert len(parquets(path)) == 2                                   # 기존 파일 그룹을 보지 않고 새 파일을 만든다
    keys = {r[0] for r in rows(spark, path, "_hoodie_record_key")}
    assert keys == {"1"}                                              # 메타 컬럼은 채워진다


def test_delete_by_key(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 200, "p1"), (3, "c", 300, "p2")], mode="overwrite")
    before = parquets(path)
    write(spark, path, [(2, "ignored", 0, "p1")], **{OP: "delete"})   # 키/파티션만 본다. name/ts 는 무시
    assert rows(spark, path) == [(1, "a", 100), (3, "c", 300)]
    after = parquets(path)
    assert len(after) == len(before) + 1                               # p1 파일 그룹만 새 슬라이스. p2 는 그대로
    assert [p for p in after if p.parent.name == "p2"] == [p for p in before if p.parent.name == "p2"]
    assert timeline(path)[-1].endswith(".commit")                      # delete 도 그냥 commit


def test_insert_overwrite_replaces_only_touched_partitions(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 200, "p1"), (3, "c", 300, "p2")], mode="overwrite")
    write(spark, path, [(9, "z", 900, "p1")], **{OP: "insert_overwrite"})
    assert rows(spark, path) == [(3, "c", 300), (9, "z", 900)]        # p1 은 통째로 교체, p2 는 그대로
    assert any(t.endswith(".replacecommit") for t in timeline(path))
    assert len([p for p in parquets(path) if p.parent.name == "p1"]) == 2   # 옛 파일은 디스크에 남는다 (clean 전까지)


def test_insert_overwrite_table_replaces_everything(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1"), (3, "c", 300, "p2")], mode="overwrite")
    write(spark, path, [(9, "z", 900, "p1")], **{OP: "insert_overwrite_table"})
    assert rows(spark, path) == [(9, "z", 900)]
    assert (path / "p2").is_dir() and len(parquets(path / "p2")) == 1   # p2 디렉터리와 파일은 남아 있지만 읽히지 않는다
    assert sorted(t.split(".")[-1] for t in timeline(path) if not t.endswith((".requested", ".inflight"))) == ["commit", "replacecommit"]


def test_overwrite_savemode_vs_insert_overwrite_table(spark, tmp_dir):
    """SaveMode.overwrite 는 테이블을 지우고 다시 만들고, insert_overwrite_table 은 타임라인을 이어 간다."""
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite")
    write(spark, path, [(2, "b", 200, "p1")], mode="overwrite")
    assert len([t for t in timeline(path) if t.endswith(".commit")]) == 1
    write(spark, path, [(3, "c", 300, "p1")], **{OP: "insert_overwrite_table"})
    assert len([t for t in timeline(path) if t.endswith((".commit", ".replacecommit"))]) == 2
