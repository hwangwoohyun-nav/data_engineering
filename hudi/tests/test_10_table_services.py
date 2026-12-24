"""notes/10-table-services.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import pytest

from tests.test_01_table_and_timeline import SCHEMA, props, timeline, write
from tests.test_03_cow_vs_mor import MOR, data_files

OP = "hoodie.datasource.write.operation"


def actions(path):
    """완료된 액션 목록 (타임라인 순)."""
    return [t.split(".")[-1] for t in timeline(path) if not t.endswith((".requested", ".inflight"))]


def pending(path):
    """완료 파일이 없는 instant 의 requested/inflight 파일. 완료된 커밋의 requested/inflight 파일은 지워지지 않고 남는다."""
    done = {t.split("_")[0] for t in timeline(path) if not t.endswith((".requested", ".inflight"))}
    return [t for t in timeline(path) if t.endswith((".requested", ".inflight")) and t.split(".")[0] not in done]


def commits(path):
    return [t.split("_")[0] for t in timeline(path) if t.endswith((".commit", ".deltacommit", ".replacecommit"))]


def slices(path, partition="p1"):
    return data_files(path / partition)[0]


def asof(spark, path, t):
    return sorted((r.id, r.name) for r in spark.read.format("hudi").option("as.of.instant", t).load(str(path)).collect())


def test_cleaner_keeps_latest_commits_and_breaks_older_time_travel(spark, tmp_dir):
    path = tmp_dir / "t"
    opts = {"hoodie.clean.commits.retained": "1"}                     # 기본 10
    write(spark, path, [(1, "v1", 100, "p1")], mode="overwrite", **opts)
    write(spark, path, [(1, "v2", 200, "p1")], **opts)
    c1, c2 = commits(path)
    assert len(slices(path)) == 2 and "clean" not in actions(path)     # 아직 지울 것이 없다
    write(spark, path, [(1, "v3", 300, "p1")], **opts)
    c3 = commits(path)[-1]
    assert actions(path)[-2:] == ["commit", "clean"]                   # 3번째 커밋 뒤 inline clean
    assert len(slices(path)) == 2                                      # c1 의 슬라이스가 지워져 2개만 남는다
    assert asof(spark, path, c3) == [(1, "v3")]
    for old in (c1, c2):
        with pytest.raises(Exception, match="Cleaner cleaned up the timestamp of interest"):
            asof(spark, path, old)
    # 예측: c1 만 실패(파일 없음). 실제: c2 의 슬라이스는 디스크에 남아 있어도 "retained=1" 이면 c2 도 거부된다 (clean 메타데이터의 earliestCommitToRetain 기준)
    clean_meta = (path / ".hoodie" / "timeline" / [t for t in timeline(path) if t.endswith(".clean")][0]).read_bytes()
    assert clean_meta[:4] == b"Obj\x01"                                 # clean 메타데이터도 Avro


def test_cleaner_file_versions_policy(spark, tmp_dir):
    path = tmp_dir / "t"
    opts = {"hoodie.clean.policy": "KEEP_LATEST_FILE_VERSIONS", "hoodie.clean.fileversions.retained": "1"}
    write(spark, path, [(1, "v1", 100, "p1")], mode="overwrite", **opts)
    write(spark, path, [(1, "v2", 200, "p1")], **opts)
    assert len(slices(path)) == 1                                      # 커밋 2개째부터 바로 옛 버전 삭제
    assert "clean" in actions(path)


def test_clean_async_off_and_manual_procedure(spark, tmp_dir):
    path = tmp_dir / "t"
    opts = {"hoodie.clean.automatic": "false", "hoodie.clean.commits.retained": "1"}
    for i in range(4):
        write(spark, path, [(1, f"v{i}", 100 + i, "p1")], mode="overwrite" if i == 0 else "append", **opts)
    assert len(slices(path)) == 4 and "clean" not in actions(path)     # 자동 clean 을 끄면 쌓인다
    spark.sql(f"CREATE TABLE t10_clean USING hudi LOCATION '{path}'")
    try:
        spark.sql("CALL run_clean(table => 't10_clean', retain_commits => 1)")
        assert "clean" in actions(path)
        assert len(slices(path)) == 2
        cleans = spark.sql("CALL show_cleans(table => 't10_clean')").collect()
        assert len(cleans) == 1 and cleans[0].total_files_deleted == 2
    finally:
        spark.sql("DROP TABLE t10_clean")


def test_manual_compaction_schedule_then_execute(spark, tmp_dir):
    path = tmp_dir / "mor"
    opts = {**MOR, "hoodie.compact.inline": "false"}
    write(spark, path, [(1, "v1", 100, "p1")], mode="overwrite", **opts)
    for i in range(2, 8):                                              # deltacommit 7개, inline 기본(5)보다 많지만 compaction 없음
        write(spark, path, [(1, f"v{i}", 100 * i, "p1")], **opts)
    parquet, logs = data_files(path / "p1")
    assert len(parquet) == 1 and len(logs) == 6
    assert "commit" not in actions(path)
    spark.sql(f"CREATE TABLE t10_mor USING hudi LOCATION '{path}'")
    try:
        spark.sql("CALL run_compaction(op => 'schedule', table => 't10_mor')")
        assert [p.split(".", 1)[1] for p in pending(path)] == ["compaction.requested"]   # 계획만 있다
        assert data_files(path / "p1")[0] == parquet                   # 아직 parquet 그대로
        shown = spark.sql("CALL show_compaction(table => 't10_mor')").collect()
        assert len(shown) == 1 and shown[0].operation_size == 1 and shown[0].state == "REQUESTED"
        # 예약된 compaction 이 있는 상태에서도 쓰기는 계속된다 (새 로그는 다음 compaction 몫)
        write(spark, path, [(1, "v8", 800, "p1")], **opts)
        spark.sql("CALL run_compaction(op => 'execute', table => 't10_mor')")
        parquet2, logs2 = data_files(path / "p1")
        assert len(parquet2) == 2                                      # 새 base 슬라이스
        acts = actions(path)
        assert acts[-2:] == ["commit", "deltacommit"]                  # compaction(commit) 의 instant 는 예약 시점이라 v8 deltacommit 보다 앞에 놓인다
        assert sorted((r.id, r.name) for r in spark.sql("SELECT id, name FROM t10_mor").collect()) == [(1, "v8")]
        ro = spark.read.format("hudi").option("hoodie.datasource.query.type", "read_optimized").load(str(path)).collect()
        assert [(r.id, r.name) for r in ro] == [(1, "v7")]             # v8 은 compaction 계획 뒤의 로그라 base 에 없다
    finally:
        spark.sql("DROP TABLE t10_mor")


def test_inline_clustering_merges_small_files(spark, tmp_dir):
    path = tmp_dir / "t"
    opts = {"hoodie.clustering.inline": "true", "hoodie.clustering.inline.max.commits": "3",
            "hoodie.clustering.plan.strategy.small.file.limit": str(10 * 1024 * 1024),   # 10MB 미만은 작은 파일
            "hoodie.clustering.plan.strategy.target.file.max.bytes": str(100 * 1024 * 1024),
            OP: "bulk_insert", "hoodie.clean.automatic": "false"}
    for i in range(3):
        write(spark, path, [(i * 10 + j, f"n{i}", 100, "p1") for j in range(10)], mode="overwrite" if i == 0 else "append", **opts)
    acts = actions(path)
    assert acts == ["commit", "commit", "commit", "replacecommit"]      # 3번째 커밋 뒤 clustering
    parquet = slices(path)
    assert len(parquet) == 7                                           # bulk_insert 는 입력 파티션(2)마다 파일 → 작은 파일 6개 + 합쳐진 1개 (옛 것은 clean 몫)
    df = spark.read.format("hudi").load(str(path))
    assert df.count() == 30
    assert len({r._hoodie_file_name for r in df.collect()}) == 1       # 읽기는 합쳐진 파일 하나만 본다
    spark.sql(f"CREATE TABLE t10_cl USING hudi LOCATION '{path}'")
    try:
        shown = spark.sql("CALL show_clustering(table => 't10_cl')").collect()
        assert len(shown) == 1 and shown[0].state == "COMPLETED" and shown[0].input_group_size == 1   # 그룹(합쳐질 묶음) 수. 파일 수가 아니다
    finally:
        spark.sql("DROP TABLE t10_cl")


def test_clustering_with_sort_columns(spark, tmp_dir):
    path = tmp_dir / "t"
    opts = {"hoodie.clustering.inline": "true", "hoodie.clustering.inline.max.commits": "2",
            "hoodie.clustering.plan.strategy.small.file.limit": str(10 * 1024 * 1024),
            "hoodie.clustering.plan.strategy.sort.columns": "name", OP: "bulk_insert"}
    write(spark, path, [(i, f"n{9 - i}", 100, "p1") for i in range(10)], mode="overwrite", **opts)   # name 역순
    write(spark, path, [(10 + i, f"m{9 - i}", 100, "p1") for i in range(10)], **opts)
    assert actions(path)[-1] == "replacecommit"
    names = [r.name for r in spark.read.format("hudi").load(str(path)).collect()]
    assert names == sorted(names)                                      # 파일 안이 name 순으로 정렬돼 있다


def test_archival_moves_old_instants_to_history(spark, tmp_dir):
    path = tmp_dir / "t"
    opts = {"hoodie.keep.min.commits": "4", "hoodie.keep.max.commits": "5", "hoodie.clean.commits.retained": "2"}
    for i in range(8):
        write(spark, path, [(1, f"v{i}", 100 + i, "p1")], mode="overwrite" if i == 0 else "append", **opts)
    active = commits(path)
    assert len(active) < 8                                             # 활성 타임라인에서 빠진 커밋이 있다
    history = path / ".hoodie" / "timeline" / "history"
    names = sorted(f.name for f in history.iterdir() if not f.name.startswith("."))
    assert any(n.endswith(".parquet") for n in names) and "manifest_1" in names and "_version_" in names   # 1.x LSM 아카이브: parquet + manifest
    spark.sql(f"CREATE TABLE t10_arch USING hudi LOCATION '{path}'")
    try:
        # 예측: show_archived_commits 로 보인다. 실제: 0건 (LSM 아카이브를 읽지 못한다). show_timeline(show_archived) 로 본다
        assert spark.sql("CALL show_archived_commits(table => 't10_arch')").collect() == []
        tl = spark.sql("CALL show_timeline(table => 't10_arch', show_archived => true)").collect()
        assert {r.timeline_type for r in tl} == {"ACTIVE"}             # show_archived 를 줘도 1.x LSM 아카이브는 안 나온다
        assert len(spark.sql("CALL show_commits(table => 't10_arch')").collect()) == len(active)
        # 아카이브된 커밋보다 앞에서 시작하는 증분 쿼리는 그냥 된다 (현재 상태)
        df = spark.read.format("hudi").option("hoodie.datasource.query.type", "incremental").option("hoodie.datasource.read.begin.instanttime", "0").load(str(path))
        assert [(r.id, r.name) for r in df.collect()] == [(1, "v7")]
        with pytest.raises(Exception, match="Unsupported query instant time format: 0"):   # as.of 는 형식을 가린다
            spark.read.format("hudi").option("as.of.instant", "0").load(str(path)).count()
    finally:
        spark.sql("DROP TABLE t10_arch")
