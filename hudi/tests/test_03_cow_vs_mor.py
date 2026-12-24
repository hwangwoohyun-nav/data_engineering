"""notes/03-cow-vs-mor.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import pytest

from tests.test_01_table_and_timeline import props, timeline, write

MOR = {"hoodie.datasource.write.table.type": "MERGE_ON_READ"}
OP = "hoodie.datasource.write.operation"


def data_files(path):
    """파티션 디렉터리 안의 (parquet 목록, log 목록). .hoodie 는 뺀다."""
    files = [p for p in path.rglob("*") if p.is_file() and ".hoodie" not in p.parts and p.suffix != ".crc"]
    # 로그 파일은 숨김 파일이다: .<fileId>_<baseInstant>.log.<버전>_<writeToken>
    return sorted(p.name for p in files if p.suffix == ".parquet"), sorted(p.name for p in files if ".log." in p.name)


def actions(path):
    return [t for t in timeline(path) if not t.endswith((".requested", ".inflight"))]


def read(spark, path, query_type=None):
    r = spark.read.format("hudi")
    if query_type:
        r = r.option("hoodie.datasource.query.type", query_type)
    return sorted((x.id, x.name, x.ts) for x in r.load(str(path)).collect())


def test_mor_upsert_appends_log_instead_of_rewriting_parquet(spark, tmp_dir):
    path = tmp_dir / "mor"
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 200, "p1")], mode="overwrite", **MOR)
    assert props(path)["hoodie.table.type"] == "MERGE_ON_READ"
    parquet0, log0 = data_files(path)
    assert len(parquet0) == 1 and log0 == []                       # 첫 쓰기는 base parquet
    assert actions(path)[-1].endswith(".deltacommit")              # MOR 의 쓰기는 deltacommit

    write(spark, path, [(1, "a2", 300, "p1")], **MOR)
    parquet1, log1 = data_files(path)
    assert parquet1 == parquet0 and len(log1) == 1                 # parquet 은 그대로, .log 하나 추가
    file_id = parquet0[0].split("_")[0]
    assert log1[0].startswith("." + file_id + "_")                 # 같은 파일 그룹에 붙는다 (숨김 파일)
    base_instant = parquet0[0].split("_")[-1].removesuffix(".parquet")
    delta_instant = actions(path)[-1].split("_")[0]
    assert f"_{base_instant}.log.1_" not in log1[0]                 # 예측: base 파일의 instant. 실제: 로그를 쓴 deltacommit 의 instant
    assert f"_{delta_instant}.log.1_" in log1[0]
    assert read(spark, path) == [(1, "a2", 300), (2, "b", 200)]


def test_cow_rewrites_parquet_every_time(spark, tmp_dir):
    path = tmp_dir / "cow"
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 200, "p1")], mode="overwrite")
    write(spark, path, [(1, "a2", 300, "p1")])
    parquet, log = data_files(path)
    assert len(parquet) == 2 and log == []
    assert actions(path)[-1].endswith(".commit")


def test_mor_delete_goes_to_log(spark, tmp_dir):
    path = tmp_dir / "mor"
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 200, "p1")], mode="overwrite", **MOR)
    write(spark, path, [(2, "x", 0, "p1")], **MOR, **{OP: "delete"})
    parquet, log = data_files(path)
    assert len(parquet) == 1 and len(log) == 1                     # 삭제도 로그 블록
    assert read(spark, path) == [(1, "a", 100)]


def test_read_optimized_ignores_logs(spark, tmp_dir):
    path = tmp_dir / "mor"
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 200, "p1")], mode="overwrite", **MOR)
    write(spark, path, [(1, "a2", 300, "p1")], **MOR)                  # 갱신만
    assert read(spark, path) == [(1, "a2", 300), (2, "b", 200)]       # snapshot(기본): base + log 병합
    assert read(spark, path, "read_optimized") == [(1, "a", 100), (2, "b", 200)]   # RO: base parquet 만 → 옛 값


def test_mor_inserts_into_small_file_group_rewrite_base_file(spark, tmp_dir):
    """예측: MOR 은 항상 로그만 쓴다. 실제: 새 키가 작은 파일 그룹에 배정되면 base parquet 을 다시 쓴다(갱신까지 같이)."""
    path = tmp_dir / "mor"
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 200, "p1")], mode="overwrite", **MOR)
    write(spark, path, [(1, "a2", 300, "p1"), (3, "c", 300, "p1")], **MOR)   # 갱신 + 신규 키
    parquet, log = data_files(path)
    assert len(parquet) == 2 and log == []                                 # 로그 없이 같은 파일 그룹의 새 parquet 슬라이스
    assert len({p.split("_")[0] for p in parquet}) == 1
    assert read(spark, path, "read_optimized") == [(1, "a2", 300), (2, "b", 200), (3, "c", 300)]   # RO 에도 갱신이 보인다

    # 작은 파일 병합을 끄면 예측대로: 신규 키는 새 파일 그룹(parquet), 갱신은 로그
    path2 = tmp_dir / "mor_nosmall"
    opts = {**MOR, "hoodie.parquet.small.file.limit": "0"}
    write(spark, path2, [(1, "a", 100, "p1"), (2, "b", 200, "p1")], mode="overwrite", **opts)
    write(spark, path2, [(1, "a2", 300, "p1"), (3, "c", 300, "p1")], **opts)
    parquet, log = data_files(path2)
    assert len(parquet) == 2 and len(log) == 1
    assert len({p.split("_")[0] for p in parquet}) == 2                   # 파일 그룹 2개
    assert read(spark, path2, "read_optimized") == [(1, "a", 100), (2, "b", 200), (3, "c", 300)]


def test_inline_compaction_after_n_delta_commits(spark, tmp_dir):
    path = tmp_dir / "mor"
    opts = {**MOR, "hoodie.compact.inline.max.delta.commits": "3"}   # 기본 5. 테스트는 3
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite", **opts)
    write(spark, path, [(1, "a2", 200, "p1")], **opts)
    assert [a.split(".")[-1] for a in actions(path)] == ["deltacommit", "deltacommit"]
    write(spark, path, [(1, "a3", 300, "p1")], **opts)                 # 3번째 deltacommit → compaction
    acts = [a.split(".")[-1] for a in actions(path)]
    assert acts == ["deltacommit", "deltacommit", "deltacommit", "commit"]   # compaction 의 완료 액션은 commit
    parquet, log = data_files(path)
    assert len(parquet) == 2 and len(log) == 2                     # 새 base parquet 슬라이스. 옛 parquet/log 는 남는다 (clean 몫)
    assert read(spark, path, "read_optimized") == [(1, "a3", 300)]   # compaction 뒤에는 RO 도 최신

    write(spark, path, [(1, "a4", 400, "p1")], **opts)
    parquet2, log2 = data_files(path)
    assert len(parquet2) == 2 and len(log2) == 3                    # 다시 로그부터
    assert read(spark, path, "read_optimized") == [(1, "a3", 300)]
    assert read(spark, path) == [(1, "a4", 400)]


def test_bytes_written_cow_vs_mor(spark, tmp_dir):
    """같은 1행 갱신을 10번: COW 는 매번 parquet 전체, MOR 은 작은 로그 블록."""
    def total_bytes(path):
        return sum(p.stat().st_size for p in path.rglob("*") if p.is_file() and ".hoodie" not in p.parts and not p.name.endswith(".crc"))
    base = [(i, f"n{i}", 100, "p1") for i in range(1000)]
    cow, mor = tmp_dir / "cow", tmp_dir / "mor"
    write(spark, cow, base, mode="overwrite")
    write(spark, mor, base, mode="overwrite", **{**MOR, "hoodie.compact.inline": "false"})
    cow0, mor0 = total_bytes(cow), total_bytes(mor)
    for i in range(5):
        write(spark, cow, [(1, f"u{i}", 200 + i, "p1")])
        write(spark, mor, [(1, f"u{i}", 200 + i, "p1")], **{**MOR, "hoodie.compact.inline": "false"})
    cow_growth, mor_growth = total_bytes(cow) - cow0, total_bytes(mor) - mor0
    assert cow_growth > 5 * mor_growth                             # 로그 블록이 훨씬 작다
    assert read(spark, cow)[1] == (1, "u4", 204) and read(spark, mor)[1] == (1, "u4", 204)
