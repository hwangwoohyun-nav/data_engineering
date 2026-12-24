"""notes/11-concurrency.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상.
두 writer 는 같은 SparkSession 안의 파이썬 스레드 2개다 (py4j 는 스레드마다 연결을 쓴다). 배치를 크게 해서 쓰기가 겹치게 만든다."""
import shutil
import threading
import time

import pytest
from pyspark.errors import AnalysisException

from tests.test_01_table_and_timeline import SCHEMA, timeline
from tests.test_03_cow_vs_mor import MOR, data_files

OCC = {"hoodie.write.concurrency.mode": "optimistic_concurrency_control",
       "hoodie.cleaner.policy.failed.writes": "LAZY",
       "hoodie.write.lock.provider": "org.apache.hudi.client.transaction.lock.InProcessLockProvider"}
N = 20_000


def writer(spark, path, rows, mode="append", **opts):
    def run():
        w = (spark.createDataFrame(rows, SCHEMA).write.format("hudi")
             .option("hoodie.table.name", "t")
             .option("hoodie.datasource.write.recordkey.field", "id")
             .option("hoodie.datasource.write.precombine.field", "ts")
             .option("hoodie.datasource.write.partitionpath.field", "part"))
        for k, v in opts.items():
            w = w.option(k, v)
        w.mode(mode).save(str(path))
    return run


def run_concurrently(*fns):
    """각 함수를 스레드로 동시에 돌리고 예외 목록(없으면 None) 을 돌려준다."""
    errors = [None] * len(fns)

    def wrap(i, fn):
        try:
            fn()
        except Exception as e:                                  # noqa: BLE001
            errors[i] = e

    threads = [threading.Thread(target=wrap, args=(i, fn)) for i, fn in enumerate(fns)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(300)
    return errors


def completed(path):
    return [t for t in timeline(path) if t.endswith((".commit", ".deltacommit"))]


def rows(spark, path, ids):
    df = spark.read.format("hudi").load(str(path)).filter(f"id in ({','.join(map(str, ids))})")
    return sorted((r.id, r.name) for r in df.collect())


def base(spark, path, **opts):
    writer(spark, path, [(i, "base", 100, "p1" if i % 2 == 0 else "p2") for i in range(N)], mode="overwrite", **opts)()


def test_single_writer_mode_has_no_conflict_detection(spark, tmp_dir):
    path = tmp_dir / "t"
    base(spark, path)
    errs = run_concurrently(writer(spark, path, [(i, "A", 200, "p1") for i in range(0, N, 2)]),
                            writer(spark, path, [(i, "B", 300, "p1") for i in range(0, N, 2)]))
    assert errs == [None, None]                                     # 둘 다 성공한다. 서로를 모른다
    assert len(completed(path)) == 3
    names = {r[1] for r in rows(spark, path, range(0, 20, 2))}
    assert names == {"B"} or names == {"A"}                         # 나중에 커밋된 쪽이 통째로 이긴다 (파일 슬라이스 단위)


def test_occ_requires_lock_provider(spark, tmp_dir):
    path = tmp_dir / "t"
    # 예측: "lock provider 가 필요하다" 는 메시지. 실제: Spark 4 가 DATA_SOURCE_EXTERNAL_ERROR 로 감싸 원인 문장은 드라이버 로그에만 남는다
    with pytest.raises(AnalysisException, match="DATA_SOURCE_EXTERNAL_ERROR") as exc:
        writer(spark, path, [(1, "a", 100, "p1")], mode="overwrite",
               **{"hoodie.write.concurrency.mode": "optimistic_concurrency_control"})()
    assert "lock" not in str(exc.value).lower()
    assert not (path / ".hoodie" / "timeline").exists() or completed(path) == []   # 커밋은 없다


def test_occ_same_file_group_conflict(spark, tmp_dir):
    path = tmp_dir / "t"
    base(spark, path, **OCC)
    errs = run_concurrently(writer(spark, path, [(i, "A", 200, "p1") for i in range(0, N, 2)], **OCC),
                            writer(spark, path, [(i, "B", 300, "p1") for i in range(0, N, 2)], **OCC))
    failed = [e for e in errs if e is not None]
    assert len(failed) == 1                                         # 같은 파일 그룹 → 하나는 충돌로 실패
    assert "HoodieWriteConflictException" in str(failed[0])
    assert len(completed(path)) == 2                                # base + 성공한 하나
    winner = "A" if errs[0] is None else "B"
    assert {r[1] for r in rows(spark, path, range(0, 20, 2))} == {winner}
    # 실패한 writer 의 inflight 는 LAZY 정책이라 남아 있다가 다음 쓰기/clean 이 치운다
    assert any(t.endswith(".inflight") and t.split(".")[0] not in {c.split("_")[0] for c in completed(path)} for t in timeline(path))


def test_occ_different_partitions_both_succeed(spark, tmp_dir):
    path = tmp_dir / "t"
    base(spark, path, **OCC)
    errs = run_concurrently(writer(spark, path, [(i, "A", 200, "p1") for i in range(0, N, 2)], **OCC),
                            writer(spark, path, [(i, "B", 300, "p2") for i in range(1, N, 2)], **OCC))
    assert errs == [None, None]
    assert len(completed(path)) == 3
    assert rows(spark, path, [0, 1]) == [(0, "A"), (1, "B")]


def test_filesystem_lock_provider_uses_transient_lock_file(spark, tmp_dir):
    """예측: .hoodie/.locks/ 디렉터리가 남는다. 실제: 쓰는 동안만 .hoodie/lock 파일이 있다가 풀리면 지워진다."""
    path = tmp_dir / "t"
    opts = {**OCC, "hoodie.write.lock.provider": "org.apache.hudi.client.transaction.lock.FileSystemBasedLockProvider"}
    base(spark, path, **opts)
    seen, stop = set(), threading.Event()

    def watch():
        while not stop.is_set():
            seen.update(str(x.relative_to(path)) for x in (path / ".hoodie").glob("*lock*"))
            time.sleep(0.02)

    t = threading.Thread(target=watch)
    t.start()
    errs = run_concurrently(writer(spark, path, [(i, "A", 200, "p1") for i in range(0, N, 2)], **opts),
                            writer(spark, path, [(i, "B", 300, "p2") for i in range(1, N, 2)], **opts))
    stop.set()
    t.join()
    assert errs == [None, None] and len(completed(path)) == 3
    assert ".hoodie/lock" in seen                                   # 쓰는 동안 존재
    assert not (path / ".hoodie" / "lock").exists()                 # 끝나면 사라진다
    assert not (path / ".hoodie" / ".locks").exists()


def test_non_blocking_concurrency_control_merges_both(spark, tmp_dir):
    path = tmp_dir / "mor"
    nbcc = {**MOR, "hoodie.write.concurrency.mode": "NON_BLOCKING_CONCURRENCY_CONTROL",
            "hoodie.index.type": "BUCKET", "hoodie.bucket.index.num.buckets": "2", "hoodie.bucket.index.hash.field": "id",
            "hoodie.write.lock.provider": "org.apache.hudi.client.transaction.lock.InProcessLockProvider",
            "hoodie.cleaner.policy.failed.writes": "LAZY", "hoodie.compact.inline": "false"}
    # 예측: NBCC 설정으로 테이블을 만들 수 있다. 실제: 첫 쓰기(테이블 생성) 는 "MOR + simple bucket index 가 필요" 로 거부되고 빈 .hoodie 만 남는다
    with pytest.raises(Exception, match="Non-blocking concurrency control requires the MOR table with simple bucket index"):
        base(spark, path, **nbcc)
    assert (path / ".hoodie").exists() and completed(path) == []
    shutil.rmtree(path)
    base(spark, path, **{k: v for k, v in nbcc.items() if "concurrency" not in k and "lock" not in k and "failed.writes" not in k})   # 먼저 MOR+bucket 으로 만든다
    errs = run_concurrently(writer(spark, path, [(i, "A", 200, "p1") for i in range(0, N, 2)], **nbcc),
                            writer(spark, path, [(i, "B", 300, "p1") for i in range(0, N, 2)], **nbcc))
    assert errs == [None, None]                                     # 같은 파일 그룹이어도 둘 다 성공
    assert len(completed(path)) == 3
    assert {r[1] for r in rows(spark, path, range(0, 20, 2))} == {"B"}   # 읽을 때 ordering 필드(ts) 로 병합 → ts 300 인 B
    _, logs = data_files(path / "p1")
    assert len(logs) >= 2                                           # writer 마다 로그 파일


def test_nbcc_requires_mor_and_bucket_index(spark, tmp_dir):
    path = tmp_dir / "cow"
    with pytest.raises(Exception, match="(?i)non.?blocking|MERGE_ON_READ|bucket"):
        writer(spark, path, [(1, "a", 100, "p1")], mode="overwrite",
               **{"hoodie.write.concurrency.mode": "NON_BLOCKING_CONCURRENCY_CONTROL",
                  "hoodie.write.lock.provider": "org.apache.hudi.client.transaction.lock.InProcessLockProvider"})()
