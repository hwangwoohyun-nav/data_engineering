"""notes/05-metadata-table.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import re

import pytest

from tests.test_01_table_and_timeline import SCHEMA, props, timeline, write
from tests.test_04_index import metadata_partitions

META = ".hoodie/metadata"


def scan_stats(spark, df):
    """실행된 계획의 Hudi 스캔 노드 메트릭(numFiles 등). AQE 가 있으므로 실행 후 계획을 본다."""
    df.collect()
    leaves = df._jdf.queryExecution().executedPlan().collectLeaves()
    for i in range(leaves.size()):
        node = leaves.apply(i)
        if "Scan" in node.nodeName():
            m = node.metrics()
            return {k: m.apply(k).value() for k in ("numFiles", "filesSize", "numPartitions")}
    raise AssertionError("scan node not found")


def many_files(spark, path, n_files=6, rows_per_file=50, **opts):
    """파일 그룹 n개짜리 테이블. bulk_insert 는 입력 파티션마다 parquet 을 만들므로 coalesce(1) 로 배치당 1개."""
    for f in range(n_files):
        rows = [(f * rows_per_file + i, f"n{f}", 100, "p1" if f % 2 == 0 else "p2") for i in range(rows_per_file)]
        w = (spark.createDataFrame(rows, SCHEMA).coalesce(1).write.format("hudi")
             .option("hoodie.table.name", "t")
             .option("hoodie.datasource.write.recordkey.field", "id")
             .option("hoodie.datasource.write.precombine.field", "ts")
             .option("hoodie.datasource.write.partitionpath.field", "part")
             .option("hoodie.datasource.write.operation", "bulk_insert"))
        for k, v in opts.items():
            w = w.option(k, v)
        w.mode("overwrite" if f == 0 else "append").save(str(path))


def test_metadata_table_is_a_mor_hudi_table(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite")
    assert metadata_partitions(path) == ["column_stats", "files", "partition_stats"]   # 1.2 기본
    mprops = props(path / META)
    assert mprops["hoodie.table.type"] == "MERGE_ON_READ"
    assert mprops["hoodie.table.name"] == "t_metadata"
    assert mprops["hoodie.table.base.file.format"] == "HFILE"                        # parquet 이 아니라 HFile
    # 데이터 커밋마다 메타데이터 테이블에도 deltacommit 이 하나씩
    data_commits = len([t for t in timeline(path) if t.endswith(".commit")])
    write(spark, path, [(2, "b", 200, "p1")])
    meta_delta = [t for t in timeline(path / META) if t.endswith(".deltacommit")]
    assert len([t for t in timeline(path) if t.endswith(".commit")]) == data_commits + 1
    assert len(meta_delta) >= data_commits + 1
    # 메타데이터 테이블은 Spark 로 직접 읽을 수 있다 (key, type, filesystemMetadata...)
    mdf = spark.read.format("hudi").load(str(path / META))
    assert {"key", "type", "filesystemMetadata", "ColumnStatsMetadata"} <= set(mdf.columns)
    keys = sorted(r.key for r in mdf.filter("type = 2").collect())    # type 2 = files 파티션의 파일 목록
    assert keys == ["p1"]


def test_metadata_disabled_table_has_no_metadata_dir(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite", **{"hoodie.metadata.enable": "false"})
    assert not (path / META).exists()
    assert "hoodie.table.metadata.partitions" not in props(path)       # 키 자체가 없다
    assert spark.read.format("hudi").load(str(path)).count() == 1       # listing 으로 읽는다
    # 나중에 켜면 다음 쓰기에서 메타데이터 테이블을 bootstrap 한다
    write(spark, path, [(2, "b", 200, "p1")])
    assert (path / META).exists() and "files" in metadata_partitions(path)


def test_partition_pruning_and_data_skipping(spark, tmp_dir):
    path = tmp_dir / "t"
    many_files(spark, path)                                              # p1: 3파일(id 0~49,100~149,200~249), p2: 3파일
    df = spark.read.format("hudi").load(str(path))
    assert scan_stats(spark, df)["numFiles"] == 6

    pruned = df.filter("part = 'p1'")
    assert scan_stats(spark, pruned)["numFiles"] == 3                    # 파티션 프루닝

    skipped = spark.read.format("hudi").option("hoodie.enable.data.skipping", "true").load(str(path)).filter("id < 10")
    assert scan_stats(spark, skipped)["numFiles"] == 1                   # column_stats 로 파일 하나만
    assert skipped.count() == 10

    no_skip = spark.read.format("hudi").option("hoodie.enable.data.skipping", "false").load(str(path)).filter("id < 10")
    assert scan_stats(spark, no_skip)["numFiles"] == 6                   # 끄면 전부 읽고 필터


def test_data_skipping_is_on_by_default(spark, tmp_dir):
    path = tmp_dir / "t"
    many_files(spark, path)
    df = spark.read.format("hudi").load(str(path)).filter("id >= 250")
    assert scan_stats(spark, df)["numFiles"] == 1


def test_secondary_index_sql(spark, tmp_dir):
    """보조 인덱스는 record index 가 있어야 하고, SQL 은 타입 없이 CREATE INDEX idx ON t (col) 로 만든다."""
    path = tmp_dir / "t"
    many_files(spark, path, **{"hoodie.index.type": "RECORD_INDEX", "hoodie.metadata.record.index.enable": "true"})
    spark.sql(f"CREATE TABLE t05 USING hudi LOCATION '{path}'")
    try:
        with pytest.raises(Exception, match="secondary_index is not supported"):   # USING secondary_index 는 문법이 아니다
            spark.sql("CREATE INDEX idx_bad ON t05 USING secondary_index(name)")
        with pytest.raises(Exception, match="Failed to create write client"):     # 인덱스 생성은 비동기 인덱싱이라 lock provider 필요
            spark.sql("CREATE INDEX idx_name ON t05 (name)")
        spark.conf.set("hoodie.write.lock.provider", "org.apache.hudi.client.transaction.lock.InProcessLockProvider")
        try:
            spark.sql("CREATE INDEX idx_name ON t05 (name)")                   # 키가 아닌 컬럼 → secondary_index 로 유추
        finally:
            spark.conf.unset("hoodie.write.lock.provider")
        assert "secondary_index_idx_name" in metadata_partitions(path)
        shown = {r.index_name: r.index_type for r in spark.sql("SHOW INDEXES FROM t05").collect()}
        assert shown["secondary_index_idx_name"] == "secondary_index" and shown["record_index"] == "record_index"

        df = spark.sql("SELECT id FROM t05 WHERE name = 'n3'")
        assert scan_stats(spark, df)["numFiles"] == 1                          # 등호 필터: 보조 인덱스 → 파일 하나
        assert df.count() == 50
        no_idx = spark.sql("SELECT id FROM t05 WHERE name = 'n3' AND id > -1")   # 같은 조건 + 통계 못 쓰는 조건
        assert scan_stats(spark, no_idx)["numFiles"] == 1

        with pytest.raises(Exception, match="Failed to create write client"):     # DROP 도 같은 lock provider 가 필요하다
            spark.sql("DROP INDEX idx_name ON t05")
        spark.conf.set("hoodie.write.lock.provider", "org.apache.hudi.client.transaction.lock.InProcessLockProvider")
        try:
            spark.sql("DROP INDEX idx_name ON t05")
        finally:
            spark.conf.unset("hoodie.write.lock.provider")
        assert "secondary_index_idx_name" not in metadata_partitions(path)
    finally:
        spark.sql("DROP TABLE t05")


def test_expression_index_needs_lock_provider(spark, tmp_dir):
    """USING column_stats/bloom_filters 는 expression index 다. 비동기 인덱싱이라 lock provider 설정이 필요하다."""
    path = tmp_dir / "t"
    many_files(spark, path)
    spark.sql(f"CREATE TABLE t05e USING hudi LOCATION '{path}'")
    try:
        with pytest.raises(Exception, match="column_stats|expression"):          # 컬럼만 주는 column_stats 는 datasource 설정으로
            spark.sql("CREATE INDEX idx_cs ON t05e USING column_stats(name)")
        with pytest.raises(Exception, match="Failed to create write client"):   # lock provider 없음
            spark.sql("CREATE INDEX idx_bf ON t05e USING bloom_filters(name)")
        spark.conf.set("hoodie.write.lock.provider", "org.apache.hudi.client.transaction.lock.InProcessLockProvider")
        try:
            spark.sql("CREATE INDEX idx_bf ON t05e USING bloom_filters(name)")
            spark.sql("CREATE INDEX idx_day ON t05e USING column_stats(ts) OPTIONS(expr='from_unixtime', format='yyyy-MM-dd')")
        finally:
            spark.conf.unset("hoodie.write.lock.provider")
        assert {"expr_index_idx_bf", "expr_index_idx_day"} <= set(metadata_partitions(path))
        shown = {r.index_name: (r.index_type, r.col_name) for r in spark.sql("SHOW INDEXES FROM t05e").collect()}
        assert shown["expr_index_idx_bf"] == ("bloom_filters", "name") and shown["expr_index_idx_day"] == ("column_stats", "ts")
    finally:
        spark.sql("DROP TABLE t05e")
