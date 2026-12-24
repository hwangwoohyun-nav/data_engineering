"""notes/15-delta-spark.md 의 증거. 같은 디렉터리를 delta-spark(JVM) 와 delta-rs 가 번갈아 쓰고 읽으며 다른 점을 확인한다.
선택 장: `uv sync --group spark` 로 pyspark/delta-spark 를 설치하고 java 17+ 가 있어야 한다. 없으면 skip."""
import json
import shutil
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import CommitProperties, DeltaTable, Transaction, write_deltalake

from conftest import read

pyspark = pytest.importorskip("pyspark")
delta = pytest.importorskip("delta")
if not shutil.which("java"):
    pytest.skip("java 가 없다", allow_module_level=True)

SCRATCH = Path(__file__).resolve().parent.parent / ".spark"


@pytest.fixture(scope="module")
def spark():
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    b = (SparkSession.builder.master("local[2]").appName("learn-deltalake-15")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.jars.ivy", str(SCRATCH / "ivy")).config("spark.local.dir", str(SCRATCH / "tmp"))
         .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.shuffle.partitions", "2").config("spark.default.parallelism", "2"))
    s = configure_spark_with_delta_pip(b).getOrCreate()          # delta-spark jar 를 Maven 에서 받아 ivy 캐시에 둔다
    yield s
    s.stop()


def log_names(path):
    return sorted(p.name for p in Path(path, "_delta_log").iterdir() if not p.name.startswith("."))


def test_a_both_engines_write_and_read_one_table(spark, tmp_path):
    t = str(tmp_path / "t")
    spark.range(0, 10).write.format("delta").save(t)                          # Spark 가 만들고
    write_deltalake(t, pa.table({"id": [10]}), mode="append")                 # delta-rs 가 덧붙이고
    assert spark.read.format("delta").load(t).count() == 11                   # Spark 가 읽는다
    assert DeltaTable(t).count() == 11
    engines = [h["engineInfo"] for h in DeltaTable(t).history()]
    assert engines == ["delta-rs:py-1.7.0", "Apache-Spark/4.3.0 Delta-Lake/4.5.0"]   # 누가 썼는지 commitInfo.engineInfo 에 남는다


def test_b_spark_checkpoints_every_10_commits_delta_rs_every_100(spark, tmp_path):
    s, r = str(tmp_path / "spark"), str(tmp_path / "rs")
    for i in range(11):
        spark.range(i, i + 1).write.format("delta").mode("append" if i else "overwrite").save(s)
        write_deltalake(r, pa.table({"id": [i]}), mode="append" if i else "error")
    assert [n for n in log_names(s) if "checkpoint" in n] == ["00000000000000000010.checkpoint.parquet", "_last_checkpoint"]
    assert [n for n in log_names(r) if "checkpoint" in n] == []               # 02장: delta-rs 는 100 마다
    assert DeltaTable(s).version() == DeltaTable(r).version() == 10


def test_c_spark_delete_writes_deletion_vectors_that_delta_rs_reads(spark, tmp_path):
    """07장의 빈칸: delta-rs 는 DV 를 못 쓰지만 Spark 는 쓴다. 그리고 delta-rs 가 그 결과를 정확히 읽는다."""
    t = str(tmp_path / "dv")
    spark.range(0, 10).withColumnRenamed("id", "value").write.format("delta").save(t)
    spark.sql(f"ALTER TABLE delta.`{t}` SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
    spark.sql(f"DELETE FROM delta.`{t}` WHERE value IN (0, 9)")
    acts = [json.loads(l) for l in sorted(Path(t, "_delta_log").glob("*.json"))[-1].read_text().splitlines()]
    metrics = next(a["commitInfo"] for a in acts if "commitInfo" in a)["operationMetrics"]
    assert (metrics["numCopiedRows"], metrics["numDeletionVectorsAdded"]) == ("0", "2")   # 파일 재작성 0
    assert [a["add"]["deletionVector"]["cardinality"] for a in acts if "add" in a] == [1, 1]
    assert len(list(Path(t).glob("deletion_vector_*.bin"))) >= 1
    dt = DeltaTable(t)
    assert dt.protocol().reader_features == ["deletionVectors"]
    assert dt.count() == 8 and sorted(read(dt, sort=None).column("value").to_pylist()) == list(range(1, 9))
    write_deltalake(t, pa.table({"value": [100]}), mode="append")              # DV 테이블에 delta-rs 가 append 해도 된다
    assert spark.read.format("delta").load(t).count() == 9


def test_d_spark_txn_options_skip_duplicates_silently_delta_rs_only_records(spark, tmp_path):
    """08장의 빈칸: Spark 의 txnAppId/txnVersion 은 같은(또는 더 낮은) 버전의 쓰기를 조용히 건너뛴다. delta-rs 는 기록만 한다."""
    s, r = str(tmp_path / "spark"), str(tmp_path / "rs")
    spark.range(1).write.format("delta").save(s)
    for v in (1, 1, 0):
        spark.range(10, 11).write.format("delta").mode("append").option("txnAppId", "etl").option("txnVersion", v).save(s)
    assert spark.read.format("delta").load(s).count() == 2                    # 3번 썼지만 1번만 들어갔다
    assert DeltaTable(s).version() == 1 and DeltaTable(s).transaction_version("etl") == 1
    write_deltalake(r, pa.table({"id": [0]}))
    for v in (1, 1, 0):
        write_deltalake(r, pa.table({"id": [10]}), mode="append", commit_properties=CommitProperties(app_transactions=[Transaction(app_id="etl", version=v)]))
    assert DeltaTable(r).count() == 4 and DeltaTable(r).version() == 3        # delta-rs 1.7: 전부 들어간다


def test_e_spark_reads_the_cdf_that_delta_rs_wrote(spark, tmp_path):
    t = str(tmp_path / "cdf")
    write_deltalake(t, pa.table({"id": [1, 2], "v": ["a", "b"]}), configuration={"delta.enableChangeDataFeed": "true"})
    DeltaTable(t).update(new_values={"v": "B"}, predicate="id = 2")
    rows = (spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", 1).load(t)
            .select("id", "v", "_change_type", "_commit_version").collect())
    assert sorted((r.id, r.v, r._change_type, r._commit_version) for r in rows) == [(2, "B", "update_postimage", 1), (2, "b", "update_preimage", 1)]


def test_f_spark_vacuum_has_the_same_retention_guard(spark, tmp_path):
    t = str(tmp_path / "v")
    spark.range(1).write.format("delta").save(t)
    spark.range(2).write.format("delta").mode("overwrite").save(t)
    with pytest.raises(Exception, match="retentionDurationCheck|retention"):
        spark.sql(f"VACUUM delta.`{t}` RETAIN 0 HOURS")                        # 10장의 enforce_retention_duration 과 같은 안전장치
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    spark.sql(f"VACUUM delta.`{t}` RETAIN 0 HOURS")
    assert len([p for p in Path(t).glob("*.parquet")]) == len(DeltaTable(t).file_uris())   # 남은 parquet = 활성 파일
