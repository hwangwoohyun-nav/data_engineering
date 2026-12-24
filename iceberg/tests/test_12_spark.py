"""12. Spark 연계 — 같은 REST 카탈로그/S3 를 Spark 와 pyiceberg 가 번갈아 쓴다. uv sync --group spark, Java 17, docker compose (11장)."""
import os
import shutil
from datetime import datetime

import pyarrow as pa
import pytest
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.transforms import DayTransform

from conftest import REST_URI, S3_PROPS, rows, sorted_rows
from test_02_snapshots import SCHEMA
from test_04_partitioning import SCHEMA as EV_SCHEMA, events

pytest.importorskip("pyspark", reason="uv sync --group spark")
if not shutil.which("java"):
    pytest.skip("java 가 없다", allow_module_level=True)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture(scope="module")
def spark(rest):                                                           # rest: REST 카탈로그가 없으면 여기서 skip
    from pyspark.sql import SparkSession

    b = (SparkSession.builder.master("local[2]").appName("learn-iceberg")
         .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0,org.apache.iceberg:iceberg-aws-bundle:1.11.0")
         .config("spark.jars.ivy", f"{ROOT}/.spark/ivy")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.local.dir", f"{ROOT}/.spark/tmp"))
    for name in ("rest", "cached"):                                       # 같은 REST 카탈로그를 두 이름으로: rest 는 캐시 끔, cached 는 기본값(30초 캐시)
        b = (b.config(f"spark.sql.catalog.{name}", "org.apache.iceberg.spark.SparkCatalog")
             .config(f"spark.sql.catalog.{name}.type", "rest")
             .config(f"spark.sql.catalog.{name}.uri", REST_URI)
             .config(f"spark.sql.catalog.{name}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
             .config(f"spark.sql.catalog.{name}.s3.endpoint", S3_PROPS["s3.endpoint"])
             .config(f"spark.sql.catalog.{name}.s3.path-style-access", "true")
             .config(f"spark.sql.catalog.{name}.s3.access-key-id", S3_PROPS["s3.access-key-id"])
             .config(f"spark.sql.catalog.{name}.s3.secret-access-key", S3_PROPS["s3.secret-access-key"])
             .config(f"spark.sql.catalog.{name}.client.region", "us-east-1"))
    s = b.config("spark.sql.catalog.rest.cache-enabled", "false").getOrCreate()
    yield s
    s.stop()


def sql(spark, q):
    return [tuple(r) for r in spark.sql(q).collect()]


def test_spark_reads_table_written_by_pyiceberg(rest, ns, spark):
    t = rest.create_table(f"{ns}.ev", schema=EV_SCHEMA, partition_spec=PartitionSpec(PartitionField(2, 1000, DayTransform(), "ts_day")))
    t.append(events(n_per_day=2, days=(1, 2, 3)))
    assert sql(spark, f"SELECT count(*) FROM rest.{ns}.ev") == [(6,)]
    assert sql(spark, f"SELECT count(*) FROM rest.{ns}.ev WHERE ts >= TIMESTAMP_NTZ '2026-01-03 00:00:00'") == [(2,)]
    assert sql(spark, f"SELECT partition.ts_day, record_count FROM rest.{ns}.ev.files ORDER BY 1") == [(datetime(2026, 1, d).date(), 2) for d in (1, 2, 3)]
    desc = {r[0]: r[1] for r in sql(spark, f"DESCRIBE TABLE rest.{ns}.ev")}
    assert desc["ts"] == "timestamp_ntz" and desc.get("Part 0") == "days(ts)"   # pyiceberg TimestampType = Spark timestamp_ntz


def test_pyiceberg_reads_rows_inserted_by_spark(rest, ns, spark):
    t = rest.create_table(f"{ns}.t", schema=SCHEMA)
    t.append(rows(2))
    spark.sql(f"INSERT INTO rest.{ns}.t VALUES (10, 'ten'), (11, 'eleven')")
    assert t.scan().count() == 2                                           # 아직 옛 metadata
    t.refresh()
    assert [r["id"] for r in sorted_rows(t.scan().to_arrow())] == [0, 1, 10, 11]
    s = t.current_snapshot().summary.additional_properties
    assert "spark.app.id" in s and s["added-records"] == "2"               # Spark 는 summary 에 자기 app id 를 남긴다


def test_spark_merge_on_read_delete_makes_delete_file_pyiceberg_applies_it(rest, ns, spark, s3):
    t = rest.create_table(f"{ns}.t", schema=SCHEMA, properties={"write.delete.mode": "merge-on-read", "write.update.mode": "merge-on-read", "write.merge.mode": "merge-on-read"})
    t.append(rows(5))
    files_before = {f["file_path"] for f in t.inspect.files().to_pylist()}
    spark.sql(f"DELETE FROM rest.{ns}.t WHERE id = 2")
    t.refresh()
    assert t.current_snapshot().summary.operation.value == "delete"
    assert {f["file_path"] for f in t.inspect.data_files().to_pylist()} == files_before   # 데이터 파일은 그대로
    [d] = t.inspect.delete_files().to_pylist()
    assert d["content"] == 1 and d["file_path"].endswith(".parquet") and d["record_count"] == 1   # content 1 = position delete
    assert [r["id"] for r in sorted_rows(t.scan().to_arrow())] == [0, 1, 3, 4]   # pyiceberg 가 delete 파일을 적용해 읽는다
    assert sql(spark, f"SELECT count(*) FROM rest.{ns}.t") == [(4,)]
    spark.sql(f"MERGE INTO rest.{ns}.t USING (SELECT 1 AS id, 'uno' AS name UNION ALL SELECT 99, 'new') s ON t.id = s.id "
              f"WHEN MATCHED THEN UPDATE SET name = s.name WHEN NOT MATCHED THEN INSERT *")
    t.refresh()
    assert [r["name"] for r in sorted_rows(t.scan().to_arrow())] == ["n0", "uno", "n3", "n4", "new"]
    [d2] = t.inspect.delete_files().to_pylist()
    assert d2["record_count"] == 2 and d2["file_path"] != d["file_path"]   # update 도 delete 파일. 같은 데이터 파일의 delete 는 하나로 다시 써서 합친다


def test_pyiceberg_delete_on_table_with_delete_files_rewrites_and_leaves_dangling_delete(rest, ns, spark):
    t = rest.create_table(f"{ns}.t", schema=SCHEMA, properties={"write.delete.mode": "merge-on-read"})
    t.append(rows(5))
    spark.sql(f"DELETE FROM rest.{ns}.t WHERE id = 2")
    t.refresh()
    [d] = t.inspect.delete_files().to_pylist()
    t.delete("id = 3")                                                     # pyiceberg: 기존 delete 를 적용한 채 파일을 다시 쓴다 (copy-on-write)
    assert t.current_snapshot().summary.operation.value == "overwrite"
    assert [r["id"] for r in sorted_rows(t.scan().to_arrow())] == [0, 1, 4]
    assert sql(spark, f"SELECT id FROM rest.{ns}.t ORDER BY id") == [(0,), (1,), (4,)]   # Spark 도 같은 걸 본다 (캐시 끈 카탈로그)
    assert [x["file_path"] for x in t.inspect.delete_files().to_pylist()] == [d["file_path"]]   # 옛 delete 파일은 그대로 남았다: 이제 없는 데이터 파일을 가리킨다 (dangling)
    spark.sql(f"CALL rest.system.rewrite_position_delete_files(table => '{ns}.t')")
    t.refresh()
    assert len(t.inspect.delete_files()) == 1                             # delete 파일 재작성 프로시저는 dangling 을 안 건드린다
    [(rewritten, added, _, _, removed_dangling)] = sql(spark, f"CALL rest.system.rewrite_data_files(table => '{ns}.t', options => map('rewrite-all', 'true', 'remove-dangling-deletes', 'true'))")
    assert (rewritten, added, removed_dangling) == (1, 1, 0)              # dangling 은 '지운 delete 파일 수' 에 안 세지만
    t.refresh()
    assert len(t.inspect.delete_files()) == 0                             # 새 스냅샷의 manifest 에서는 빠진다 (rewrite-all 없이는 커밋이 안 생겨 그대로)
    assert [r["id"] for r in sorted_rows(t.scan().to_arrow())] == [0, 1, 4]


def test_spark_catalog_cache_shows_stale_table(rest, ns, spark):
    t = rest.create_table(f"{ns}.t", schema=SCHEMA)
    t.append(rows(2))
    assert sql(spark, f"SELECT count(*) FROM cached.{ns}.t") == [(2,)]    # 이 순간 cached 카탈로그가 metadata 를 캐시한다 (기본 30초)
    t.append(rows(3, start=2))
    assert sql(spark, f"SELECT count(*) FROM rest.{ns}.t") == [(5,)]      # cache-enabled=false: 매번 REST 에 묻는다
    assert sql(spark, f"SELECT count(*) FROM cached.{ns}.t") == [(2,)]    # 기본값: 다른 writer 의 커밋이 안 보인다
    spark.sql(f"REFRESH TABLE cached.{ns}.t")
    assert sql(spark, f"SELECT count(*) FROM cached.{ns}.t") == [(5,)]


def test_rewrite_data_files_compacts_small_files(rest, ns, spark):
    t = rest.create_table(f"{ns}.t", schema=SCHEMA)
    for i in range(5):
        t.append(rows(10, start=i * 10))                                   # 작은 파일 5개
    assert len(t.inspect.files()) == 5
    [(rewritten, added, *_)] = sql(spark, f"CALL rest.system.rewrite_data_files(table => '{ns}.t', options => map('min-input-files', '2'))")
    assert (rewritten, added) == (5, 1)
    t.refresh()
    assert len(t.inspect.files()) == 1 and t.scan().count() == 50
    assert t.current_snapshot().summary.operation.value == "replace"       # 데이터는 그대로, 파일만 바뀜


def test_spark_expire_snapshots_deletes_files_from_s3(rest, ns, spark, s3):
    t = rest.create_table(f"{ns}.t", schema=SCHEMA)
    t.append(rows(3))
    t.delete("id = 0")                                                     # 파일 재작성 → 옛 파일은 옛 스냅샷만 가리킴
    n_before = len(s3.find(t.location().removeprefix("s3://")))
    assert len(t.snapshots()) == 2
    [(data_deleted, *_)] = sql(spark, f"CALL rest.system.expire_snapshots(table => '{ns}.t', older_than => TIMESTAMP '2099-01-01', retain_last => 1)")
    assert data_deleted == 1                                               # 옛 parquet 을 실제로 지웠다 (09장 pyiceberg 는 metadata 만)
    t.refresh()
    assert len(t.snapshots()) == 1 and len(s3.find(t.location().removeprefix("s3://"))) < n_before
    assert t.scan().count() == 2


def test_spark_write_order_sorts_files(rest, ns, spark):
    t = rest.create_table(f"{ns}.t", schema=SCHEMA)
    spark.sql(f"ALTER TABLE rest.{ns}.t WRITE ORDERED BY id")
    spark.sql(f"INSERT INTO rest.{ns}.t VALUES (5,'e'), (1,'a'), (4,'d'), (2,'b'), (3,'c')")
    t.refresh()
    assert t.sort_order().order_id == 1
    [f] = t.inspect.files().to_pylist()
    assert f["sort_order_id"] == 1                                         # 06장 pyiceberg 쓰기와 달리 정렬했다고 표시된다
    assert t.scan().to_arrow().column("id").to_pylist() == [1, 2, 3, 4, 5]


def test_spark_time_travel_and_metadata_tables(rest, ns, spark):
    t = rest.create_table(f"{ns}.t", schema=SCHEMA)
    t.append(rows(2))
    s1 = t.current_snapshot().snapshot_id
    t.append(rows(2, start=2))
    assert sql(spark, f"SELECT count(*) FROM rest.{ns}.t VERSION AS OF {s1}") == [(2,)]
    assert sql(spark, f"SELECT count(*) FROM rest.{ns}.t") == [(4,)]
    assert [r[0] for r in sql(spark, f"SELECT operation FROM rest.{ns}.t.snapshots ORDER BY committed_at")] == ["append", "append"]
    assert sql(spark, f"SELECT count(*) FROM rest.{ns}.t.files") == [(2,)]
