"""notes/13-spark.md 의 증거. Spark 가 Kafka 를 batch/streaming source 와 sink 로 쓰는 법, 그리고 오프셋을 어디에 두는지.
pyspark 4.3.0 + spark-sql-kafka-0-10_2.13:4.3.0 (첫 실행 때 Maven 에서 받아 ~/.ivy2.5.2 에 캐시), Java 17 필요."""
import shutil
from pathlib import Path

import pytest
from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, Producer, TopicPartition

from conftest import BOOTSTRAP, consumer_conf, producer_conf

SCRATCH = Path(__file__).resolve().parent.parent / ".spark"


@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    SCRATCH.mkdir(exist_ok=True)
    s = (SparkSession.builder.master("local[2]").appName("learn-kafka-spark")
         .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.local.dir", str(SCRATCH / "tmp"))
         .config("spark.sql.warehouse.dir", str(SCRATCH / "warehouse"))
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("WARN")
    yield s
    s.stop()
    shutil.rmtree(SCRATCH, ignore_errors=True)


def fill(name, values, partitions=1):
    p = Producer(producer_conf())
    for i, v in enumerate(values):
        p.produce(name, key=f"k{i}", value=v, partition=i % partitions)
    assert p.flush(10) == 0


def kafka_reader(spark, name, **opts):
    r = spark.read.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", name)
    for k, v in opts.items():
        r = r.option(k, v)
    return r.load()


def test_batch_read_exposes_kafka_metadata_and_binary_values(spark, topic):
    name = topic(partitions=2)
    fill(name, [f"m{i}" for i in range(6)], partitions=2)
    df = kafka_reader(spark, name, startingOffsets="earliest")
    assert [f.name for f in df.schema.fields] == ["key", "value", "topic", "partition", "offset", "timestamp", "timestampType"]
    assert df.schema["value"].dataType.simpleString() == "binary"        # Kafka 는 bytes 만 나른다: 해석(cast/from_json/avro)은 내 몫
    rows = df.selectExpr("CAST(key AS STRING) k", "CAST(value AS STRING) v", "partition", "offset").orderBy("partition", "offset").collect()
    assert [(r.k, r.v, r.partition, r.offset) for r in rows] == [
        ("k0", "m0", 0, 0), ("k2", "m2", 0, 1), ("k4", "m4", 0, 2), ("k1", "m1", 1, 0), ("k3", "m3", 1, 1), ("k5", "m5", 1, 2)]
    assert df.rdd.getNumPartitions() == 2                                # Kafka 파티션 1개 = Spark 파티션 1개 (minPartitions 로 더 쪼갤 수 있다)


def test_batch_read_offsets_window(spark, topic):
    name = topic()
    fill(name, [f"m{i}" for i in range(10)])
    df = kafka_reader(spark, name, startingOffsets=f'{{"{name}":{{"0":3}}}}', endingOffsets=f'{{"{name}":{{"0":7}}}}')
    assert [r.offset for r in df.orderBy("offset").collect()] == [3, 4, 5, 6]   # [start, end): 재처리 범위를 JSON 으로 못 박는다


def test_write_to_kafka_then_read_with_a_plain_consumer(spark, topic):
    name = topic()
    df = spark.createDataFrame([("a", '{"n": 1}'), ("b", '{"n": 2}')], ["key", "value"])   # key/value 열 이름이 규약. string 또는 binary
    df.write.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("topic", name).save()
    c = Consumer(consumer_conf())
    c.assign([TopicPartition(name, 0, 0)])
    got = sorted((m.key(), m.value()) for m in c.consume(2, timeout=10))
    c.close()
    assert got == [(b"a", b'{"n": 1}'), (b"b", b'{"n": 2}')]


def test_streaming_progress_lives_in_the_checkpoint_not_in_a_consumer_group(spark, admin, topic, tmp_path):
    name = topic()
    fill(name, [f"m{i}" for i in range(5)])
    ckpt = str(tmp_path / "ckpt")
    seen = []

    def run_available_now():
        q = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", name)
             .option("startingOffsets", "earliest").load()
             .selectExpr("CAST(value AS STRING) v", "offset")
             .writeStream.foreachBatch(lambda df, epoch: seen.append((epoch, sorted(r.v for r in df.collect()))))
             .option("checkpointLocation", ckpt).trigger(availableNow=True).start())
        q.awaitTermination(120)
        return q

    run_available_now()
    assert seen == [(0, ["m0", "m1", "m2", "m3", "m4"])]
    fill(name, ["m5", "m6"])
    run_available_now()                                                   # 같은 체크포인트로 다시: 새 2개만
    assert seen[1] == (1, ["m5", "m6"])
    assert (Path(ckpt) / "offsets" / "1").exists()                        # 진행 상태는 체크포인트의 offsets/<batch> 파일
    assert name in (Path(ckpt) / "offsets" / "1").read_text()

    groups = admin.list_consumer_groups().result(timeout=15).valid
    assert [g.group_id for g in groups if g.group_id.startswith("spark-kafka")] == []   # 그룹에 join 하지 않는다 (assign 으로 읽는다)
    g = f"spark-kafka-source-probe-{name[-8:]}"
    r = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(g, [TopicPartition(name, 0)])])[g].result(timeout=15)
    assert r.topic_partitions[0].offset == -1001                          # 당연히 커밋도 없다 → kafka-consumer-groups 로는 Spark 의 lag 을 못 본다


def test_max_offsets_per_trigger_splits_available_now_into_micro_batches(spark, topic, tmp_path):
    name = topic()
    fill(name, [f"m{i}" for i in range(100)])
    batches = []
    q = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", name)
         .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", "30").load()
         .writeStream.foreachBatch(lambda df, epoch: batches.append((epoch, df.count())))
         .option("checkpointLocation", str(tmp_path / "ckpt")).trigger(availableNow=True).start())
    q.awaitTermination(120)
    assert batches == [(0, 30), (1, 30), (2, 30), (3, 10)]               # availableNow 도 maxOffsetsPerTrigger 를 지키며 끝까지 간다
