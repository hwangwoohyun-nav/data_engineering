"""notes/09-connector.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상.

docker(testcontainers) 로 Kafka 브로커 하나를 띄워 돌린다. docker 가 없으면 모듈 전체가 skip.
Kafka 커넥터 jar 는 jars/ 에 없으면 Maven Central 에서 받는다 (gitignore).
"""
import json
import os
import time
import urllib.request
import warnings
from pathlib import Path

import pytest
from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.admin import NewTopic
from pyflink.common import Configuration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import MapFunction, StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (DeliveryGuarantee, KafkaOffsetsInitializer, KafkaRecordSerializationSchema,
                                                 KafkaSink, KafkaSource)
from pyflink.datastream.connectors.number_seq import NumberSequenceSource
from pyflink.table import StreamTableEnvironment

warnings.filterwarnings("ignore", category=DeprecationWarning)

KAFKA_CONNECTOR = "flink-sql-connector-kafka-5.0.0-2.2.jar"      # Flink 2.2 용 빌드지만 2.4 에서도 동작한다 (이 테스트가 증거)
JAR = Path(__file__).resolve().parent.parent / "jars" / KAFKA_CONNECTOR
JAR_URL = f"https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.0.0-2.2/{KAFKA_CONNECTOR}"


def docker_available():
    try:
        import docker
        docker.from_env().ping()
        return True
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not docker_available(), reason="docker 가 없다 (testcontainers Kafka 필요)")


@pytest.fixture(scope="module")
def jar():
    if not JAR.exists():
        JAR.parent.mkdir(exist_ok=True)
        urllib.request.urlretrieve(JAR_URL, JAR)
    return JAR


@pytest.fixture(scope="module")
def kafka():
    from testcontainers.community.kafka import KafkaContainer
    container = (KafkaContainer()
                 .with_env("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")    # 브로커 하나: 트랜잭션 로그 복제 계수를 1 로
                 .with_env("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1"))
    with container as c:
        bs = c.get_bootstrap_server()
        admin = KafkaAdminClient(bootstrap_servers=bs)
        admin.create_topics([NewTopic(t, 1, 1) for t in ("in", "out_sql", "out_ds", "eo_nockpt", "alo_fail", "eo_fail")])
        producer = KafkaProducer(bootstrap_servers=bs, value_serializer=lambda v: json.dumps(v).encode())
        for i in range(1, 6):
            producer.send("in", {"id": i, "user_id": "u%d" % (i % 2)})
        producer.flush()
        yield bs


def kafka_env(jar, tmp_path, extra=None):
    conf = Configuration()
    conf.set_string("pipeline.jars", f"file://{jar}")
    conf.set_string("python.fn-execution.bundle.size", "1")
    conf.set_string("python.fn-execution.bundle.time", "1")
    conf.set_string("execution.checkpointing.storage", "filesystem")
    conf.set_string("execution.checkpointing.dir", f"file://{tmp_path}/ckpt")
    for k, v in (extra or {}).items():
        conf.set_string(k, v)
    env = StreamExecutionEnvironment.get_execution_environment(conf)
    env.set_parallelism(1)
    return env


def read_ids(bs, topic, isolation="read_committed", timeout_ms=3000):
    consumer = KafkaConsumer(topic, bootstrap_servers=bs, auto_offset_reset="earliest", consumer_timeout_ms=timeout_ms,
                             isolation_level=isolation, value_deserializer=lambda b: json.loads(b))
    return [m.value["id"] for m in consumer]


def source_ddl(bs, group="g"):
    return f"""CREATE TEMPORARY TABLE src (id INT, user_id STRING, `offset` BIGINT METADATA FROM 'offset')
               WITH ('connector' = 'kafka', 'topic' = 'in', 'properties.bootstrap.servers' = '{bs}', 'properties.group.id' = '{group}',
                     'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset', 'format' = 'json')"""


def test_sql_kafka_source_and_at_least_once_sink(kafka, jar, tmp_path):
    st = StreamTableEnvironment.create(kafka_env(jar, tmp_path))
    st.execute_sql(source_ddl(kafka))
    rows = [tuple(r) for r in st.sql_query("SELECT id, user_id, `offset` FROM src").execute().collect()]
    assert rows == [(1, "u1", 0), (2, "u0", 1), (3, "u1", 2), (4, "u0", 3), (5, "u1", 4)]   # bounded 모드라 끝난다, offset 메타데이터
    st.execute_sql(f"""CREATE TEMPORARY TABLE out_sql (id INT, user_id STRING)
                       WITH ('connector' = 'kafka', 'topic' = 'out_sql', 'properties.bootstrap.servers' = '{kafka}', 'format' = 'json')""")
    st.execute_sql("INSERT INTO out_sql SELECT id, user_id FROM src").wait()    # 기본 delivery-guarantee 는 at-least-once
    assert read_ids(kafka, "out_sql", "read_uncommitted") == [1, 2, 3, 4, 5]


def test_datastream_kafka_source_and_sink(kafka, jar, tmp_path):
    env = kafka_env(jar, tmp_path)
    source = (KafkaSource.builder().set_bootstrap_servers(kafka).set_topics("in").set_group_id("ds")
              .set_starting_offsets(KafkaOffsetsInitializer.earliest()).set_bounded(KafkaOffsetsInitializer.latest())
              .set_value_only_deserializer(SimpleStringSchema()).build())
    ids = env.from_source(source, WatermarkStrategy.no_watermarks(), "kafka") \
             .map(lambda s: json.loads(s)["id"], output_type=Types.INT()).execute_and_collect()
    assert sorted(ids) == [1, 2, 3, 4, 5]

    env = kafka_env(jar, tmp_path)
    sink = (KafkaSink.builder().set_bootstrap_servers(kafka)
            .set_record_serializer(KafkaRecordSerializationSchema.builder().set_topic("out_ds")
                                   .set_value_serialization_schema(SimpleStringSchema()).build())
            .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE).build())
    env.from_collection(['{"id": 10}', '{"id": 11}'], type_info=Types.STRING()).sink_to(sink)
    env.execute()
    assert read_ids(kafka, "out_ds", "read_uncommitted") == [10, 11]


def eo_sink_ddl(bs, topic, prefix):
    return f"""CREATE TEMPORARY TABLE sink (id BIGINT)
               WITH ('connector' = 'kafka', 'topic' = '{topic}', 'properties.bootstrap.servers' = '{bs}', 'format' = 'json',
                     'sink.delivery-guarantee' = 'exactly-once', 'sink.transactional-id-prefix' = '{prefix}',
                     'properties.transaction.timeout.ms' = '60000')"""


class FailOnce(MapFunction):
    def __init__(self, marker, at):
        self.marker, self.at = marker, at

    def map(self, v):
        time.sleep(0.05)
        if v == self.at and not os.path.exists(self.marker):
            open(self.marker, "w").close()
            raise RuntimeError("boom")
        return v


def run_with_failure(kafka, jar, tmp_path, topic, sink_with, interval):
    env = kafka_env(jar, tmp_path, {"execution.checkpointing.interval": interval})
    st = StreamTableEnvironment.create(env)
    nums = env.from_source(NumberSequenceSource(1, 40), WatermarkStrategy.no_watermarks(), "seq") \
              .map(FailOnce(str(tmp_path / f"marker_{topic}"), 20), output_type=Types.LONG())
    st.create_temporary_view("nums", st.from_data_stream(nums).alias("id"))
    st.execute_sql(f"""CREATE TEMPORARY TABLE sink (id BIGINT)
                       WITH ('connector' = 'kafka', 'topic' = '{topic}', 'properties.bootstrap.servers' = '{kafka}', 'format' = 'json', {sink_with})""")
    st.execute_sql("INSERT INTO sink SELECT id FROM nums").wait()


def test_at_least_once_duplicates_on_failure_but_exactly_once_does_not(kafka, jar, tmp_path):
    run_with_failure(kafka, jar, tmp_path, "alo_fail", "'sink.delivery-guarantee' = 'at-least-once'", "10 min")   # 장애 전 체크포인트 없음
    alo = read_ids(kafka, "alo_fail", "read_uncommitted")
    assert sorted(set(alo)) == list(range(1, 41)) and len(alo) > 50          # 마지막 체크포인트(여기선 없음) 이후 보낸 1~19 가 한 번 더 간다

    run_with_failure(kafka, jar, tmp_path, "eo_fail",
                     "'sink.delivery-guarantee' = 'exactly-once', 'sink.transactional-id-prefix' = 'eo', 'properties.transaction.timeout.ms' = '60000'",
                     "200 ms")
    eo = read_ids(kafka, "eo_fail", "read_committed")
    assert sorted(eo) == list(range(1, 41)) and len(eo) == 40                # 커밋된 것만 보는 소비자에게는 정확히 한 번
