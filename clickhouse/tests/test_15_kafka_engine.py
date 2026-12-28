"""notes/15-kafka-engine.md 의 증거. Kafka 엔진 테이블은 큐의 스트림이다: 직접 SELECT 는 플래그가 필요하고 오프셋을 커밋하지 않는다, MV 가 붙어야 소비·커밋된다, 블록 크기가 파트 수를 정한다, DETACH 로 멈춘다, 깨진 메시지는 기본 모드에선 소비를 막고 stream 모드에선 _error 로 흘러나온다. kafka 주제의 브로커(127.0.0.1:19092) 가 없으면 skip."""
import json
import socket
import subprocess
import time
import uuid

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import CONTAINER, cmd, flush_logs, q, q1, wait_for

BOOTSTRAP = "127.0.0.1:19092"            # 호스트에서 보는 브로커 (kafka 주제의 docker-compose)
BROKER_INTERNAL = "kafka:9092"           # ClickHouse 컨테이너에서 보는 브로커 (kafka_default 네트워크)
S = {"async_insert": 0}


def err_code(fn):
    with pytest.raises(DatabaseError) as err:
        fn()
    return int(str(err.value).split("Code: ")[1].split(".")[0])


@pytest.fixture(scope="module")
def kafka():
    host, port = BOOTSTRAP.split(":")
    try:
        socket.create_connection((host, int(port)), timeout=2).close()
    except OSError:
        pytest.skip("kafka 브로커 없음 (kafka/docker-compose.yml 을 띄운다)")
    subprocess.run(["docker", "network", "connect", "kafka_default", CONTAINER], capture_output=True)   # 이미 붙어 있으면 오류지만 무시
    ck = pytest.importorskip("confluent_kafka")
    from confluent_kafka.admin import AdminClient
    return {"admin": AdminClient({"bootstrap.servers": BOOTSTRAP}), "producer": ck.Producer({"bootstrap.servers": BOOTSTRAP}), "ck": ck}


@pytest.fixture(scope="module")
def topic(kafka):
    from confluent_kafka.admin import NewTopic
    name = f"learn-ch15-{uuid.uuid4().hex[:8]}"
    list(kafka["admin"].create_topics([NewTopic(name, num_partitions=2, replication_factor=1)]).values())[0].result()
    yield name
    kafka["admin"].delete_topics([name])


@pytest.fixture(scope="module")
def group(topic):
    return f"ch15-{uuid.uuid4().hex[:8]}"


def produce(kafka, topic, ids, bad_ids=()):
    for i in ids:
        value = b"not json" if i in bad_ids else json.dumps({"id": i, "msg": f"m{i}"}).encode()
        kafka["producer"].produce(topic, key=str(i), value=value)
    kafka["producer"].flush()


def kafka_table(name, topic, group, **extra):
    settings = {"kafka_broker_list": BROKER_INTERNAL, "kafka_topic_list": topic, "kafka_group_name": group, "kafka_format": "JSONEachRow", "kafka_max_block_size": 5, "kafka_flush_interval_ms": 500, **extra}
    return f"CREATE TABLE {name} (id UInt64, msg String) ENGINE = Kafka SETTINGS " + ", ".join(f"{k} = '{v}'" if isinstance(v, str) else f"{k} = {v}" for k, v in settings.items())


def committed(kafka, topic, group):
    from confluent_kafka import Consumer, TopicPartition
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group, "enable.auto.commit": False})
    try:
        return {tp.partition: tp.offset for tp in consumer.committed([TopicPartition(topic, 0), TopicPartition(topic, 1)], timeout=5)}
    finally:
        consumer.close()


def test_direct_select_needs_a_flag_and_commits_nothing(ch, kafka, topic, group):
    produce(kafka, topic, range(10))
    cmd(ch, kafka_table("kq", topic, group))
    assert err_code(lambda: q(ch, "SELECT id FROM kq")) == 620                                        # QUERY_NOT_ALLOWED
    first = q(ch, "SELECT id FROM kq ORDER BY id", stream_like_engine_allow_direct_select=1, max_execution_time=10)
    second = q(ch, "SELECT id FROM kq ORDER BY id", stream_like_engine_allow_direct_select=1, max_execution_time=10)
    assert 0 < len(first) <= 10 and first == second                                                    # 같은 메시지가 다시 나온다: 커밋되지 않았다
    assert q(ch, "SELECT num_messages_read > 0, num_commits FROM system.kafka_consumers WHERE database = currentDatabase() AND table = 'kq'") == [(1, 0)]
    assert committed(kafka, topic, group) == {0: -1001, 1: -1001}                                     # OFFSET_INVALID: 그룹에 커밋 없음


def test_materialized_view_consumes_commits_and_exposes_virtual_columns(ch, kafka, topic, group):
    cmd(ch, "CREATE TABLE sink (id UInt64, msg String, _topic String, _partition UInt64, _offset UInt64, _ts DateTime, _key String) ORDER BY (_partition, _offset)")
    cmd(ch, "CREATE MATERIALIZED VIEW mv TO sink AS SELECT id, msg, _topic, _partition, _offset, _timestamp AS _ts, _key FROM kq")
    wait_for(lambda: q1(ch, "SELECT count() FROM sink") >= 10, timeout=30)                           # 직접 SELECT 가 안 가져간 10건이 다 들어온다
    produce(kafka, topic, range(10, 20))
    wait_for(lambda: q1(ch, "SELECT count() FROM sink") >= 20, timeout=30)
    assert q(ch, "SELECT count(), min(id), max(id), uniq(_partition), min(_topic) FROM sink") == [(20, 0, 19, 2, topic)]
    assert q1(ch, "SELECT max(_key) FROM sink WHERE id = 7") == "7"
    assert sum(committed(kafka, topic, group).values()) == 20                                          # MV 가 플러시할 때 오프셋 커밋
    assert q(ch, "SELECT num_commits > 0, is_currently_used, length(exceptions.text) FROM system.kafka_consumers WHERE database = currentDatabase() AND table = 'kq'") == [(1, 1, 0)]


def test_block_size_bounds_rows_per_part(ch, db, kafka, topic, group):
    produce(kafka, topic, range(20, 120))
    wait_for(lambda: q1(ch, "SELECT count() FROM sink") >= 120, timeout=30)
    flush_logs(ch)
    parts_made, max_rows = q(ch, "SELECT count(), max(rows) FROM system.part_log WHERE database = {db:String} AND table = 'sink' AND event_type = 'NewPart'", {"db": db})[0]
    assert parts_made >= 20 and max_rows <= 10                                                          # kafka_max_block_size = 5 → 120행이 20개 넘는 파트로 (운영에선 수만 이상으로 키운다)


def test_detach_stops_consumption_and_attach_resumes(ch, kafka, topic, group):
    cmd(ch, "DETACH TABLE kq")
    assert q1(ch, "SELECT count() FROM system.kafka_consumers WHERE database = currentDatabase()") == 0
    produce(kafka, topic, range(120, 125))
    time.sleep(3)
    assert q1(ch, "SELECT count() FROM sink") == 120
    cmd(ch, "ATTACH TABLE kq")
    started = time.monotonic()
    wait_for(lambda: q1(ch, "SELECT count() FROM sink") >= 125, timeout=120)                          # 옛 멤버의 세션이 끝나야 새 컨슈머에 파티션이 온다 (수십 초)
    assert q1(ch, "SELECT max(id) FROM sink") == 124
    assert time.monotonic() - started < 120


def test_broken_message_blocks_by_default_and_streams_with_error_mode(ch, kafka):
    from confluent_kafka.admin import NewTopic
    bad_topic = f"learn-ch15-bad-{uuid.uuid4().hex[:8]}"
    list(kafka["admin"].create_topics([NewTopic(bad_topic, num_partitions=1, replication_factor=1)]).values())[0].result()
    try:
        produce(kafka, bad_topic, [1, 2, 3], bad_ids={2})
        cmd(ch, kafka_table("kbad", bad_topic, f"{bad_topic}-g1"))
        cmd(ch, "CREATE TABLE sink_bad (id UInt64, msg String) ORDER BY id")
        cmd(ch, "CREATE MATERIALIZED VIEW mv_bad TO sink_bad AS SELECT id, msg FROM kbad")
        wait_for(lambda: q1(ch, "SELECT length(exceptions.text) FROM system.kafka_consumers WHERE database = currentDatabase() AND table = 'kbad'") > 0, timeout=30)
        exc = q1(ch, "SELECT exceptions.text[1] FROM system.kafka_consumers WHERE database = currentDatabase() AND table = 'kbad'")
        assert "Cannot parse input" in exc and f"partition: 0, offset: 1" in exc                        # 두 번째 메시지에서 막힌다
        assert q1(ch, "SELECT count() FROM sink_bad") < 3
        cmd(ch, kafka_table("kstream", bad_topic, f"{bad_topic}-g2", kafka_handle_error_mode="stream"))
        cmd(ch, "CREATE TABLE errors (raw String, err String, _offset UInt64) ORDER BY _offset")
        cmd(ch, "CREATE TABLE sink_ok (id UInt64, msg String) ORDER BY id")
        cmd(ch, "CREATE MATERIALIZED VIEW mv_err TO errors AS SELECT _raw_message AS raw, _error AS err, _offset FROM kstream WHERE length(_error) > 0")
        cmd(ch, "CREATE MATERIALIZED VIEW mv_ok TO sink_ok AS SELECT id, msg FROM kstream WHERE length(_error) = 0")
        wait_for(lambda: q1(ch, "SELECT count() FROM errors") >= 1 and q1(ch, "SELECT count() FROM sink_ok") >= 2, timeout=30)
        assert q(ch, "SELECT raw, _offset FROM errors") == [("not json", 1)]
        assert q(ch, "SELECT id FROM sink_ok ORDER BY id") == [(1,), (3,)]                               # 깨진 메시지만 빼고 계속 간다
    finally:
        kafka["admin"].delete_topics([bad_topic])


def test_insert_into_kafka_table_produces(ch, kafka, topic, group):
    cmd(ch, kafka_table("kout", topic, f"{group}-out"))
    cmd(ch, "INSERT INTO kout VALUES (9001, 'from-ch')", **S)
    wait_for(lambda: q1(ch, "SELECT countIf(id = 9001) FROM sink") == 1, timeout=30)                  # kq 의 MV 가 받아 sink 에 쌓인다
    assert q1(ch, "SELECT msg FROM sink WHERE id = 9001") == "from-ch"
    assert err_code(lambda: cmd(ch, kafka_table("ktoomany", topic, f"{group}-x", kafka_num_consumers=100))) == 36   # 컨슈머 수는 코어 수(48) 까지
