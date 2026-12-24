"""notes/02-producer.md 의 증거. produce() 는 버퍼에 넣고 끝. 전달 결과는 poll()/flush() 안에서 콜백으로 온다. 파티션은 key 로 정해진다."""
import re
import time

import pytest
from confluent_kafka import Consumer, KafkaException, Producer, TIMESTAMP_CREATE_TIME, TopicPartition

from conftest import broker_exec, consumer_conf, producer_conf


def murmur2(data: bytes) -> int:
    """Kafka Java 클라이언트의 org.apache.kafka.common.utils.Utils.murmur2 를 그대로 옮긴 것."""
    length = len(data)
    seed = 0x9747B28C
    m = 0x5BD1E995
    r = 24
    h = (seed ^ length) & 0xFFFFFFFF
    length4 = length // 4
    for i in range(length4):
        i4 = i * 4
        k = data[i4] | (data[i4 + 1] << 8) | (data[i4 + 2] << 16) | (data[i4 + 3] << 24)
        k = (k * m) & 0xFFFFFFFF
        k ^= k >> r
        k = (k * m) & 0xFFFFFFFF
        h = (h * m) & 0xFFFFFFFF
        h ^= k
    extra = length % 4
    if extra >= 3:
        h ^= (data[(length & ~3) + 2] & 0xFF) << 16
    if extra >= 2:
        h ^= (data[(length & ~3) + 1] & 0xFF) << 8
    if extra >= 1:
        h ^= data[length & ~3] & 0xFF
        h = (h * m) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * m) & 0xFFFFFFFF
    h ^= h >> 15
    return h


def java_partition(key: bytes, n: int) -> int:
    return (murmur2(key) & 0x7FFFFFFF) % n


def send(name, msgs, **conf):
    reports = []
    p = Producer(producer_conf(**conf))
    p.list_topics(name, timeout=5)                    # 토픽 메타데이터를 먼저 받아 둔다 (없으면 첫 메시지들은 파티셔너를 거치지 않고 흩어진다)
    for key, value in msgs:
        p.produce(name, key=key, value=value, on_delivery=lambda e, m: reports.append((e, m)))
    assert p.flush(10) == 0
    return reports


def test_produce_is_async_and_callbacks_run_inside_poll(topic):
    name = topic()
    reports = []
    p = Producer(producer_conf())
    p.produce(name, value="a", on_delivery=lambda e, m: reports.append(m))
    time.sleep(0.5)                                   # 브로커에는 이미 갔지만
    assert reports == [] and len(p) >= 1              # 콜백은 아직 안 불렸고 전달 보고를 가져갈 때까지 큐 길이에 센다
    assert p.poll(1) == 1                             # poll 이 이벤트 1개를 처리하며 콜백을 부른다
    assert len(reports) == 1 and len(p) == 0
    assert reports[0].offset() == 0 and reports[0].timestamp()[0] == TIMESTAMP_CREATE_TIME


def test_errors_arrive_in_the_callback_not_as_exceptions():
    p = Producer(producer_conf())
    p.produce("learn-no-such-topic", value="x", on_delivery=lambda e, m: None)
    assert p.flush(3) == 1                                               # 토픽이 없어도(auto-create off) 실패가 아니라 메타데이터를 기다리며 큐에 남는다

    reports = send("learn-no-such-topic", [(None, "x")], **{"message.timeout.ms": 2000})
    err, msg = reports[0]
    assert err is not None and err.name() == "_MSG_TIMED_OUT"            # message.timeout.ms 가 지나야 콜백으로 실패가 온다
    assert err.retriable() is False and msg.value() == b"x"              # 실패한 메시지도 콜백에서 돌려받는다


def test_local_checks_raise_immediately(topic):
    name = topic()
    p = Producer(producer_conf(**{"message.max.bytes": 10_000}))
    with pytest.raises(KafkaException) as e:
        p.produce(name, value=b"x" * 20_000)
    assert e.value.args[0].name() == "MSG_SIZE_TOO_LARGE"               # 브로커까지 가지 않는다
    with pytest.raises(TypeError):
        p.produce(name, value=123)                                       # 직렬화는 내 몫: bytes/str 만 받는다

    small = Producer(producer_conf(**{"queue.buffering.max.messages": 5, "linger.ms": 5000}))
    for i in range(5):
        small.produce(name, value=f"{i}")
    with pytest.raises(BufferError):
        small.produce(name, value="6")                                   # 큐가 차면 BufferError: poll() 로 비워야 한다
    small.poll(0)
    assert small.flush(10) == 0


def test_same_key_same_partition_and_default_hash_is_not_java_compatible(topic):
    name = topic(partitions=12)
    keys = [f"user-{i}" for i in range(60)]
    default = {m.key(): m.partition() for _, m in send(name, [(k, "v") for k in keys] * 2)}
    assert len(default) == 60                                            # 같은 key 는 두 번 보내도 같은 파티션
    java = {m.key(): m.partition() for _, m in send(name, [(k, "v") for k in keys], partitioner="murmur2_random")}
    assert all(java[k.encode()] == java_partition(k.encode(), 12) for k in keys)   # murmur2_random = Java 클라이언트와 동일
    assert sum(default[k] != java[k] for k in java) > 20                 # 기본(consistent_random, CRC32)은 Java 와 다르게 배정한다


def test_null_key_is_sticky_per_batch(topic):
    name = topic(partitions=6)
    msgs = [(None, f"{i}") for i in range(200)]
    sticky = {m.partition() for _, m in send(name, msgs, **{"sticky.partitioning.linger.ms": 2000, "linger.ms": 100})}
    assert len(sticky) == 1                                              # key 가 없으면 한동안 한 파티션에 몰아 보낸다 (배치 효율)
    random = {m.partition() for _, m in send(name, msgs, **{"sticky.partitioning.linger.ms": 0})}
    assert len(random) >= 4                                              # sticky 를 끄면 메시지마다 무작위


def test_linger_controls_batching(topic):
    name = topic()
    p = Producer(producer_conf(**{"linger.ms": 500}))
    for i in range(50):
        p.produce(name, value=f"{i}", partition=0)
        p.poll(0)
    assert p.flush(10) == 0
    one_batch = broker_exec("/opt/kafka/bin/kafka-dump-log.sh", "--files", f"/var/lib/kafka/data/{name}-0/00000000000000000000.log")
    assert "baseOffset: 0 lastOffset: 49" in one_batch                   # 500ms 모았다가 한 배치

    name = topic(prefix="nolinger")
    p = Producer(producer_conf(**{"linger.ms": 0}))
    for i in range(20):
        p.produce(name, value=f"{i}", partition=0)
        p.flush(5)                                                       # 하나씩 보내면
    many = broker_exec("/opt/kafka/bin/kafka-dump-log.sh", "--files", f"/var/lib/kafka/data/{name}-0/00000000000000000000.log")
    assert len(re.findall(r"baseOffset: (\d+) lastOffset: \1 ", many)) == 20   # 배치 20개 (1개짜리)


def test_headers_and_timestamp(topic):
    name = topic()
    reports = []
    p = Producer(producer_conf())
    p.produce(name, value="v", headers=[("trace", b"abc"), ("retry", None)], timestamp=1_700_000_000_000,
              on_delivery=lambda e, m: reports.append(m))
    p.flush(10)
    assert reports[0].headers() is None                                  # 전달 보고의 Message 에는 헤더가 실리지 않는다
    assert reports[0].timestamp() == (TIMESTAMP_CREATE_TIME, 1_700_000_000_000)
    c = Consumer(consumer_conf())
    c.assign([TopicPartition(name, 0, 0)])
    m = c.poll(10)
    c.close()
    assert m.headers() == [("trace", b"abc"), ("retry", None)]           # 읽는 쪽에서는 보인다
    assert m.timestamp() == (TIMESTAMP_CREATE_TIME, 1_700_000_000_000)   # 보낸 쪽이 찍은 시각이 그대로 저장된다
