"""notes/00-setup.md 의 증거. docker compose 로 띄운 KRaft 단일 브로커에 produce → consume 왕복이 되는지."""
import confluent_kafka
from confluent_kafka import Consumer, Producer

from conftest import consumer_conf, producer_conf


def test_client_version_is_pinned():
    assert confluent_kafka.version() == "2.16.2"                 # 파이썬 패키지 버전 (str)
    assert confluent_kafka.libversion()[0] == "2.16.0"           # 휠에 같이 들어 있는 librdkafka 버전 (tuple)


def test_single_node_kraft_cluster(admin):
    cluster = admin.describe_cluster(request_timeout=10).result()
    assert cluster.cluster_id
    assert len(cluster.nodes) == 1                    # 브로커 1대
    assert cluster.controller is not None             # KRaft: ZooKeeper 없이 컨트롤러가 브로커 안에 있다
    assert cluster.controller.id == cluster.nodes[0].id


def test_auto_create_is_off(admin):
    md = admin.list_topics(timeout=5)
    assert "learn-does-not-exist" not in md.topics
    assert len(admin.list_topics(topic="learn-does-not-exist", timeout=5).topics["learn-does-not-exist"].partitions) == 0
    assert "learn-does-not-exist" not in admin.list_topics(timeout=5).topics   # 조회해도 저절로 생기지 않는다


def test_produce_consume_roundtrip(topic):
    name = topic(partitions=1)
    delivered = []
    p = Producer(producer_conf())
    p.produce(name, key="k1", value="hello", on_delivery=lambda err, msg: delivered.append((err, msg)))
    assert p.flush(10) == 0                            # 남은(전달 안 된) 메시지 0개
    err, msg = delivered[0]
    assert err is None and msg.topic() == name and msg.partition() == 0 and msg.offset() == 0

    c = Consumer(consumer_conf())
    c.subscribe([name])
    got = c.poll(10)
    c.close()
    assert got is not None and got.error() is None
    assert (got.key(), got.value()) == (b"k1", b"hello")   # 문자열로 보냈지만 받는 쪽은 항상 bytes
