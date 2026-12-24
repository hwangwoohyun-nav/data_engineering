"""notes/01-topics.md 의 증거. 토픽은 파티션의 묶음, 오프셋은 파티션 안에서만 의미가 있고 순서도 파티션 안에서만 보장된다."""
import re

import pytest
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka import TopicCollection
from confluent_kafka.admin import ConfigResource, NewPartitions

from conftest import broker_exec, consumer_conf, producer_conf, wait_for


def produce_all(name, msgs):
    """msgs: (key, value, partition|None). 전부 전달되면 delivery 보고서를 돌려준다."""
    reports = []
    p = Producer(producer_conf())
    for key, value, part in msgs:
        kw = {} if part is None else {"partition": part}
        p.produce(name, key=key, value=value, on_delivery=lambda e, m: reports.append((e, m)), **kw)
    assert p.flush(10) == 0
    assert all(e is None for e, _ in reports)
    return [m for _, m in reports]


def read_partition(name, partition, n, timeout=10):
    """그룹 없이 특정 파티션을 오프셋 0 부터 n 개 읽는다."""
    c = Consumer(consumer_conf())
    c.assign([TopicPartition(name, partition, 0)])
    msgs = c.consume(n, timeout=timeout)
    c.close()
    return msgs


def test_topic_is_a_set_of_partitions(admin, topic):
    name = topic(partitions=3)
    desc = admin.describe_topics(TopicCollection([name]))[name].result()
    assert [p.id for p in desc.partitions] == [0, 1, 2]
    assert all(len(p.replicas) == 1 and p.leader.id == 1 for p in desc.partitions)   # 단일 브로커: 전부 node 1 이 리더
    cfg = admin.describe_configs([ConfigResource(ConfigResource.Type.TOPIC, name)])
    cfg = next(iter(cfg.values())).result()
    assert cfg["retention.ms"].value == "604800000"       # 토픽 설정은 브로커 기본값을 상속: 7일
    assert cfg["cleanup.policy"].value == "delete"


def test_offsets_are_per_partition_and_start_at_zero(topic):
    name = topic(partitions=3)
    msgs = produce_all(name, [(None, f"m{i}", i % 3) for i in range(9)])   # 파티션 0,1,2 에 3개씩 명시 배정
    offsets = {}
    for m in msgs:
        offsets.setdefault(m.partition(), []).append(m.offset())
    assert offsets == {0: [0, 1, 2], 1: [0, 1, 2], 2: [0, 1, 2]}     # 파티션마다 0 부터, 서로 독립
    c = Consumer(consumer_conf())
    for part in range(3):
        assert c.get_watermark_offsets(TopicPartition(name, part), timeout=5) == (0, 3)   # (low, high): high = 다음에 쓰일 오프셋
    c.close()


def test_order_is_guaranteed_only_within_a_partition(topic):
    name = topic(partitions=1)
    produce_all(name, [(None, f"m{i}", None) for i in range(100)])
    got = [m.value() for m in read_partition(name, 0, 100)]
    assert got == [f"m{i}".encode() for i in range(100)]              # 한 파티션 안에서는 보낸 순서 그대로

    name = topic(partitions=3, prefix="multi")
    produce_all(name, [(None, f"m{i}", i % 3) for i in range(30)])
    c = Consumer(consumer_conf())
    c.assign([TopicPartition(name, p, 0) for p in range(3)])
    got = [m.value() for m in c.consume(30, timeout=10)]
    c.close()
    assert sorted(got) == sorted(f"m{i}".encode() for i in range(30))
    assert got != [f"m{i}".encode() for i in range(30)]               # 파티션을 섞어 읽으면 전체 순서는 깨진다
    by_part = {}
    for m in read_partition(name, 0, 10) + read_partition(name, 1, 10) + read_partition(name, 2, 10):
        by_part.setdefault(m.partition(), []).append(int(m.value()[1:]))
    assert all(v == sorted(v) for v in by_part.values())              # 파티션 안에서는 여전히 순서대로


def test_partitions_can_grow_but_never_shrink(admin, topic):
    name = topic(partitions=2)
    admin.create_partitions([NewPartitions(name, 4)])[name].result()
    wait_for(lambda: len(admin.list_topics(topic=name, timeout=5).topics[name].partitions) == 4, what="파티션 4개")
    with pytest.raises(KafkaException) as e:
        admin.create_partitions([NewPartitions(name, 2)])[name].result()
    assert e.value.args[0].name() == "INVALID_PARTITIONS"
    assert read_partition(name, 3, 0, timeout=1) == []               # 새 파티션은 비어 있다 (기존 데이터는 재분배되지 않는다)


def test_messages_live_in_segment_files_per_partition(topic):
    name = topic(partitions=2)
    produce_all(name, [(None, "x" * 100, 0) for _ in range(10)])
    dirs = broker_exec("ls", "/var/lib/kafka/data").split()
    assert {f"{name}-0", f"{name}-1"} <= set(dirs)                    # 디렉터리 = <토픽>-<파티션>
    files = broker_exec("ls", f"/var/lib/kafka/data/{name}-0").split()
    assert {"00000000000000000000.log", "00000000000000000000.index", "00000000000000000000.timeindex"} <= set(files)
    size = int(broker_exec("stat", "-c", "%s", f"/var/lib/kafka/data/{name}-0/00000000000000000000.log"))
    assert size > 10 * 100                                            # 메시지 10개 + 레코드 헤더
    assert int(broker_exec("stat", "-c", "%s", f"/var/lib/kafka/data/{name}-1/00000000000000000000.log")) == 0   # 안 쓴 파티션은 빈 로그
    dump = broker_exec("/opt/kafka/bin/kafka-dump-log.sh", "--files", f"/var/lib/kafka/data/{name}-0/00000000000000000000.log")
    assert re.search(r"baseOffset: 0 lastOffset: 9", dump)           # 10개가 한 배치로 들어갔다 (linger 없이도 flush 전 버퍼링)
