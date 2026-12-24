"""notes/03-consumer-groups.md 의 증거. 그룹 안에서는 파티션을 나눠 갖고, 그룹끼리는 독립적으로 같은 데이터를 읽는다."""
import time

from confluent_kafka import Consumer, ConsumerGroupState, Producer, TopicPartition

from conftest import consumer_conf, producer_conf, wait_for


def fill(name, n, partitions=1):
    p = Producer(producer_conf())
    p.list_topics(name, timeout=5)
    for i in range(n):
        p.produce(name, key=f"k{i}", value=f"m{i}", partition=i % partitions)
    assert p.flush(10) == 0


def wait_assignment(consumers, total):
    """poll 을 돌려 그룹 조인을 진행시키고, 전체 할당 파티션 수가 total 이 될 때까지 기다린다."""
    def assigned():
        for c in consumers:
            c.poll(0.2)
        parts = [c.assignment() for c in consumers]
        return parts if sum(map(len, parts)) == total else None
    return wait_for(assigned, timeout=30, what=f"파티션 {total}개 할당")


def drain(c, n, timeout=10):
    out = []
    deadline = time.monotonic() + timeout
    while len(out) < n and time.monotonic() < deadline:
        m = c.poll(0.5)
        if m is not None and m.error() is None:
            out.append(m)
    return out


def test_group_splits_partitions_among_members(admin, topic):
    name = topic(partitions=3)
    group = f"learn-g-split-{name[-8:]}"
    a, b = (Consumer(consumer_conf(group)) for _ in range(2))
    a.subscribe([name]); b.subscribe([name])
    pa, pb = wait_assignment([a, b], 3)
    assert {len(pa), len(pb)} == {1, 2}                                   # 3개를 2명이 나눠 갖는다 (겹치지 않음)
    assert {tp.partition for tp in pa} | {tp.partition for tp in pb} == {0, 1, 2}

    fill(name, 30, partitions=3)
    got_a, got_b = drain(a, 30, timeout=3), drain(b, 30, timeout=3)
    assert len(got_a) + len(got_b) == 30                                  # 한 메시지는 그룹 안에서 한 명만 받는다
    assert {m.partition() for m in got_a} == {tp.partition for tp in pa}  # 자기 파티션 것만

    desc = admin.describe_consumer_groups([group])[group].result()
    assert desc.state == ConsumerGroupState.STABLE and len(desc.members) == 2
    assert desc.partition_assignor in ("range", "roundrobin")             # 기본 할당 전략 (08장에서 cooperative-sticky 로 바꾼다)
    a.close(); b.close()


def test_more_consumers_than_partitions_leaves_some_idle(topic):
    name = topic(partitions=2)
    group = f"learn-g-idle-{name[-8:]}"
    cs = [Consumer(consumer_conf(group)) for _ in range(4)]
    for c in cs:
        c.subscribe([name])
    parts = wait_assignment(cs, 2)
    assert sorted(map(len, parts)) == [0, 0, 1, 1]                        # 파티션 수가 병렬도의 상한: 2명은 논다
    for c in cs:
        c.close()


def test_groups_are_independent(topic):
    name = topic(partitions=1)
    fill(name, 10)
    g1, g2 = Consumer(consumer_conf()), Consumer(consumer_conf())         # 서로 다른 group.id
    g1.subscribe([name]); g2.subscribe([name])
    assert [m.value() for m in drain(g1, 10)] == [f"m{i}".encode() for i in range(10)]
    assert [m.value() for m in drain(g2, 10)] == [f"m{i}".encode() for i in range(10)]   # 둘 다 전부 읽는다 (큐가 아니라 로그)
    g1.close(); g2.close()


def test_auto_offset_reset_latest_misses_messages_sent_before_assignment(topic):
    name = topic(partitions=1)
    fill(name, 5)                                                         # 구독 전에 쌓인 5개
    c = Consumer(consumer_conf(**{"auto.offset.reset": "latest"}))
    c.subscribe([name])
    fill(name, 5)                                                         # 구독 직후 (할당 전) 5개
    assert c.poll(3) is None                                              # latest: 위 10개는 안 보인다
    wait_assignment([c], 1)
    fill(name, 3)                                                         # 할당 뒤 3개
    got = drain(c, 3)
    assert [m.value() for m in got] == [b"m0", b"m1", b"m2"] and got[0].offset() == 10
    c.close()

    e = Consumer(consumer_conf(**{"auto.offset.reset": "earliest"}))     # 새 그룹 + earliest: 처음부터
    e.subscribe([name])
    assert len(drain(e, 13)) == 13
    e.close()


def test_assign_skips_the_group_protocol(topic):
    name = topic(partitions=2)
    fill(name, 10, partitions=2)
    c = Consumer(consumer_conf())
    c.assign([TopicPartition(name, 1, 0)])                                # 리밸런스 없이 내가 고른 파티션/오프셋
    assert c.assignment() == [TopicPartition(name, 1)]                   # 즉시 할당 (join 안 함)
    got = drain(c, 5)
    assert [m.partition() for m in got] == [1] * 5
    c.close()


def test_leaving_member_hands_partitions_to_the_rest(topic):
    name = topic(partitions=3)
    group = f"learn-g-leave-{name[-8:]}"
    a, b = Consumer(consumer_conf(group)), Consumer(consumer_conf(group))
    a.subscribe([name]); b.subscribe([name])
    wait_assignment([a, b], 3)
    b.close()                                                             # 정상 종료 → LeaveGroup → 즉시 리밸런스
    (pa,) = wait_assignment([a], 3)
    assert {tp.partition for tp in pa} == {0, 1, 2}                       # 남은 한 명이 전부 가져간다
    a.close()
