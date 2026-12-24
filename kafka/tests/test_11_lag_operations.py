"""notes/11-lag-operations.md 의 증거. lag 재기, 오프셋 되돌리기(seek / admin reset / 시각 기준), 그룹 관리, DLQ 패턴."""
import re

from confluent_kafka import Consumer, ConsumerGroupState, ConsumerGroupTopicPartitions, Producer, TopicPartition

from conftest import broker_exec, consumer_conf, producer_conf, wait_for


def fill(name, n, ts_base=None):
    p = Producer(producer_conf())
    for i in range(n):
        kw = {} if ts_base is None else {"timestamp": ts_base + i * 1000}
        p.produce(name, value=f"{i}", partition=0, **kw)
    assert p.flush(10) == 0


def consume_n(c, n, timeout=10):
    out = []
    while len(out) < n:
        m = c.poll(timeout)
        assert m is not None and m.error() is None
        out.append(m)
    return out


def group_offset(admin, group, name):
    r = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group, [TopicPartition(name, 0)])])
    return r[group].result(timeout=15).topic_partitions[0].offset


def lag(admin, group, name):
    c = Consumer(consumer_conf())
    _, high = c.get_watermark_offsets(TopicPartition(name, 0), timeout=5)
    c.close()
    committed = group_offset(admin, group, name)
    return high - (committed if committed >= 0 else 0)


def test_lag_is_high_watermark_minus_committed(admin, topic):
    name = topic()
    fill(name, 100)
    group = f"learn-g-lag-{name[-8:]}"
    assert lag(admin, group, name) == 100                                 # 커밋이 없으면 (아직 안 읽은 그룹) 전부가 lag
    c = Consumer(consumer_conf(group, **{"enable.auto.commit": False}))
    c.subscribe([name])
    consume_n(c, 40)
    c.commit(asynchronous=False)
    assert lag(admin, group, name) == 60
    out = broker_exec("/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe", "--group", group)
    row = next(l for l in out.splitlines() if name in l)
    assert re.search(r"\s40\s+100\s+60\s", row)                          # CLI 의 CURRENT-OFFSET / LOG-END-OFFSET / LAG 와 같은 숫자
    c.close()


def test_seek_rewinds_a_live_consumer(topic):
    name = topic()
    fill(name, 20)
    c = Consumer(consumer_conf())
    c.subscribe([name])
    first = consume_n(c, 5)
    assert [m.offset() for m in first] == [0, 1, 2, 3, 4]
    c.seek(TopicPartition(name, 0, 2))                                    # 할당이 끝난 뒤에만 가능 (poll 로 메시지를 받은 뒤)
    assert [m.offset() for m in consume_n(c, 3)] == [2, 3, 4]             # 다시 읽는다 (커밋과 무관, 이 consumer 의 읽기 위치만)
    c.close()


def test_admin_offset_reset_requires_an_inactive_group(admin, topic):
    name = topic()
    fill(name, 50)
    group = f"learn-g-reset-{name[-8:]}"
    c = Consumer(consumer_conf(group))
    c.subscribe([name])
    consume_n(c, 50)
    c.close()                                                             # close 가 50 을 커밋
    assert group_offset(admin, group, name) == 50

    live = Consumer(consumer_conf(group))
    live.subscribe([name])
    live.poll(3)
    target = ConsumerGroupTopicPartitions(group, [TopicPartition(name, 0, 10)])
    res = admin.alter_consumer_group_offsets([target])[group].result(timeout=15)   # 예외는 안 난다. 결과 안의 파티션별 error 를 봐야 한다
    assert res.topic_partitions[0].error.name() == "UNKNOWN_MEMBER_ID"  # 멤버가 살아 있으면 거부 (admin 은 그룹 멤버가 아니므로)
    assert group_offset(admin, group, name) == 50                        # 그대로
    live.close()
    wait_for(lambda: admin.describe_consumer_groups([group])[group].result(timeout=15).state == ConsumerGroupState.EMPTY, what="그룹 EMPTY")

    res = admin.alter_consumer_group_offsets([target])[group].result(timeout=15)
    assert res.topic_partitions[0].offset == 10
    assert group_offset(admin, group, name) == 10                         # 재처리 지점으로 되돌렸다
    again = Consumer(consumer_conf(group))
    again.subscribe([name])
    assert consume_n(again, 1)[0].offset() == 10                          # 새 멤버는 10 부터
    again.close()


def test_offsets_for_times_finds_the_first_offset_at_or_after_a_timestamp(topic):
    name = topic()
    base = 1_700_000_000_000
    fill(name, 10, ts_base=base)                                          # 오프셋 i 의 타임스탬프 = base + i초
    c = Consumer(consumer_conf())
    (tp,) = c.offsets_for_times([TopicPartition(name, 0, base + 3500)], timeout=5)
    assert tp.offset == 4                                                 # 3.5초 시점 이후 첫 메시지는 오프셋 4
    (tp,) = c.offsets_for_times([TopicPartition(name, 0, base + 60_000)], timeout=5)
    assert tp.offset == -1                                                # 그 시각 이후 메시지가 없다 (OFFSET_END 가 아니라 -1)
    c.assign([TopicPartition(name, 0, 4)])
    assert consume_n(c, 1)[0].value() == b"4"                             # "어제 10시부터 다시 처리" 패턴
    c.close()


def test_group_lifecycle_list_describe_delete(admin, topic):
    name = topic()
    fill(name, 3)
    group = f"learn-g-life-{name[-8:]}"
    c = Consumer(consumer_conf(group))
    c.subscribe([name])
    consume_n(c, 3)
    desc = admin.describe_consumer_groups([group])[group].result(timeout=15)
    assert desc.state == ConsumerGroupState.STABLE and len(desc.members) == 1
    c.close()
    groups = admin.list_consumer_groups().result(timeout=15)
    assert group in {g.group_id for g in groups.valid}
    wait_for(lambda: admin.describe_consumer_groups([group])[group].result(timeout=15).state == ConsumerGroupState.EMPTY, what="EMPTY")
    assert group_offset(admin, group, name) == 3                          # 멤버가 없어도 커밋은 남아 있다 (offsets.retention.minutes 동안)
    admin.delete_consumer_groups([group])[group].result(timeout=15)       # 그룹 삭제 = 커밋 삭제
    assert group not in {g.group_id for g in admin.list_consumer_groups().result(timeout=15).valid}
    assert group_offset(admin, group, name) == -1001                      # 이 그룹으로 다시 읽으면 auto.offset.reset 부터


def test_dead_letter_queue_pattern(admin, topic):
    src, dlq = topic(prefix="src"), topic(prefix="dlq")
    fill(src, 5)                                                          # 값 "0".."4", 이 중 "3" 을 독 메시지로 친다
    group = f"learn-g-dlq-{src[-8:]}"
    c = Consumer(consumer_conf(group, **{"enable.auto.commit": False}))
    c.subscribe([src])
    dead = Producer(producer_conf())
    processed = []
    for m in consume_n(c, 5):
        try:
            if m.value() == b"3":
                raise ValueError("poison")
            processed.append(m.value())
        except ValueError as e:
            dead.produce(dlq, key=m.key(), value=m.value(), headers=[("error", str(e)), ("src_topic", src), ("src_offset", str(m.offset()))])
    dead.flush(10)
    c.commit(asynchronous=False)                                          # 독 메시지도 "처리됨" 으로 커밋 → 파티션이 막히지 않는다
    c.close()
    assert processed == [b"0", b"1", b"2", b"4"] and group_offset(admin, group, src) == 5
    r = Consumer(consumer_conf())
    r.assign([TopicPartition(dlq, 0, 0)])
    (bad,) = consume_n(r, 1)
    r.close()
    assert bad.value() == b"3" and dict(bad.headers()) == {"error": b"poison", "src_topic": src.encode(), "src_offset": b"3"}
