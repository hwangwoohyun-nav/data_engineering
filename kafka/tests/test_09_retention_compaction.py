"""notes/09-retention-compaction.md 의 증거. delete 정책은 오래된 세그먼트를 통째로 지우고, compact 정책은 key 별 최신 값만 남긴다.
브로커의 정리 주기를 1초로 줄여 두었다 (docker-compose.yml: log.retention.check.interval.ms, log.cleaner.backoff.ms)."""
import time

from confluent_kafka import Consumer, Producer, TopicPartition

from conftest import broker_exec, consumer_conf, producer_conf, wait_for, wait_value


def produce(name, items):
    """items: (key, value). value None 은 tombstone."""
    p = Producer(producer_conf())
    for k, v in items:
        p.produce(name, key=k, value=v, partition=0)
    assert p.flush(10) == 0


def watermarks(name):
    c = Consumer(consumer_conf())
    try:
        return c.get_watermark_offsets(TopicPartition(name, 0), timeout=5)
    finally:
        c.close()


def read_all(name, timeout=3):
    c = Consumer(consumer_conf(**{"enable.partition.eof": True}))
    c.assign([TopicPartition(name, 0, 0)])
    out = []
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        m = c.poll(0.5)
        if m is None:
            continue
        if m.error():
            if m.error().code() == -191:          # _PARTITION_EOF: 끝까지 읽었다
                break
            raise AssertionError(m.error())
        out.append((m.key(), m.value(), m.offset()))
    c.close()
    return out


def segments(name):
    return sorted(f for f in broker_exec("ls", f"/var/lib/kafka/data/{name}-0").split() if f.endswith(".log"))


def test_retention_deletes_whole_segments_not_messages(topic):
    name = topic(**{"retention.ms": "2000", "segment.ms": "1000"})       # 세그먼트는 1초 지나면 다음 쓰기 때 새로 연다
    produce(name, [(None, f"old{i}") for i in range(5)])                 # 세그먼트 0: old0..4
    time.sleep(1.5)
    produce(name, [(None, "new0")])                                      # 세그먼트 5 가 열린다 (active)
    assert segments(name) == ["00000000000000000000.log", "00000000000000000005.log"]
    low, high = wait_value(lambda: watermarks(name), lambda w: w[0] > 0, timeout=20, what="오래된 세그먼트 삭제")
    assert (low, high) == (5, 6)                                         # low watermark 가 5 로: old0..4 가 통째로 사라졌다
    assert read_all(name) == [(None, b"new0", 5)]
    wait_for(lambda: segments(name) == ["00000000000000000005.log"], timeout=20, what="디스크에서 삭제")
    wait_for(lambda: watermarks(name) == (6, 6), timeout=20, what="active 세그먼트까지 삭제")   # 쓰기가 없어도 active 세그먼트를 롤링한 뒤 지운다 → 토픽이 빈다
    assert segments(name) == ["00000000000000000006.log"] and read_all(name) == []
    produce(name, [(None, "new1")])
    assert read_all(name) == [(None, b"new1", 6)]                        # 오프셋은 이어진다 (7일 retention 토픽에 2000ms 를 걸면 이렇게 전부 사라진다)


def test_reading_below_low_watermark_falls_back_to_auto_offset_reset(topic):
    name = topic(**{"retention.ms": "1000", "segment.ms": "1000"})
    produce(name, [(None, f"old{i}") for i in range(3)])
    time.sleep(1.5)
    produce(name, [(None, "new")])
    wait_for(lambda: watermarks(name)[0] == 3, timeout=20, what="삭제")
    c = Consumer(consumer_conf(**{"auto.offset.reset": "earliest"}))
    c.assign([TopicPartition(name, 0, 0)])                                # 이미 지워진 오프셋 0 을 요청
    m = c.poll(10)
    assert m.offset() == 3 and m.value() == b"new"                       # 에러 없이 earliest(=low watermark) 로 조용히 옮겨 간다
    c.close()
    c = Consumer(consumer_conf(**{"auto.offset.reset": "error"}))
    c.assign([TopicPartition(name, 0, 0)])
    m = c.poll(10)
    assert m.error() is not None and m.error().name() == "_AUTO_OFFSET_RESET"   # error 로 두면 알려 준다 (유실을 알아채고 싶을 때)
    c.close()


def test_compaction_keeps_latest_value_per_key(topic):
    name = topic(**{"cleanup.policy": "compact", "segment.ms": "1000", "min.cleanable.dirty.ratio": "0.01",
                    "delete.retention.ms": "2000", "min.compaction.lag.ms": "0", "max.compaction.lag.ms": "2000"})
    produce(name, [("k1", "v1"), ("k2", "v1"), ("k1", "v2"), ("k3", "v1"), ("k1", "v3"), ("k2", None)])   # k2 의 None = tombstone
    time.sleep(1.5)
    produce(name, [("k4", "v1")])                                        # 롤링: 앞 세그먼트가 "inactive" 가 되어야 compaction 대상
    expected = [(b"k3", b"v1", 3), (b"k1", b"v3", 4), (b"k2", None, 5), (b"k4", b"v1", 6)]

    got = wait_value(lambda: read_all(name), lambda g: [x for x in g if x[0] == b"k1"] == [(b"k1", b"v3", 4)], timeout=40, what="compaction")
    assert got == expected                                               # key 별 최신만, 오프셋은 그대로(0,1,2 가 빈다), tombstone 은 일단 남는다
    assert watermarks(name) == (0, 7)                                    # low watermark 는 0 그대로: compaction 은 오프셋을 안 바꾼다

    time.sleep(2.5)                                                      # delete.retention.ms 가 지나고
    produce(name, [("k5", "v1")])
    time.sleep(1.5)
    produce(name, [("k6", "v1")])                                        # 새 dirty 데이터 + 롤링이 있어야 cleaner 가 다시 돈다
    got = wait_value(lambda: read_all(name), lambda g: all(x[0] != b"k2" for x in g), timeout=40, what="tombstone 제거")
    assert got == [(b"k3", b"v1", 3), (b"k1", b"v3", 4), (b"k4", b"v1", 6), (b"k5", b"v1", 7), (b"k6", b"v1", 8)]   # 두 번째 정리에서 tombstone 도 사라진다


def test_compacted_topic_is_a_table_snapshot_on_replay(topic):
    name = topic(**{"cleanup.policy": "compact", "segment.ms": "1000", "min.cleanable.dirty.ratio": "0.01", "max.compaction.lag.ms": "2000"})
    produce(name, [(f"user{i % 3}", f"balance={i}") for i in range(30)])
    time.sleep(1.5)
    produce(name, [("flush", "x")])
    got = wait_value(lambda: read_all(name), lambda g: len(g) <= 4, timeout=40, what="compaction")
    assert {k: v for k, v, _ in got} == {b"user0": b"balance=27", b"user1": b"balance=28", b"user2": b"balance=29", b"flush": b"x"}
    # 새 consumer 가 처음부터 읽으면 "현재 상태 테이블" 을 얻는다. 변경 이력(balance=0..26)은 없다
