"""notes/07-transactions.md 의 증거. 트랜잭션은 여러 파티션에 걸친 쓰기 + 오프셋 커밋을 원자적으로 만들고, read_committed consumer 는 abort 된 것을 못 본다."""
import pytest
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from conftest import consumer_conf, producer_conf


def txn_producer(tid, **conf):
    p = Producer(producer_conf(**{"transactional.id": tid, **conf}))
    p.init_transactions(10)
    return p


def reader(name, isolation="read_committed", partition=0):
    c = Consumer(consumer_conf(**{"isolation.level": isolation}))
    c.assign([TopicPartition(name, partition, 0)])
    return c


def values(c, n, timeout=3):
    return [m.value() for m in c.consume(n, timeout=timeout)]


def test_commit_and_abort_are_visible_only_to_read_uncommitted(topic):
    name = topic()
    p = txn_producer(f"tx-{name}")
    p.begin_transaction()
    p.produce(name, value="c1", partition=0); p.produce(name, value="c2", partition=0)
    p.commit_transaction(10)
    p.begin_transaction()
    p.produce(name, value="a1", partition=0); p.produce(name, value="a2", partition=0)
    p.flush(5)                                                            # 브로커까지 보낸 뒤
    p.abort_transaction(10)
    p.begin_transaction()
    p.produce(name, value="c3", partition=0)
    p.commit_transaction(10)

    rc = reader(name, "read_committed")
    got = rc.consume(3, timeout=5)
    assert [m.value() for m in got] == [b"c1", b"c2", b"c3"]              # abort 된 a1,a2 는 안 보인다
    assert [m.offset() for m in got] == [0, 1, 6]                         # 오프셋 2 = commit 마커, 3,4 = a1,a2, 5 = abort 마커 → 건너뛴다
    assert rc.get_watermark_offsets(TopicPartition(name, 0), timeout=5) == (0, 8)   # 로그에는 8개 (메시지 5 + 마커 3)
    rc.close()
    ru = reader(name, "read_uncommitted")
    assert values(ru, 5, timeout=5) == [b"c1", b"c2", b"a1", b"a2", b"c3"]   # abort 된 것도 디스크엔 있고 read_uncommitted 는 읽는다
    ru.close()


def test_abort_purges_messages_still_in_the_local_queue(topic):
    name = topic()
    p = txn_producer(f"tx-{name}")
    p.begin_transaction()
    p.produce(name, value="never-sent", partition=0)                      # flush 없이
    p.abort_transaction(10)                                               # 큐에 있던 메시지는 버려지고 브로커엔 아무것도 안 간다
    p.begin_transaction()
    p.produce(name, value="c1", partition=0)
    p.commit_transaction(10)
    ru = reader(name, "read_uncommitted")
    got = ru.consume(2, timeout=3)
    assert [(m.value(), m.offset()) for m in got] == [(b"c1", 0)]         # 로그에 abort 흔적조차 없다 (파티션이 트랜잭션에 등록된 적이 없다)
    ru.close()


def test_open_transaction_blocks_read_committed_consumers_behind_it(topic):
    name = topic()
    p = txn_producer(f"tx-{name}")
    p.begin_transaction()
    p.produce(name, value="pending", partition=0)
    p.flush(5)                                                            # 브로커에 썼지만 커밋 안 함
    plain = Producer(producer_conf())
    plain.produce(name, value="plain", partition=0)
    assert plain.flush(5) == 0                                            # 트랜잭션 아닌 producer 의 메시지가 뒤에 들어간다

    rc = reader(name, "read_committed")
    assert values(rc, 2, timeout=3) == []                                 # LSO(last stable offset) 가 0: 열린 트랜잭션 뒤의 'plain' 까지 안 보인다
    ru = reader(name, "read_uncommitted")
    assert values(ru, 2, timeout=5) == [b"pending", b"plain"]
    p.commit_transaction(10)
    assert values(rc, 2, timeout=5) == [b"pending", b"plain"]             # 커밋되면 둘 다 한꺼번에
    rc.close(); ru.close()


def test_same_transactional_id_fences_the_older_producer(topic):
    name = topic()
    old = txn_producer(f"tx-{name}")
    old.begin_transaction()
    old.produce(name, value="from-old", partition=0)
    new = txn_producer(f"tx-{name}")                                      # 같은 transactional.id 로 새 producer (재시작 시나리오)
    with pytest.raises(KafkaException) as e:
        old.commit_transaction(10)
    err = e.value.args[0]
    assert err.fatal() and err.name() in ("_FENCED", "PRODUCER_FENCED", "INVALID_PRODUCER_EPOCH")   # 옛 producer 는 영구 차단
    new.begin_transaction()
    new.produce(name, value="from-new", partition=0)
    new.commit_transaction(10)
    rc = reader(name)
    assert values(rc, 2, timeout=5) == [b"from-new"]                      # 옛 producer 의 열린 트랜잭션은 abort 처리됐다
    rc.close()


def test_consume_transform_produce_commits_offsets_atomically(admin, topic):
    src, dst = topic(prefix="src"), topic(prefix="dst")
    feeder = Producer(producer_conf())
    for i in range(10):
        feeder.produce(src, value=f"{i}", partition=0)
    assert feeder.flush(5) == 0

    group = f"learn-g-eos-{src[-8:]}"
    c = Consumer(consumer_conf(group, **{"enable.auto.commit": False, "isolation.level": "read_committed"}))
    c.subscribe([src])
    p = txn_producer(f"tx-{src}")

    def batch(n, commit):
        msgs = c.consume(n, timeout=10)
        assert len(msgs) == n
        p.begin_transaction()
        for m in msgs:
            p.produce(dst, value=b"out-" + m.value(), partition=0)
        p.send_offsets_to_transaction(c.position(c.assignment()), c.consumer_group_metadata(), 10)   # 입력 오프셋 커밋을 같은 트랜잭션에
        (p.commit_transaction if commit else p.abort_transaction)(10)

    batch(5, commit=True)
    assert c.committed([TopicPartition(src, 0)], timeout=5)[0].offset == 5   # 출력 + 오프셋이 함께 커밋됐다
    batch(5, commit=False)                                                # 처리 실패 시나리오: abort
    assert c.committed([TopicPartition(src, 0)], timeout=5)[0].offset == 5   # 오프셋도 같이 롤백 → 재시작하면 5 부터 다시
    rc = reader(dst)
    assert values(rc, 10, timeout=5) == [f"out-{i}".encode() for i in range(5)]   # 출력도 5개만 (abort 된 5개는 안 보임)
    rc.close(); c.close()


def test_transactional_producer_requires_begin():
    p = txn_producer("tx-standalone-" + __name__)
    with pytest.raises(KafkaException) as e:
        p.produce("learn-whatever", value="x")
    assert e.value.args[0].name() == "_STATE"                              # begin_transaction() 없이는 produce 도 못 한다
