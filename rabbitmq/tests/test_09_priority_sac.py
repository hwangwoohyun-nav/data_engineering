"""notes/09-priority-sac.md 의 증거: 우선순위 큐, consumer priority, single active consumer, exclusive consumer, 순서 보장."""
import threading
import time

import pika
import pytest

from conftest import connect, consume_n, drain, publish, unique, wait_for


def test_classic_priority_queue(ch, declare_queue):
    q = declare_queue("prio", arguments={"x-max-priority": 5})
    for body, prio in [("p0", 0), ("p3", 3), ("p9", 9), ("none", None), ("p5", 5), ("p3b", 3)]:
        ch.basic_publish("", q, body.encode(), properties=pika.BasicProperties(priority=prio) if prio is not None else None)
    time.sleep(0.3)
    got = [ch.basic_get(q, auto_ack=True) for _ in range(6)]
    # 높은 우선순위 먼저, 같은 우선순위끼리는 FIFO. 최대(5) 를 넘는 9 는 5 로 잘려 p5 와 같은 등급, priority 없음은 0
    assert [b for _, _, b in got] == [b"p9", b"p5", b"p3", b"p3b", b"p0", b"none"]
    assert [p.priority for _, p, _ in got] == [9, 5, 3, 3, 0, None]                 # 속성 값은 그대로


def test_priority_only_matters_while_queued(declare_queue):
    # consumer 가 이미 붙어 있으면 메시지는 큐에 머물지 않고 바로 가므로 도착 순서대로다
    q = declare_queue("prio-live", arguments={"x-max-priority": 5})
    c = connect(); ch = c.channel(); ch.basic_qos(prefetch_count=100)
    got = []
    ch.basic_consume(q, lambda c_, m, p, body: (got.append(body), c_.basic_ack(m.delivery_tag)))
    pub = connect().channel()
    for body, prio in [("low", 1), ("high", 5), ("mid", 3)]:
        pub.basic_publish("", q, body.encode(), properties=pika.BasicProperties(priority=prio))
        time.sleep(0.1)
    wait_for(lambda: len(got) == 3, what="3건")
    assert got == [b"low", b"high", b"mid"]
    c.close()


def test_quorum_queue_strict_priorities(ch, declare_queue):
    # 4.3+: quorum 큐는 x-max-priority 없이(무시됨) priority 속성으로 엄격한 32 단계(0~31). 31 초과는 31 로 취급
    q = declare_queue("qq-prio", arguments={"x-queue-type": "quorum"})
    seq = [("a", 5), ("b", 9), ("c", 6), ("d", 7), ("e", 5), ("f", 1), ("g", 4), ("h", 2), ("x", 31), ("y", 255), ("j", 0)]
    for body, prio in seq:
        ch.basic_publish("", q, body.encode(), properties=pika.BasicProperties(priority=prio))
    wait_for(lambda: ch.queue_declare(queue=q, durable=True, passive=True).method.message_count == len(seq), what="적재")
    ch.basic_qos(prefetch_count=20)
    got = consume_n(ch, q, len(seq), auto_ack=False)
    assert [b for _, _, b in got] == [b"x", b"y", b"b", b"d", b"c", b"a", b"e", b"g", b"h", b"f", b"j"]   # 같은 등급은 FIFO (x 가 y 보다 먼저)
    assert [p.priority for _, p, _ in got][:2] == [31, 255]                                              # 속성 값은 그대로


def test_single_active_consumer_failover_in_order(declare_queue, mgmt):
    q = declare_queue("sac", arguments={"x-single-active-consumer": True})
    a, b = connect(), connect()
    ch_a, ch_b = a.channel(), b.channel()
    ch_a.basic_qos(prefetch_count=10); ch_b.basic_qos(prefetch_count=10)
    got_a, got_b = [], []
    tag_a = ch_a.basic_consume(q, lambda c, m, p, body: (got_a.append(body), c.basic_ack(m.delivery_tag)), consumer_tag="consumer-a")
    tag_b = ch_b.basic_consume(q, lambda c, m, p, body: (got_b.append(body), c.basic_ack(m.delivery_tag)), consumer_tag="consumer-b")
    pub = connect().channel()
    for i in range(4):
        publish(pub, q, f"m{i}")
    wait_for(lambda: len(got_a) == 4, what="a 가 전부")
    assert got_b == []                                                                 # b 는 대기 (붙은 순서대로 활성)
    cons = wait_for(lambda: (lambda cs: cs if len(cs) == 2 else None)([c for c in mgmt.get("consumers") if c["queue"]["name"] == q]), what="consumer 2")
    assert {c["consumer_tag"]: c["active"] for c in cons} == {"consumer-a": True, "consumer-b": False}
    assert mgmt.queue(q)["single_active_consumer_tag"] == "consumer-a"
    # a 가 사라지면 b 가 이어받는다
    a.close()
    for i in range(4, 7):
        publish(pub, q, f"m{i}")
    wait_for(lambda: len(got_b) == 3, what="b 가 이어받음")
    assert got_b == [b"m4", b"m5", b"m6"]
    b.close()


def test_sac_and_exclusive_consumer_are_different(declare_queue):
    q = declare_queue("sac2", arguments={"x-single-active-consumer": True})
    c = connect(); ch = c.channel(); ch.basic_qos(prefetch_count=1)
    # SAC 큐에 exclusive consumer 는 불가 → 403 ACCESS_REFUSED "in exclusive use" (메시지는 좀 엉뚱하다)
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.basic_consume(q, lambda *a: None, exclusive=True)
    assert e.value.reply_code == 403 and "exclusive use" in e.value.reply_text
    # 일반 큐의 exclusive consumer: 두 번째 consumer 는 403 ACCESS_REFUSED
    q2 = declare_queue("excl")
    ch1 = c.channel()
    ch1.basic_consume(q2, lambda *a: None, exclusive=True)
    ch2 = connect().channel()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch2.basic_consume(q2, lambda *a: None)
    assert e.value.reply_code == 403 and "exclusive" in e.value.reply_text
    c.close()


def test_consumer_priority(declare_queue):
    # x-priority 가 높은 consumer 가 받을 수 있는 동안엔 낮은 consumer 는 놀린다
    q = declare_queue("cprio")
    lo, hi = connect().channel(), connect().channel()
    lo.basic_qos(prefetch_count=10); hi.basic_qos(prefetch_count=10)
    got_lo, got_hi = [], []
    lo.basic_consume(q, lambda c, m, p, body: (got_lo.append(body), c.basic_ack(m.delivery_tag)), arguments={"x-priority": 0})
    hi.basic_consume(q, lambda c, m, p, body: (got_hi.append(body), c.basic_ack(m.delivery_tag)), arguments={"x-priority": 10})
    pub = connect().channel()
    for i in range(6):
        publish(pub, q, f"m{i}")
    wait_for(lambda: len(got_lo) + len(got_hi) == 6, what="6건")
    assert len(got_hi) == 6 and got_lo == []
    # hi 가 prefetch 를 다 쓰면(unacked 가득) lo 로 흘러간다
    hi2 = connect().channel(); hi2.basic_qos(prefetch_count=1)
    got_hi2 = []
    hi2.basic_consume(q, lambda c, m, p, body: got_hi2.append(body), arguments={"x-priority": 20})     # ack 안 함
    for i in range(6, 10):
        publish(pub, q, f"m{i}")
    wait_for(lambda: len(got_hi2) + len(got_hi) == 10, what="10건")
    assert len(got_hi2) == 1 and len(got_hi) == 9 and got_lo == []


def test_ordering_guarantee_and_requeue_break(declare_queue):
    # 한 채널로 publish 한 메시지는 큐에 그 순서로 들어가고 consumer 하나면 그 순서로 온다.
    # 하지만 중간 메시지를 requeue 하면 그 메시지가 앞으로 돌아와 소비 순서는 깨진다 (publish 순서 ≠ 처리 순서)
    q = declare_queue("order")
    pub = connect().channel()
    for i in range(5):
        publish(pub, q, f"m{i}")
    ch = connect().channel(); ch.basic_qos(prefetch_count=1)
    seen = []
    got = consume_n(ch, q, 1, auto_ack=False); seen.append(got[0][2]); ch.basic_ack(got[0][0].delivery_tag)
    got = consume_n(ch, q, 1, auto_ack=False); seen.append(got[0][2]); ch.basic_nack(got[0][0].delivery_tag, requeue=True)   # m1 되돌림
    for _ in range(4):
        got = consume_n(ch, q, 1, auto_ack=False); seen.append(got[0][2]); ch.basic_ack(got[0][0].delivery_tag)
    assert seen == [b"m0", b"m1", b"m1", b"m2", b"m3", b"m4"]                      # 되돌아온 m1 이 다시 앞
    # consumer 2개 + prefetch 1 로 "순서대로 처리" 는 보장되지 않는다 (병렬) → SAC 또는 파티셔닝(super stream)
