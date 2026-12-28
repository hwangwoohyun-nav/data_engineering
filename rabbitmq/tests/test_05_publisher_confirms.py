"""notes/05-publisher-confirms.md 의 증거: confirm_delivery 의 ack/multiple, mandatory+confirm, 트랜잭션(tx), 성능 비교, kill 뒤 생존."""
import threading
import time
import warnings

import pika
import pytest

from conftest import CONTAINER, Mgmt, connect, docker, drain, params, publish, unique, wait_for


class Confirms:
    """confirm_delivery 콜백을 모아 두고 특정 tag 까지 ack 될 때를 기다린다."""

    def __init__(self, ch):
        self.acks, self.nacks = [], []
        self.lock = threading.Condition()
        self.highest = 0
        self.published = []
        ch.confirm_delivery(self._on_confirm)
        self.ch = ch

    def _on_confirm(self, frame):
        m = frame.method
        with self.lock:
            (self.acks if isinstance(m, pika.spec.Basic.Ack) else self.nacks).append((m.delivery_tag, m.multiple))
            self.highest = max(self.highest, m.delivery_tag)
            self.lock.notify_all()

    def publish(self, routing_key, body, exchange="", mandatory=False, **props):
        self.ch.basic_publish(exchange=exchange, routing_key=routing_key, body=body, mandatory=mandatory,
                              properties=pika.BasicProperties(**props) if props else None,
                              on_publish=self.published.append)

    def wait(self, tag, timeout=10):
        with self.lock:
            assert self.lock.wait_for(lambda: self.highest >= tag, timeout), f"tag {tag} 확인 안 됨 (highest={self.highest})"


def test_confirms_ack_delivery_tags_in_order(declare_queue):
    q = declare_queue("confirm")
    ch = connect().channel()
    assert ch.next_publish_seq_no is None                      # confirm 모드 전엔 번호가 없다
    cf = Confirms(ch)
    assert ch.next_publish_seq_no == 1
    for i in range(5):
        cf.publish(q, f"m{i}")
    cf.wait(5)
    assert cf.published == [1, 2, 3, 4, 5]                      # on_publish 가 준 tag
    assert cf.nacks == []
    acked = set()
    for tag, multiple in cf.acks:
        acked |= set(range(1, tag + 1)) if multiple else {tag}
    assert acked == {1, 2, 3, 4, 5}                             # multiple=True 면 그 번호까지 묶어서 확인
    assert drain(ch, q) == [b"m0", b"m1", b"m2", b"m3", b"m4"]


def test_unroutable_is_returned_then_acked(declare_exchange):
    x = declare_exchange("cf-x", "direct")
    ch = connect().channel()
    returned = threading.Event()
    ch.add_on_return_callback(lambda *a: returned.set())
    cf = Confirms(ch)
    cf.publish("nowhere", b"m", exchange=x, mandatory=True)
    cf.wait(1)
    assert returned.is_set() and cf.acks and not cf.nacks       # ack 는 "브로커가 책임졌다" 지 "큐에 들어갔다" 가 아니다
    # mandatory 없이 unroutable → 그냥 ack
    cf.publish("nowhere", b"m", exchange=x)
    cf.wait(2)
    assert len(cf.acks) == 2


def test_transactions_with_blocking_connection(declare_queue, mgmt):
    # pika 1.5 의 스레드 안전 Connection 엔 tx_* 가 없다. 트랜잭션은 (deprecated) BlockingConnection 으로
    q = declare_queue("tx")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        conn = pika.BlockingConnection(params())
    ch = conn.channel()
    ch.tx_select()
    publish(ch, q, "rolled-back")
    ch.tx_rollback()
    publish(ch, q, "committed")
    assert ch.queue_declare(queue=q, durable=True, passive=True).method.message_count == 0   # commit 전엔 큐에 없다
    ch.tx_commit()
    assert drain(ch, q) == [b"committed"]
    # ack 도 트랜잭션에 묶인다: rollback 하면 ack 가 버려지고 메시지는 unacked 로 남는다 (requeue 되지 않는다)
    publish(ch, q, "ack-in-tx"); ch.tx_commit()
    m, _, _ = ch.basic_get(q, auto_ack=False)
    ch.basic_ack(m.delivery_tag)
    ch.tx_rollback()
    wait_for(lambda: mgmt.queue(q).get("messages_unacknowledged") == 1, what="unacked 1")
    ch.basic_ack(m.delivery_tag); ch.tx_commit()
    wait_for(lambda: mgmt.queue(q).get("messages") == 0, what="큐 비움")
    # 같은 채널에서 confirm 과 tx 를 섞을 수 없다 → 406
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.confirm_delivery()
    assert e.value.reply_code == 406
    conn.close()


def test_tx_per_message_is_much_slower_than_confirm_batch(declare_queue):
    q = declare_queue("perf")
    n = 300
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        tx = pika.BlockingConnection(params()).channel()
    tx.tx_select()
    t0 = time.perf_counter()
    for i in range(n):
        publish(tx, q, "x", delivery_mode=2)
        tx.tx_commit()
    tx_time = time.perf_counter() - t0

    ch = connect().channel()
    cf = Confirms(ch)
    t0 = time.perf_counter()
    for i in range(n):
        cf.publish(q, b"x", delivery_mode=2)
    cf.wait(n)
    confirm_time = time.perf_counter() - t0
    print(f"tx per message {tx_time:.2f}s vs confirm batch {confirm_time:.2f}s ({tx_time / confirm_time:.0f}x)")
    assert tx_time > confirm_time * 3
    assert len(drain(ch, q, limit=2 * n)) == 2 * n


def test_confirmed_persistent_message_survives_kill(broker):
    q = unique("kill")
    ch = connect().channel()
    ch.queue_declare(queue=q, durable=True)
    cf = Confirms(ch)
    cf.publish(q, b"persistent", delivery_mode=2)
    cf.publish(q, b"transient", delivery_mode=1)
    cf.wait(2)
    docker("kill", "-s", "KILL", CONTAINER)                      # fsync 안 된 건 날아가는 상황
    docker("start", CONTAINER)

    def alive():
        try:
            connect(timeout=3).close()
            return Mgmt().get("overview", ok=False).status_code == 200
        except Exception:  # noqa: BLE001
            return False
    wait_for(alive, timeout=120, interval=1, what="브로커 재기동")
    ch = connect().channel()
    assert drain(ch, q) == [b"persistent"]                      # confirm 받은 영속 메시지는 kill 에도 남는다
    ch.queue_delete(queue=q)
