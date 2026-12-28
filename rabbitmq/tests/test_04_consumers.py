"""notes/04-consumers.md 의 증거: basic_get vs basic_consume, auto_ack 유실, ack/nack/reject·requeue, prefetch, 재전달."""
import threading
import time

import pika
import pytest

from conftest import connect, consume_n, drain, publish, unique, wait_for


def _queue_stats(mgmt, q, **expected):
    def check():
        info = mgmt.queue(q)
        return info if all(info.get(k) == v for k, v in expected.items()) else None
    return wait_for(check, timeout=15, what=f"{q} 통계 {expected}")


def test_auto_ack_loses_message_if_consumer_dies(declare_queue, mgmt):
    q = declare_queue("autoack")
    c = connect(); ch = c.channel()
    publish(ch, q, "m")
    got = consume_n(ch, q, 1, auto_ack=True, cancel=False)
    assert [b for _, _, b in got] == [b"m"]
    c.close()                                      # "처리 전에 죽었다"
    _queue_stats(mgmt, q, messages=0)
    assert drain(connect().channel(), q) == []


def test_unacked_message_is_requeued_on_channel_close(declare_queue, mgmt):
    q = declare_queue("requeue")
    c = connect(); ch = c.channel()
    for i in range(3):
        publish(ch, q, f"m{i}")
    # prefetch 없이 consume 하면 3개가 한꺼번에 전달돼 전부 unacked 가 된다 (cancel 은 이미 전달된 것을 되돌리지 않는다)
    got = consume_n(ch, q, 1, auto_ack=False, cancel=True)
    _queue_stats(mgmt, q, messages_unacknowledged=3, messages_ready=0)
    ch.close()
    _queue_stats(mgmt, q, messages_unacknowledged=0, messages_ready=3)
    ch = c.channel()
    ch.basic_qos(prefetch_count=1)
    got = consume_n(ch, q, 1, auto_ack=False, cancel=True)       # m0 만 받고 ack 안 함
    assert got[0][2] == b"m0" and got[0][0].redelivered is True   # 위에서 한 번 전달됐던 것
    _queue_stats(mgmt, q, messages_unacknowledged=1, messages_ready=2)
    ch.close()                                                     # 채널만 닫아도 unacked 는 다시 ready
    _queue_stats(mgmt, q, messages_unacknowledged=0, messages_ready=3)
    ch = c.channel()
    m, _, body = ch.basic_get(q, auto_ack=True)
    assert body == b"m0" and m.redelivered is True                 # 원래 자리(앞) 로 돌아온다, redelivered 표시
    assert drain(ch, q) == [b"m1", b"m2"]
    c.close()


def test_ack_nack_reject_semantics(declare_queue, mgmt):
    q = declare_queue("acks")
    ch = connect().channel()
    for i in range(6):
        publish(ch, q, f"m{i}")
    tags = {}
    for _ in range(6):
        m, _, body = ch.basic_get(q, auto_ack=False)
        tags[body] = m.delivery_tag
    assert list(tags.values()) == [1, 2, 3, 4, 5, 6]
    ch.basic_ack(tags[b"m0"])                                      # 하나만
    ch.basic_ack(tags[b"m2"], multiple=True)                        # 2 까지 전부 (m1 포함)
    ch.basic_reject(tags[b"m3"], requeue=False)                     # 버림 (DLX 없으면 사라짐)
    ch.basic_nack(tags[b"m4"], requeue=True)                        # 되돌림
    ch.basic_nack(tags[b"m5"], multiple=False, requeue=False)
    _queue_stats(mgmt, q, messages=1, messages_unacknowledged=0)
    m, _, body = ch.basic_get(q, auto_ack=True)
    assert body == b"m4" and m.redelivered is True
    # 모르는 delivery tag 를 ack → 채널 닫힘 406
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.basic_ack(999)
        ch.queue_declare(queue=q, passive=True)
    assert e.value.reply_code == 406 and "unknown delivery tag" in e.value.reply_text


def test_round_robin_without_prefetch(declare_queue):
    q = declare_queue("rr")
    ch_pub = connect().channel()
    a, b = connect().channel(), connect().channel()
    got_a, got_b = [], []
    a.basic_consume(q, lambda c, m, p, body: got_a.append(body), auto_ack=False)   # ack 안 함
    b.basic_consume(q, lambda c, m, p, body: (got_b.append(body), c.basic_ack(m.delivery_tag)), auto_ack=False)
    for i in range(10):
        publish(ch_pub, q, f"m{i}")
    wait_for(lambda: len(got_a) + len(got_b) == 10, what="10개 전달")
    # prefetch 가 없으면(0 = 무제한) ack 여부와 상관없이 번갈아 준다
    assert len(got_a) == 5 and len(got_b) == 5
    assert got_a == [b"m0", b"m2", b"m4", b"m6", b"m8"]


def test_prefetch_limits_unacked_per_consumer(declare_queue, mgmt):
    q = declare_queue("qos")
    ch_pub = connect().channel()
    a, b = connect().channel(), connect().channel()
    a.basic_qos(prefetch_count=1); b.basic_qos(prefetch_count=1)
    got_a, got_b = [], []
    a.basic_consume(q, lambda c, m, p, body: got_a.append(body), auto_ack=False)   # 느린(멈춘) consumer
    b.basic_consume(q, lambda c, m, p, body: (got_b.append(body), c.basic_ack(m.delivery_tag)), auto_ack=False)
    for i in range(10):
        publish(ch_pub, q, f"m{i}")
    wait_for(lambda: len(got_a) + len(got_b) == 10, what="10개 전달")
    assert len(got_a) == 1 and len(got_b) == 9                    # a 는 unacked 1개에서 멈춘다
    _queue_stats(mgmt, q, messages_unacknowledged=1)
    # prefetch 는 consumer 가 아니라 채널 단위 기본(global=False 는 "consumer 별" 이 아니라 "이 채널의 새 consumer 들")
    cons = [c for c in mgmt.get("consumers") if c["queue"]["name"] == q]
    assert sorted(c["prefetch_count"] for c in cons) == [1, 1]


def test_global_qos_is_deprecated_and_downgraded(declare_queue, mgmt):
    # global_qos 는 4.4 에서 denied_by_default 인 deprecated feature. 거부(채널 닫힘) 가 아니라 QosOk 를 주고
    # consumer 별 prefetch 로 취급하며, 브로커 로그에 error 를 남긴다
    from conftest import docker
    phases = {f["name"]: f["deprecation_phase"] for f in __import__("json").loads(
        docker("exec", "learn-rabbitmq", "rabbitmqctl", "-q", "list_deprecated_features", "--formatter", "json"))}
    assert phases["global_qos"] == "denied_by_default" and phases["transient_nonexcl_queues"] == "denied_by_default"
    q = declare_queue("gqos")
    ch = connect().channel()
    assert ch.basic_qos(prefetch_count=7, global_qos=True).method.NAME == "Basic.QosOk"
    assert ch.is_open
    ch.basic_consume(q, lambda *a: None)
    cons = wait_for(lambda: [c for c in mgmt.get("consumers") if c["queue"]["name"] == q], what="consumer 등록")
    assert cons[0]["prefetch_count"] == 7
    # 경고는 노드당 한 번만 기록된다 (처음 쓴 뒤로는 조용히 같은 처리)
    assert "`global_qos` is deprecated" in docker("logs", "learn-rabbitmq")


def test_basic_get_is_polling_consume_is_push(declare_queue):
    q = declare_queue("push")
    ch = connect().channel()
    assert ch.basic_get(q, auto_ack=True) == (None, None, None)     # 비어 있으면 즉시 None
    got = []
    ev = threading.Event()
    ch.basic_consume(q, lambda c, m, p, body: (got.append(body), ev.set()), auto_ack=True)
    time.sleep(0.3)
    publish(connect().channel(), q, "later")
    assert ev.wait(5) and got == [b"later"]                         # consumer 가 먼저 붙어 있어도 나중 메시지를 받는다


def test_consumer_cancel_from_broker(declare_queue, mgmt):
    q = unique("gone")
    c = connect(); ch = c.channel()
    ch.queue_declare(queue=q, durable=True)
    cancelled = threading.Event()
    ch.add_on_cancel_callback(lambda frame: cancelled.set())
    tag = ch.basic_consume(q, lambda *a: None)
    assert ch.queue_declare(queue=q, durable=True, passive=True).method.consumer_count == 1
    connect().channel().queue_delete(queue=q)                       # 큐가 지워지면 브로커가 Basic.Cancel 을 보낸다
    assert cancelled.wait(5)
    assert ch.is_open                                               # 채널은 산다
    # 클라이언트 쪽 cancel: 그 뒤 메시지는 안 온다
    q2 = unique("cancel"); ch.queue_declare(queue=q2, durable=True)
    got = []
    tag = ch.basic_consume(q2, lambda c, m, p, body: got.append(body), auto_ack=True)
    ch.basic_cancel(tag)
    publish(ch, q2, "after-cancel")
    time.sleep(0.5)
    assert got == [] and drain(ch, q2) == [b"after-cancel"]
    ch.queue_delete(queue=q2)
    c.close()
