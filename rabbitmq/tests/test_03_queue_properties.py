"""notes/03-queue-properties.md 의 증거: durable/exclusive/auto-delete, 서버 명명 큐, 재선언 불일치, 영속 메시지와 브로커 재시작."""
import threading
import time

import pika
import pytest

from conftest import CONTAINER, Mgmt, connect, consume_n, docker, drain, publish, unique, wait_for


def test_server_named_and_exclusive_queue(conn, mgmt):
    ch = conn.channel()
    name = ch.queue_declare(queue="", exclusive=True).method.queue
    assert name.startswith("amq.gen-")
    info = wait_for(lambda: mgmt.get(f"queues/%2F/{name}", ok=False).status_code == 200 and mgmt.queue(name), what="큐 메타데이터")
    assert (info["durable"], info["exclusive"], info["auto_delete"]) == (False, True, False)
    # 다른 연결에서는 쓸 수 없다 → 405 RESOURCE_LOCKED
    other = connect()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        other.channel().queue_declare(queue=name, passive=True)
    assert e.value.reply_code == 405
    other.close()
    # 연결을 닫으면 큐도 사라진다
    conn.close()
    wait_for(lambda: mgmt.get(f"queues/%2F/{name}", ok=False).status_code == 404, what="exclusive 큐 삭제")


def test_auto_delete_queue_goes_with_last_consumer(conn, mgmt):
    ch = conn.channel()
    q = unique("autodel")
    ch.queue_declare(queue=q, durable=True, auto_delete=True)
    publish(ch, q, "m")
    # consumer 가 한 번도 붙지 않았으면 지워지지 않는다
    time.sleep(1)
    assert mgmt.queue(q)["auto_delete"] is True
    tag = ch.basic_consume(queue=q, on_message_callback=lambda *a: None, auto_ack=True)
    ch.basic_cancel(tag)
    wait_for(lambda: mgmt.get(f"queues/%2F/{q}", ok=False).status_code == 404, what="auto_delete 큐 삭제")


def test_redeclare_mismatch_and_reserved_names(conn, declare_queue):
    q = declare_queue("fixed")
    ch = conn.channel()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.queue_declare(queue=q, durable=True, auto_delete=True)
    assert e.value.reply_code == 406 and "inequivalent arg 'auto_delete'" in e.value.reply_text
    ch = conn.channel()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.queue_declare(queue=q, durable=True, arguments={"x-queue-type": "quorum"})
    assert e.value.reply_code == 406 and "x-queue-type" in e.value.reply_text
    # amq. 접두어는 예약 → 403
    ch = conn.channel()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.queue_declare(queue="amq.mine", durable=True)
    assert e.value.reply_code == 403
    # 이름 255 바이트 초과 → pika 가 프레임을 만들기 전에 거부하거나 브로커가 거부한다
    ch = conn.channel()
    with pytest.raises(Exception):
        ch.queue_declare(queue="x" * 256, durable=True)


def test_purge_and_conditional_delete(conn, declare_queue):
    q = declare_queue("purge")
    ch = conn.channel()
    for i in range(3):
        publish(ch, q, str(i))
    assert ch.queue_purge(queue=q).method.message_count == 3
    publish(ch, q, "left")
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.queue_delete(queue=q, if_empty=True)
    assert e.value.reply_code == 406 and "not empty" in e.value.reply_text
    ch = conn.channel()
    ch.basic_consume(queue=q, on_message_callback=lambda *a: None, auto_ack=True)
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.queue_delete(queue=q, if_unused=True)
    assert e.value.reply_code == 406 and "in use" in e.value.reply_text
    ch = conn.channel()
    assert ch.queue_delete(queue=q).method.message_count == 0        # consumer 가 이미 가져가 0


def test_queue_arguments_visible_in_api(ch, declare_queue, mgmt):
    q = declare_queue("args", arguments={"x-max-length": 10, "x-queue-type": "classic", "x-message-ttl": 60000})
    info = mgmt.queue(q)
    assert info["arguments"] == {"x-max-length": 10, "x-queue-type": "classic", "x-message-ttl": 60000}
    assert info["type"] == "classic" and info["durable"] is True and info["node"] == "rabbit@learn-rabbitmq"
    # 모르는 x- 인자는 그냥 저장만 되고 아무 효과 없음 (오타를 잡아 주지 않는다). x-queue-type 을 안 주면 브로커가 기본값을 채워 넣는다
    q2 = declare_queue("typo", arguments={"x-max-lenght": 1})
    assert mgmt.queue(q2)["arguments"] == {"x-max-lenght": 1, "x-queue-type": "classic"}
    for i in range(3):
        publish(ch, q2, str(i))
    assert len(drain(ch, q2)) == 3


def test_persistent_flag_is_per_message(ch, declare_queue, mgmt):
    q = declare_queue("persist")
    publish(ch, q, "transient", delivery_mode=1)
    publish(ch, q, "persistent", delivery_mode=2)
    publish(ch, q, "default")                                   # properties 없음 = delivery_mode None = 비영속
    info = wait_for(lambda: (lambda i: i if i.get("messages") == 3 else None)(mgmt.queue(q)), what="큐 통계")
    assert info["messages_persistent"] == 1
    got = {b: p.delivery_mode for _, p, b in [ch.basic_get(q, auto_ack=True) for _ in range(3)]}
    assert got == {b"transient": 1, b"persistent": 2, b"default": None}


# ---- 브로커 재시작: 모듈의 마지막 테스트 (다른 테스트의 연결을 끊는다) ----
def test_durable_queue_keeps_only_persistent_messages_across_restart(broker, mgmt):
    conn = connect()
    ch = conn.channel()
    durable_q, exclusive_q = unique("dur"), None
    ch.queue_declare(queue=durable_q, durable=True)
    exclusive_q = ch.queue_declare(queue="", exclusive=True).method.queue
    x = unique("x-transient")
    ch.exchange_declare(exchange=x, exchange_type="fanout", durable=False)   # 비영속 exchange 는 허용된다
    publish(ch, durable_q, "p1", delivery_mode=2)
    publish(ch, durable_q, "t1", delivery_mode=1)
    publish(ch, durable_q, "p2", delivery_mode=2)
    closed = []
    done = threading.Event()
    conn._connection.add_on_close_callback(lambda c, reason: (closed.append(reason), done.set()))

    docker("restart", CONTAINER)
    assert done.wait(60)
    assert conn.is_closed
    assert isinstance(closed[0], (pika.exceptions.ConnectionClosedByBroker, pika.exceptions.StreamLostError))
    wait_for(lambda: Mgmt().get("overview", ok=False).status_code == 200 if _alive() else False, timeout=90, what="브로커 재기동")

    ch = connect().channel()
    # durable 큐는 남고, 그 안의 영속 메시지만 남는다. 순서는 유지
    assert drain(ch, durable_q) == [b"p1", b"p2"]
    for name, code in ((exclusive_q, 404), (None, None)):
        if name:
            with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
                connect().channel().queue_declare(queue=name, passive=True)
            assert e.value.reply_code == code
    # 비영속(durable=False) exchange 는 Khepri 에선 재시작 뒤에도 남아 있다 (durable 플래그만 False 로 기록). 문서에 명시는 없고 관찰 결과
    assert mgmt.get(f"exchanges/%2F/{x}")["durable"] is False
    connect().channel().exchange_delete(exchange=x)
    ch.queue_delete(queue=durable_q)


def _alive():
    try:
        connect(timeout=3).close()
        return True
    except Exception:  # noqa: BLE001
        return False
