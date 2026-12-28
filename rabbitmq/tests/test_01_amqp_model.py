"""notes/01-amqp-model.md 의 증거: 연결/채널, exchange/queue/binding, mandatory return, 메시지 = properties + body."""
import threading
import time

import pika
import pytest

from conftest import connect, consume_n, drain, publish, unique, wait_for


def test_channels_multiplex_one_connection(conn, mgmt):
    ch1, ch2 = conn.channel(), conn.channel()
    assert (ch1.channel_number, ch2.channel_number) == (1, 2)
    # 협상된 한도 = min(클라이언트, 서버). pika 는 65535 를 제안하지만 4.x 서버 기본 channel_max 가 256 이라 256 으로 깎인다. frame_max 131072
    impl = conn._connection
    assert impl.params.channel_max == 256 and impl.params.frame_max == 131072
    # 채널 하나를 닫아도 다른 채널/연결은 그대로
    ch1.close()
    assert ch1.is_closed and ch2.is_open and conn.is_open
    q = ch2.queue_declare(queue="", exclusive=True).method.queue
    assert q.startswith("amq.gen-")


def test_exchange_queue_binding_routing(ch, declare_queue, declare_exchange):
    x = declare_exchange("direct", "direct")
    q = declare_queue("bound")
    ch.queue_bind(queue=q, exchange=x, routing_key="orders")

    publish(ch, "orders", "m1", exchange=x)
    publish(ch, "payments", "dropped", exchange=x)       # 바인딩 없는 key → 버려짐
    assert drain(ch, q) == [b"m1"]

    # 같은 바인딩을 두 번 걸어도 한 번만 전달된다 (바인딩은 집합)
    ch.queue_bind(queue=q, exchange=x, routing_key="orders")
    publish(ch, "orders", "m2", exchange=x)
    assert drain(ch, q) == [b"m2"]

    # 다른 key 로 두 바인딩 → 각각 라우팅. 한 메시지는 한 큐에 1번만
    ch.queue_bind(queue=q, exchange=x, routing_key="refunds")
    publish(ch, "refunds", "m3", exchange=x)
    assert drain(ch, q) == [b"m3"]
    ch.queue_unbind(queue=q, exchange=x, routing_key="orders")
    publish(ch, "orders", "gone", exchange=x)
    assert drain(ch, q) == []


def test_mandatory_returns_unroutable(ch, declare_exchange):
    x = declare_exchange("noq", "direct")
    returned = []
    got = threading.Event()

    def on_return(c, method, props, body):
        returned.append((method, props, body))
        got.set()

    ch.add_on_return_callback(on_return)
    ch.basic_publish(exchange=x, routing_key="nowhere", body=b"lost?", mandatory=True)
    assert got.wait(5)
    method, props, body = returned[0]
    assert (method.reply_code, method.reply_text) == (312, "NO_ROUTE")
    assert method.exchange == x and method.routing_key == "nowhere" and body == b"lost?"
    assert ch.is_open                                     # return 은 오류가 아니다. 채널은 산다
    # mandatory 없이 보내면 아무 일도 없다
    ch.basic_publish(exchange=x, routing_key="nowhere", body=b"silent")
    time.sleep(0.5)
    assert len(returned) == 1


def test_publish_to_missing_exchange_closes_channel(conn, ch):
    # publish 는 응답이 없는 메서드라 호출 자체는 성공하고, 브로커가 비동기로 채널을 닫는다 (404).
    # 닫힘 이유는 그 뒤 처음 응답을 기다리는 RPC 에서 ChannelClosedByBroker 로 받는다
    ch.basic_publish(exchange=unique("missing-x"), routing_key="k", body=b"x")
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.queue_declare(queue="", exclusive=True)
    assert e.value.reply_code == 404 and "no exchange" in e.value.reply_text
    assert ch.is_closed and conn.is_open
    # 닫힌 채널에 publish 는 예외 없이 버려진다 (경고 로그만). RPC 는 ChannelWrongStateError
    ch.basic_publish(exchange="", routing_key="k", body=b"x")
    with pytest.raises(pika.exceptions.ChannelWrongStateError):
        ch.queue_declare(queue="", exclusive=True)


def test_declare_errors(conn, declare_exchange, declare_queue):
    x = declare_exchange("typed", "direct")
    # 같은 이름을 다른 type 으로 재선언 → 406 PRECONDITION_FAILED
    ch = conn.channel()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.exchange_declare(exchange=x, exchange_type="fanout", durable=True)
    assert e.value.reply_code == 406 and "inequivalent arg 'type'" in e.value.reply_text
    # 모르는 type 도 406 PRECONDITION_FAILED (503 COMMAND_INVALID 가 아니다)
    ch = conn.channel()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.exchange_declare(exchange=unique("bad"), exchange_type="x-nope", durable=True)
    assert e.value.reply_code == 406 and "unknown exchange type" in e.value.reply_text
    # default exchange 에는 bind 할 수 없다 → 403 ACCESS_REFUSED
    q = declare_queue("nobind")
    ch = conn.channel()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.queue_bind(queue=q, exchange="", routing_key="k")
    assert e.value.reply_code == 403
    # amq.* 내장 exchange 는 지울 수 없다 → 403
    ch = conn.channel()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.exchange_delete(exchange="amq.direct")
    assert e.value.reply_code == 403
    # passive 선언으로 존재 확인: 있으면 ok, 없으면 404
    ch = conn.channel()
    ch.exchange_declare(exchange=x, passive=True)
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.exchange_declare(exchange=unique("nope"), passive=True)
    assert e.value.reply_code == 404


def test_deleting_exchange_removes_bindings(ch, declare_queue, mgmt):
    x = unique("tmp-x")
    ch.exchange_declare(exchange=x, exchange_type="fanout", durable=True)
    q = declare_queue("orphan")
    ch.queue_bind(queue=q, exchange=x)
    assert any(b["source"] == x for b in mgmt.get(f"queues/%2F/{q}/bindings"))
    ch.exchange_delete(exchange=x)
    # 큐는 남고 바인딩만 사라진다. default exchange 바인딩(큐 이름) 은 항상 있다
    assert [b["source"] for b in mgmt.get(f"queues/%2F/{q}/bindings")] == [""]
    # if_unused: 바인딩이 있으면 406
    x2 = unique("used-x")
    ch.exchange_declare(exchange=x2, exchange_type="fanout", durable=True)
    ch.queue_bind(queue=q, exchange=x2)
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.exchange_delete(exchange=x2, if_unused=True)
    assert e.value.reply_code == 406
    c = connect()
    c.channel().exchange_delete(exchange=x2)
    c.close()


def test_message_is_properties_plus_body(ch, declare_queue):
    q = declare_queue("props")
    props = pika.BasicProperties(
        content_type="application/json", content_encoding="utf-8", delivery_mode=2,
        headers={"x-attempt": 1, "tags": ["a", "b"], "nested": {"k": True}, "ratio": 0.5, "none": None},
        correlation_id="corr-1", reply_to="reply-q", message_id="id-1", type="OrderCreated",
        app_id="learn", user_id="learn", timestamp=1_700_000_000, priority=0, expiration="60000",
    )
    ch.basic_publish(exchange="", routing_key=q, body=b'{"a":1}', properties=props)
    method, got, body = ch.basic_get(queue=q, auto_ack=True)
    assert body == b'{"a":1}' and isinstance(body, bytes)
    assert got.content_type == "application/json" and got.delivery_mode == 2
    assert got.headers == {"x-attempt": 1, "tags": ["a", "b"], "nested": {"k": True}, "ratio": 0.5, "none": None}
    assert (got.correlation_id, got.reply_to, got.message_id, got.type, got.app_id) == ("corr-1", "reply-q", "id-1", "OrderCreated", "learn")
    assert got.timestamp == 1_700_000_000 and got.expiration == "60000"
    # user_id 는 연결 사용자와 같아야 한다. 다르면 406
    ch.basic_publish(exchange="", routing_key=q, body=b"", properties=pika.BasicProperties(user_id="someone-else"))
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.basic_get(queue=q)
    assert e.value.reply_code == 406 and "user_id property set to 'someone-else'" in e.value.reply_text


def test_str_body_is_utf8_and_consume_delivers_in_order(ch, declare_queue):
    q = declare_queue("order")
    for i in range(5):
        publish(ch, q, f"msg-{i}")
    got = consume_n(ch, q, 5)
    assert [b for _, _, b in got] == [f"msg-{i}".encode() for i in range(5)]
    assert [m.delivery_tag for m, _, _ in got] == [1, 2, 3, 4, 5]      # delivery_tag 는 채널 단위 일련번호
    assert all(m.consumer_tag.startswith("ctag") for m, _, _ in got)
