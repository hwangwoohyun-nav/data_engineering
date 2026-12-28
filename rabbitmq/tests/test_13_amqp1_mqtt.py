"""notes/13-amqp1-mqtt.md 의 증거: 4.x 네이티브 AMQP 1.0(주소 v2, outcome, 관리 링크, 스트림 오프셋), 0-9-1 과의 속성 변환, MQTT 플러그인(구독 큐, amq.topic 브리지, 세션/retained/will)."""
import threading
import time

import paho.mqtt.client as mqtt
import pika
import pytest
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties
from rabbitmq_amqp_python_client import (AddressHelper, AMQPMessagingHandler, AmqpMessageRejectedException, Delivery, Environment, ExchangeSpecification, ExchangeType,
                                         ExchangeToQueueBindingSpecification, Message, OffsetSpecification,
                                         QuorumQueueSpecification, StreamConsumerOptions, StreamSpecification)
from rabbitmq_amqp_python_client.exceptions import ValidationCodeException
from rabbitmq_amqp_python_client.qpid.proton import symbol
from rabbitmq_amqp_python_client.qpid.proton._utils import LinkDetached, SendException

from conftest import HOST, MQTT_PORT, PASSWORD, PORT, USER, Mgmt, connect, consume_n, publish, unique, wait_for

AMQP1_URI = f"amqp://{USER}:{PASSWORD}@{HOST}:{PORT}/"                      # vhost 는 마지막 '/' 하나 (%2F 로 쓰면 '%252F' 로 이중 인코딩돼 거부)


class Done(Exception):
    """handler 안에서 던지면 consumer.run() 이 바로 돌아온다 (다른 스레드에서 stop()/close() 하면 멈춘다)."""


class Collect(AMQPMessagingHandler):
    def __init__(self, n, decide=None):
        super().__init__()
        self.n, self.decide, self.seen = n, decide or (lambda body, ctx, ev: ctx.accept(ev)), []

    def on_amqp_message(self, ev):
        m = ev.message
        self.seen.append((bytes(m.body), {str(k): v for k, v in (m.annotations or {}).items()}, m))
        self.decide(bytes(m.body), self.delivery_context, ev)
        if len(self.seen) >= self.n:
            raise Done


def consume_amqp1(conn, addr, n, decide=None, options=None):
    h = Collect(n, decide)
    c = conn.consumer(addr, message_handler=h, consumer_options=options)
    try:
        c.run()
    except Done:
        pass
    c.close()
    return h.seen


@pytest.fixture(scope="module")
def amqp1(broker):
    env = Environment(uri=AMQP1_URI)
    conn = env.connection()
    conn.dial()
    yield conn
    conn.close()
    env.close()


@pytest.fixture(scope="module")
def mg(amqp1):
    m = amqp1.management()
    yield m
    m.close()


def mqtt_client(cid, **kw):
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=cid, protocol=mqtt.MQTTv5, **kw)
    c.username_pw_set(USER, PASSWORD)
    return c


class MqttSub:
    def __init__(self, cid, topic, qos=1, **connect_kw):
        self.got, self.ev = [], threading.Event()
        self.c = mqtt_client(cid)
        self.c.on_message = lambda cl, ud, m: (self.got.append(m), self.ev.set())
        self.c.connect(HOST, MQTT_PORT, **connect_kw)
        self.c.loop_start()
        self.c.subscribe(topic, qos=qos)
        time.sleep(0.5)

    def wait(self, timeout=5):
        assert self.ev.wait(timeout), "MQTT 메시지가 오지 않음"
        self.ev.clear()
        return self.got[-1]

    def close(self):
        self.c.disconnect(); self.c.loop_stop()


def test_amqp1_connection_and_management_link(amqp1, mg, mgmt):
    # 관리 작업은 HTTP 가 아니라 AMQP 1.0 의 /management 링크 쌍으로 한다 (큐/익스체인지/바인딩 선언·삭제·조회)
    q = unique("a1q")
    spec = mg.declare_queue(QuorumQueueSpecification(name=q, deliver_limit=5))
    assert spec.name == q
    info = mg.queue_info(q)
    # 클라이언트 1.0.3 의 deliver_limit 은 인자 이름을 'x-deliver-limit' 으로 보낸다 (올바른 이름은 x-delivery-limit → 브로커는 모르는 인자로 저장만 하고 기본 20 을 쓴다)
    assert info.queue_type.value == "quorum" and info.arguments == {"x-queue-type": "quorum", "x-deliver-limit": 5} and info.message_count == 0
    ex = unique("a1ex")
    mg.declare_exchange(ExchangeSpecification(name=ex, exchange_type=ExchangeType.topic))
    binding_path = mg.bind(ExchangeToQueueBindingSpecification(source_exchange=ex, destination_queue=q, binding_key="k.*"))
    assert binding_path.startswith("/bindings/")
    assert [(b["routing_key"], b["destination"]) for b in mgmt.get(f"exchanges/%2F/{ex}/bindings/source")] == [("k.*", q)]
    conn = wait_for(lambda: [c for c in mgmt.get("connections") if c["protocol"] == "AMQP 1-0"], what="AMQP 1.0 연결 표시")[0]
    assert conn["user"] == USER and "container_id" in conn
    mg.unbind(binding_path); mg.delete_exchange(ex); mg.delete_queue(q)
    with pytest.raises(ValidationCodeException) as e:                                   # 없는 큐 조회는 404
        mg.queue_info(q)
    assert "404" in str(e.value)


def test_amqp1_publish_outcomes(amqp1, mg):
    q = unique("a1out")
    mg.declare_queue(QuorumQueueSpecification(name=q))
    pub = amqp1.publisher(AddressHelper.queue_address(q))                             # /queues/<q>
    assert pub.publish(Message(body=b"m1")).remote_state == Delivery.ACCEPTED            # quorum 과반이 쓰면 accepted
    # /exchanges/<ex>/<key>: 라우팅 안 되면 released (0-9-1 의 basic.return 과 같은 의미), 클라이언트는 SendException(38)
    with pytest.raises(SendException) as e:
        amqp1.publisher(AddressHelper.exchange_address("amq.direct", "nobody")).publish(Message(body=b"lost"))
    assert int(str(e.value)) == Delivery.RELEASED
    # 익명 terminus: 메시지마다 to 주소
    anon = amqp1.publisher()
    assert anon.publish(Message(body=b"m2", address=AddressHelper.queue_address(q))).remote_state == Delivery.ACCEPTED
    with pytest.raises(AmqpMessageRejectedException) as e:                               # 없는 익스체인지 → rejected (클라이언트가 오류 메시지로 감싼다)
        anon.publish(Message(body=b"m3", address=AddressHelper.exchange_address(unique("noex"), "k")))
    assert "no exchange" in str(e.value)
    # 없는 큐를 target 으로 link 를 열면 attach 자체가 거부된다 (delivery outcome 이 아니라 link detach)
    with pytest.raises(LinkDetached) as e:
        amqp1.publisher(AddressHelper.queue_address(unique("noq"))).publish(Message(body=b"x"))
    assert "amqp:not-found" in str(e.value)
    assert mg.queue_info(q).message_count == 2
    pub.close(); anon.close()                                                            # publisher link 를 열어 둔 채 큐를 지우면 resource-deleted 로 detach 된다
    mg.delete_queue(q)


def test_amqp1_consume_dispositions(amqp1, mg):
    q = unique("a1disp")
    mg.declare_queue(QuorumQueueSpecification(name=q))
    pub = amqp1.publisher(AddressHelper.queue_address(q))
    for b in (b"a", b"b", b"c"):
        pub.publish(Message(body=b))
    plan = {b"a": "requeue", b"b": "discard"}

    def decide(body, ctx, ev):
        act = plan.pop(body, "accept")
        if act == "requeue":                                                             # modified(delivery-failed=false) + 애노테이션 → requeue, 키는 symbol 이어야 한다
            ctx.requeue_with_annotations(ev, {symbol("x-opt-why"): "retry"})
        elif act == "discard":                                                           # rejected → DLX 없으면 버림
            ctx.discard(ev)
        else:
            ctx.accept(ev)
    seen = consume_amqp1(amqp1, AddressHelper.queue_address(q), 4, decide)
    assert [s[0] for s in seen] == [b"a", b"b", b"c", b"a"]
    first, again = seen[0], seen[3]
    assert first[2].first_acquirer is True and "x-acquired-count" not in first[1]
    assert again[2].first_acquirer is False and again[1]["x-opt-why"] == "retry" and again[1]["x-acquired-count"] == 1
    assert again[1]["x-routing-key"] == q and again[1]["x-exchange"] == ""              # 브로커가 넣는 애노테이션
    assert mg.queue_info(q).message_count == 0
    pub.close(); mg.delete_queue(q)


def test_amqp1_stream_offsets(amqp1, mg, mgmt):
    s = unique("a1s")
    mg.declare_queue(StreamSpecification(name=s))
    pub = amqp1.publisher(AddressHelper.queue_address(s))
    for i in range(5):
        pub.publish(Message(body=f"s{i}".encode()))
    addr = AddressHelper.queue_address(s)
    assert [(b, a["x-stream-offset"]) for b, a, _ in consume_amqp1(amqp1, addr, 2, options=StreamConsumerOptions(offset_specification=3))] == [(b"s3", 3), (b"s4", 4)]
    assert [b for b, _, _ in consume_amqp1(amqp1, addr, 5, options=StreamConsumerOptions(offset_specification=OffsetSpecification.first))] == [b"s0", b"s1", b"s2", b"s3", b"s4"]
    assert [b for b, _, _ in consume_amqp1(amqp1, addr, 1, options=StreamConsumerOptions(offset_specification=OffsetSpecification.last))] == [b"s4"]
    assert wait_for(lambda: mgmt.queue(s).get("messages") == 5, what="스트림 messages 통계")                                                # accept 해도 스트림은 지워지지 않는다 (관리 링크의 queue_info 는 스트림 message_count 를 0 으로 준다)
    pub.close(); mg.delete_queue(s)


def test_interop_properties_with_0_9_1(amqp1, mg, ch):
    q = unique("a1interop")
    mg.declare_queue(QuorumQueueSpecification(name=q))
    # AMQP 1.0 → 0-9-1: durable→delivery_mode 2, priority, application-properties→headers, id→message_id, ttl→expiration(ms 문자열; proton 의 ttl 은 초), group_id→app_id
    pub = amqp1.publisher(AddressHelper.queue_address(q))
    pub.publish(Message(body=b"from-1.0", durable=True, priority=5, application_properties={"k": "v", "n": 1}, content_type="text/plain",
                        id="mid-1", correlation_id="cid-1", ttl=60, group_id="grp", subject="subj", reply_to="/queues/replies"))
    m, p, body = consume_n(ch, q, 1)[0]
    assert body == b"from-1.0" and p.delivery_mode == 2 and p.priority == 5 and p.headers == {"k": "v", "n": 1}
    assert (p.content_type, p.message_id, p.correlation_id, p.expiration, p.app_id, p.reply_to) == ("text/plain", "mid-1", "cid-1", "60000", "grp", "replies")
    assert p.type is None                                                                # subject 는 0-9-1 쪽 대응이 없다
    # 0-9-1 → AMQP 1.0: x- 헤더는 message annotations, 나머지 헤더는 application-properties, delivery_mode 2→durable, type→x-basic-type
    publish(ch, q, "from-0.9.1", headers={"h": "1", "x-n": 2}, content_type="application/json", message_id="m2", correlation_id="c2",
            expiration="5000", delivery_mode=2, type="evt", app_id="app", reply_to="replies")
    body, ann, msg = consume_amqp1(amqp1, AddressHelper.queue_address(q), 1)[0]
    assert body == b"from-0.9.1" and msg.application_properties == {"h": "1"} and ann["x-n"] == 2 and ann["x-basic-type"] == "evt"
    assert msg.durable is True and msg.content_type == "application/json" and msg.id == "m2" and msg.correlation_id == "c2"
    assert msg.ttl == 5.0 and msg.group_id == "app" and msg.reply_to == "/queues/replies"
    pub.close(); mg.delete_queue(q)


def test_mqtt_subscription_queues_and_topic_translation(broker, mgmt, ch):
    # 구독 = 큐 mqtt-subscription-<client id>qos<N> + amq.topic 바인딩. 토픽 '/'→'.', '+'→'*', '#'→'#'
    cid = unique("sub")
    s1 = MqttSub(cid, "learn/+/b", qos=1)
    name = f"mqtt-subscription-{cid}qos1"
    q = wait_for(lambda: (lambda x: x if x.status_code == 200 else None)(mgmt.get(f"queues/%2F/{name}", ok=False)), what="구독 큐").json()
    assert q["type"] == "classic" and q["durable"] is True and q["exclusive"] is True   # 세션=연결 이면 exclusive
    assert [(b["source"], b["routing_key"]) for b in mgmt.get(f"queues/%2F/{name}/bindings") if b["source"]] == [("amq.topic", "learn.*.b")]
    conn = wait_for(lambda: [c for c in mgmt.get("connections") if c["protocol"] == "MQTT 5-0"], what="MQTT 연결")[0]
    assert conn["client_properties"]["client_id"] == cid
    # QoS 0 구독(세션 만료 0) 은 전용 의사 큐 타입
    s0 = MqttSub(unique("sub0"), "learn/zero", qos=0)
    q0 = mgmt.get(f"queues/%2F/mqtt-subscription-{s0.c._client_id.decode()}qos0")
    assert q0["type"] == "rabbit_mqtt_qos0_queue"
    s1.close(); s0.close()
    wait_for(lambda: mgmt.get(f"queues/%2F/{name}", ok=False).status_code == 404, what="세션 종료로 큐 삭제")


def test_mqtt_amqp_bridging_and_property_conversion(broker, ch, declare_queue):
    sink = declare_queue("mqttsink")
    ch.queue_bind(sink, "amq.topic", "learn.#")
    sub = MqttSub(unique("br"), "learn/+/b", qos=1)
    # 0-9-1 → MQTT: amq.topic 로 publish 하면 MQTT 구독자가 받는다. delivery_mode 1→QoS 0, 2→QoS 1. headers→User Property, correlation_id→Correlation Data
    publish(ch, "learn.a.b", "from-amqp", exchange="amq.topic", headers={"hh": "1"}, content_type="text/plain", correlation_id="cid", delivery_mode=1)
    m = sub.wait()
    assert (m.topic, m.payload, m.qos) == ("learn/a/b", b"from-amqp", 0)
    assert m.properties.UserProperty == [("hh", "1")] and m.properties.CorrelationData == b"cid" and m.properties.ContentType == "text/plain"
    publish(ch, "learn.a.b", "persistent", exchange="amq.topic", delivery_mode=2)
    assert sub.wait().qos == 1
    # MQTT → 0-9-1: routing key 변환, QoS 1→delivery_mode 2, User Property→headers, Response Topic→x-reply-to-topic(reply_to 아님)
    props = Properties(PacketTypes.PUBLISH)
    props.UserProperty = [("u1", "v1")]; props.ContentType = "application/json"; props.CorrelationData = b"cd"; props.ResponseTopic = "learn/reply"
    ch.queue_purge(sink)                                                                 # 위의 0-9-1 publish 도 learn.# 에 걸려 들어와 있다
    pc = mqtt_client(unique("pub")); pc.connect(HOST, MQTT_PORT); pc.loop_start()
    pc.publish("learn/x/b", b'{"m":1}', qos=1, properties=props).wait_for_publish(5)
    m, p, body = consume_n(ch, sink, 1)[0]
    assert (m.exchange, m.routing_key, body) == ("amq.topic", "learn.x.b", b'{"m":1}')
    assert p.delivery_mode == 2 and p.content_type == "application/json" and p.correlation_id == "cd" and p.reply_to is None
    assert p.headers == {"u1": "v1", "x-reply-to-topic": "learn.reply"}
    assert sub.wait().qos == 1                                                           # MQTT→MQTT 는 QoS 유지
    pc.disconnect(); pc.loop_stop(); sub.close()


def test_mqtt_session_retained_and_will(broker, mgmt, ch, declare_queue):
    # MQTT 5 Session Expiry > 0 이면 구독 큐가 연결 종료 뒤에도 남고(x-expires), 오프라인 중 메시지를 모았다가 재연결 때 준다
    cid = unique("persist")
    cp = Properties(PacketTypes.CONNECT); cp.SessionExpiryInterval = 300
    s = MqttSub(cid, "learn/p/#", qos=1, clean_start=False, properties=cp)
    name = f"mqtt-subscription-{cid}qos1"
    q = mgmt.get(f"queues/%2F/{name}")
    assert q["exclusive"] is False and q["arguments"] == {"x-expires": 300000}
    s.close()
    publish(ch, "learn.p.1", "offline", exchange="amq.topic", delivery_mode=2)
    wait_for(lambda: mgmt.get(f"queues/%2F/{name}").get("messages") == 1, what="오프라인 적재")
    flags = []
    s = MqttSub.__new__(MqttSub); s.got, s.ev = [], threading.Event(); s.c = mqtt_client(cid)
    s.c.on_message = lambda cl, ud, m: (s.got.append(m), s.ev.set())
    s.c.on_connect = lambda cl, ud, f, rc, props: flags.append(f.session_present)
    s.c.connect(HOST, MQTT_PORT, clean_start=False, properties=cp); s.c.loop_start()
    assert s.wait().payload == b"offline" and flags == [True]                            # 재구독 없이 받는다
    s.close()
    c = mqtt_client(cid); c.connect(HOST, MQTT_PORT, clean_start=True); c.loop_start(); time.sleep(0.5); c.disconnect(); c.loop_stop()
    wait_for(lambda: mgmt.get(f"queues/%2F/{name}", ok=False).status_code == 404, what="clean start 로 세션 삭제")
    # retained: 토픽마다 마지막 retained 메시지를 노드 로컬 저장소에 두고 새 구독자에게 준다 (와일드카드 구독엔 안 준다)
    pc = mqtt_client(unique("ret")); pc.connect(HOST, MQTT_PORT); pc.loop_start()
    topic = f"learn/ret/{cid}"
    pc.publish(topic, b"last-value", qos=1, retain=True).wait_for_publish(5); time.sleep(0.3)
    r = MqttSub(unique("rsub"), topic, qos=0)
    m = r.wait(); assert (m.payload, m.retain) == (b"last-value", True)
    w = MqttSub(unique("wild"), "learn/ret/#", qos=0)
    assert not w.ev.wait(2)
    pc.publish(topic, b"", qos=1, retain=True).wait_for_publish(5)                       # 빈 payload 로 retained 삭제
    r.close(); w.close(); pc.disconnect(); pc.loop_stop()
    # will: 연결이 비정상 종료되면 브로커가 will 메시지를 publish 한다
    sink = declare_queue("will"); ch.queue_bind(sink, "amq.topic", "learn.will")
    wc = mqtt_client(unique("will")); wc.will_set("learn/will", b"bye", qos=1)
    wc.connect(HOST, MQTT_PORT); wc.loop_start(); time.sleep(0.5)
    wc._sock.close()                                                                      # TCP 를 끊는다 (DISCONNECT 없이)
    assert consume_n(ch, sink, 1, timeout=10)[0][2] == b"bye"
    wc.loop_stop()
