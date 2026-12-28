"""notes/14-shovel-federation-kafka.md 의 증거: 동적 shovel(같은 브로커/클러스터로, forward headers, 비우면 종료), exchange/queue federation(클러스터가 upstream), Kafka 와 소비 모델 비교."""
import socket
import time
import uuid

import pika
import pytest

from conftest import CLUSTER_MGMT_PORTS, CLUSTER_PORTS, PASSWORD, USER, Mgmt, connect, consume_n, params, publish, unique, wait_for

UPSTREAM_URI = f"amqp://{USER}:{PASSWORD}@rmq1:5672"                  # 단일 노드와 클러스터는 같은 docker 네트워크(rabbitmq_default) 라 컨테이너 호스트명으로 닿는다
KAFKA = "127.0.0.1:19092"


@pytest.fixture(scope="module")
def cmgmt(cluster):
    return Mgmt(port=CLUSTER_MGMT_PORTS[0])


@pytest.fixture(scope="module")
def cch(cluster):
    c = connect(port=CLUSTER_PORTS[0])
    yield c.channel()
    c.close()


@pytest.fixture(scope="module")
def fed_cleanup(mgmt, cmgmt):
    names = {"policies": [], "upstreams": [], "shovels": [], "up_queues": [], "up_exchanges": []}
    yield names
    for n in names["shovels"]:
        mgmt.delete(f"parameters/shovel/%2F/{n}", ok=False)
    for n in names["policies"]:
        mgmt.delete(f"policies/%2F/{n}", ok=False)
    for n in names["upstreams"]:
        mgmt.delete(f"parameters/federation-upstream/%2F/{n}", ok=False)
    for n in names["up_queues"]:
        cmgmt.delete(f"queues/%2F/{n}", ok=False)
    for n in names["up_exchanges"]:
        cmgmt.delete(f"exchanges/%2F/{n}", ok=False)


def shovel_state(mgmt, name):
    return next((s for s in mgmt.get("shovels") if s["name"] == name), None)


def test_dynamic_shovel_same_broker_keeps_running(mgmt, ch, declare_queue, fed_cleanup):
    # 동적 shovel = runtime parameter (component shovel). src 큐에서 꺼내 dest 로 다시 publish 한다 (ack-mode on-confirm: dest 가 confirm 하면 src 에 ack)
    src, dst = declare_queue("sh-src"), declare_queue("sh-dst")
    name = unique("shovel"); fed_cleanup["shovels"].append(name)
    r = mgmt.put(f"parameters/shovel/%2F/{name}", {"value": {
        "src-protocol": "amqp091", "src-uri": "amqp://", "src-queue": src,                 # "amqp://" = 같은 노드, 같은 vhost
        "dest-protocol": "amqp091", "dest-uri": "amqp://", "dest-queue": dst, "ack-mode": "on-confirm"}})
    assert r.status_code == 201
    st = wait_for(lambda: (lambda s: s if s and s["state"] == "running" else None)(shovel_state(mgmt, name)), timeout=20, what="shovel running")
    assert st["type"] == "dynamic" and st["src_queue"] == src and st["dest_queue"] == dst
    for i in range(3):
        publish(ch, src, f"m{i}")
    assert [b for _, _, b in consume_n(ch, dst, 3)] == [b"m0", b"m1", b"m2"]
    wait_for(lambda: mgmt.queue(src).get("messages") == 0, what="src 비움")
    assert mgmt.get(f"parameters/shovel/%2F/{name}")["value"]["src-queue"] == src
    mgmt.delete(f"parameters/shovel/%2F/{name}")
    wait_for(lambda: shovel_state(mgmt, name) is None, what="shovel 제거")
    publish(ch, src, "after")                                                                  # 지우면 더 옮기지 않는다
    time.sleep(1)
    assert ch.queue_declare(queue=src, durable=True, passive=True).method.message_count == 1


def test_dynamic_shovel_to_cluster_with_forward_headers_and_delete_after(mgmt, cmgmt, ch, cch, declare_queue, fed_cleanup):
    # 다른 클러스터로: dest-uri 에 원격 주소, dest-queue-args 로 dest 큐를 quorum 으로 선언, src-delete-after=queue-length 면 시작 시점 길이만큼 옮기고 스스로 사라진다
    src = declare_queue("sh-src2"); dst = unique("sh-dst2"); fed_cleanup["up_queues"].append(dst)
    for i in range(3):
        publish(ch, src, f"m{i}", delivery_mode=2)
    name = unique("shovel2"); fed_cleanup["shovels"].append(name)
    mgmt.put(f"parameters/shovel/%2F/{name}", {"value": {
        "src-protocol": "amqp091", "src-uri": "amqp://", "src-queue": src, "src-delete-after": "queue-length",
        "dest-protocol": "amqp091", "dest-uri": UPSTREAM_URI, "dest-queue": dst, "dest-queue-args": {"x-queue-type": "quorum"},
        "ack-mode": "on-confirm", "dest-add-forward-headers": True, "dest-add-timestamp-header": True}})
    wait_for(lambda: cmgmt.get(f"queues/%2F/{dst}", ok=False).status_code == 200 and cmgmt.get(f"queues/%2F/{dst}").get("messages") == 3, timeout=30, what="클러스터 dst 3건")
    assert cmgmt.get(f"queues/%2F/{dst}")["type"] == "quorum"
    wait_for(lambda: shovel_state(mgmt, name) is None and mgmt.get(f"parameters/shovel/%2F/{name}", ok=False).status_code == 404, timeout=20, what="shovel 자동 삭제")
    got = consume_n(cch, dst, 3)
    assert [b for _, _, b in got] == [b"m0", b"m1", b"m2"] and got[0][1].delivery_mode == 2
    fwd = got[0][1].headers["x-shovelled"][0]
    assert fwd["shovel-type"] == "dynamic" and fwd["shovel-name"] == name and fwd["src-queue"] == src and fwd["dest-uri"] == "amqp://rmq1:5672"   # 자격 증명은 가려진다
    assert abs(got[0][1].headers["x-shovelled-timestamp"] - time.time()) < 120
    publish(ch, src, "later")                                                                  # 이미 끝난 shovel 은 더 옮기지 않는다
    time.sleep(1)
    assert ch.queue_declare(queue=src, durable=True, passive=True).method.message_count == 1   # (관리 API 의 messages 통계는 늦게 갱신된다)


def test_exchange_federation_from_cluster(mgmt, cmgmt, ch, cch, declare_queue, fed_cleanup):
    # upstream(클러스터) 의 exchange 를 downstream(단일 노드) 의 같은 이름 exchange 로 federate. 정책이 exchange 에 붙으면 downstream 이 upstream 에 연결해
    # upstream 에 "federation: <ex> -> <node>" 큐와 downstream 바인딩을 그대로 복제한 바인딩을 만든다 (downstream 이 관심 있는 키만 받는다)
    up = unique("up"); fed_cleanup["upstreams"].append(up)
    assert mgmt.put(f"parameters/federation-upstream/%2F/{up}", {"value": {"uri": UPSTREAM_URI, "expires": 60000, "max-hops": 1}}).status_code == 201
    ex = unique("fed-ex"); fed_cleanup["up_exchanges"].append(ex)
    pol = unique("fedpol"); fed_cleanup["policies"].append(pol)
    mgmt.put(f"policies/%2F/{pol}", {"pattern": f"^{ex}$", "definition": {"federation-upstream": up}, "apply-to": "exchanges"})
    ch.exchange_declare(exchange=ex, exchange_type="topic", durable=True)
    cch.exchange_declare(exchange=ex, exchange_type="topic", durable=True)
    link = wait_for(lambda: next((l for l in mgmt.get("federation-links") if l["exchange"] == ex and l["status"] == "running"), None), timeout=30, what="federation link")
    assert link["type"] == "exchange" and link["upstream"] == up and link["upstream_exchange"] == ex and link["uri"] == "amqp://rmq1:5672"
    dq = declare_queue("fed-dq")
    ch.queue_bind(dq, ex, "a.#")
    ups = wait_for(lambda: [(b["routing_key"], b["destination_type"]) for b in cmgmt.get(f"exchanges/%2F/{ex}/bindings/source")] or None, timeout=20, what="upstream 바인딩 복제")
    assert ups == [("a.#", "exchange")]                                                        # upstream 에선 내부 federation exchange 로 간다
    fq = [q for q in cmgmt.get("queues") if q["name"] == f"federation: {ex} -> rabbit@learn-rabbitmq"]
    assert fq and fq[0]["arguments"]["x-internal-purpose"] == "federation" and fq[0]["arguments"]["x-expires"] == 60000
    publish(cch, "a.1", "from-upstream", exchange=ex, headers={"h": "v"})
    publish(cch, "b.1", "not-bound-downstream", exchange=ex)
    m, p, body = consume_n(ch, dq, 1)[0]
    assert body == b"from-upstream" and p.headers["h"] == "v"
    rf = p.headers["x-received-from"][0]
    assert rf["exchange"] == ex and rf["uri"] == "amqp://rmq1:5672" and rf["vhost"] == "/" and "cluster-name" in rf
    time.sleep(1)
    assert ch.queue_declare(queue=dq, durable=True, passive=True).method.message_count == 0  # b.1 은 안 넘어온다
    mgmt.delete(f"policies/%2F/{pol}")
    wait_for(lambda: all(l["exchange"] != ex for l in mgmt.get("federation-links")), timeout=20, what="link 제거")


def test_queue_federation_moves_messages_on_demand(mgmt, cmgmt, ch, cch, declare_queue, fed_cleanup):
    # queue federation: downstream 큐에 consumer(수요) 가 있을 때만 upstream 의 같은 이름 큐에서 메시지를 끌어온다 (복제가 아니라 이동)
    up = unique("upq"); fed_cleanup["upstreams"].append(up)
    mgmt.put(f"parameters/federation-upstream/%2F/{up}", {"value": {"uri": UPSTREAM_URI}})
    qf = unique("fed-q"); fed_cleanup["up_queues"].append(qf)
    pol = unique("fedqpol"); fed_cleanup["policies"].append(pol)
    mgmt.put(f"policies/%2F/{pol}", {"pattern": f"^{qf}$", "definition": {"federation-upstream": up}, "apply-to": "queues"})
    cch.queue_declare(queue=qf, durable=True)
    ch.queue_declare(queue=qf, durable=True)
    wait_for(lambda: any(l.get("queue") == qf and l["status"] == "running" for l in mgmt.get("federation-links")), timeout=30, what="queue link")
    for i in range(3):
        publish(cch, qf, f"u{i}")
    time.sleep(3)
    assert cmgmt.get(f"queues/%2F/{qf}")["messages"] == 3                                      # consumer 가 없으면 upstream 에 그대로
    assert ch.queue_declare(queue=qf, durable=True, passive=True).method.message_count == 0
    got = consume_n(ch, qf, 3, timeout=20)
    assert [b for _, _, b in got] == [b"u0", b"u1", b"u2"]
    rf = got[0][1].headers
    assert rf["x-original-routing-key"] == qf and rf["x-received-from"][0]["queue"] == qf and rf["x-received-from"][0]["visit-count"] == 1
    wait_for(lambda: cmgmt.get(f"queues/%2F/{qf}")["messages"] == 0, timeout=20, what="upstream 비움")
    mgmt.delete(f"policies/%2F/{pol}")
    ch.queue_delete(queue=qf)


def kafka_up():
    try:
        with socket.create_connection(("127.0.0.1", 19092), timeout=1):
            return True
    except OSError:
        return False


@pytest.fixture(scope="module")
def kafka_topic():
    if not kafka_up():
        pytest.skip("kafka 주제의 브로커(127.0.0.1:19092) 가 없음")
    from confluent_kafka.admin import AdminClient, NewTopic
    admin = AdminClient({"bootstrap.servers": KAFKA})
    t = f"learn-rmq-cmp-{uuid.uuid4().hex[:8]}"
    admin.create_topics([NewTopic(t, num_partitions=1, replication_factor=1)])[t].result(timeout=10)
    yield t
    admin.delete_topics([t])[t].result(timeout=10)


def kafka_consume(topic, group, n, timeout=20, commit=True):
    from confluent_kafka import Consumer
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": group, "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    out, t0 = [], time.monotonic()
    while len(out) < n and time.monotonic() - t0 < timeout:
        m = c.poll(1)
        if m is not None and not m.error():
            out.append((m.offset(), m.value()))
    if commit and out:
        c.commit(asynchronous=False)
    c.close()
    return out


def test_kafka_log_vs_rabbitmq_queue_consumption(kafka_topic, ch, declare_queue):
    from confluent_kafka import Producer
    p = Producer({"bootstrap.servers": KAFKA})
    for i in range(3):
        p.produce(kafka_topic, value=f"m{i}".encode())
    assert p.flush(10) == 0
    # Kafka: 토픽은 로그. 서로 다른 consumer group 은 각자 전부 읽고, 읽어도 메시지는 남는다. 위치(offset) 는 group 별 commit
    g1, g2 = unique("g1"), unique("g2")
    assert [v for _, v in kafka_consume(kafka_topic, g1, 3)] == [b"m0", b"m1", b"m2"]
    assert [v for _, v in kafka_consume(kafka_topic, g2, 3)] == [b"m0", b"m1", b"m2"]
    assert kafka_consume(kafka_topic, g1, 1, timeout=3) == []                                  # commit 한 뒤라 같은 group 은 더 없음
    assert [o for o, _ in kafka_consume(kafka_topic, unique("g3"), 3)] == [0, 1, 2]              # 새 group 은 처음부터 (auto.offset.reset=earliest)
    # RabbitMQ classic/quorum 큐: 한 큐를 여러 consumer 가 나눠 받고(competing consumers), ack 하면 사라진다. "두 그룹이 각자 전부" 는 fanout 으로 큐를 2개 두는 모델
    q = declare_queue("cmp-q")
    for i in range(3):
        publish(ch, q, f"m{i}")
    c2 = connect(); ch2 = c2.channel(); ch.basic_qos(prefetch_count=1); ch2.basic_qos(prefetch_count=1)
    got1 = consume_n(ch, q, 1)
    got2 = consume_n(ch2, q, 2)
    assert sorted(b for _, _, b in got1 + got2) == [b"m0", b"m1", b"m2"]
    assert ch.queue_declare(queue=q, durable=True, passive=True).method.message_count == 0
    assert ch.basic_get(q, auto_ack=True) == (None, None, None)
    c2.close()
    # RabbitMQ stream: Kafka 처럼 로그라 다시 읽을 수 있다 (08장). 같은 데이터로 확인
    s = declare_queue("cmp-s", arguments={"x-queue-type": "stream"})
    for i in range(3):
        publish(ch, s, f"m{i}")
    ch.basic_qos(prefetch_count=10)
    assert [b for _, _, b in consume_n(ch, s, 3, auto_ack=False, arguments={"x-stream-offset": "first"})] == [b"m0", b"m1", b"m2"]
    assert [b for _, _, b in consume_n(ch, s, 2, auto_ack=False, arguments={"x-stream-offset": 1})] == [b"m1", b"m2"]


def test_kafka_offset_commit_vs_rabbitmq_per_message_ack(kafka_topic, ch, declare_queue):
    # Kafka 의 "확인" 은 offset 하나(그 앞은 전부 처리됨). 중간 하나만 다시 받을 방법이 없다 → 재시도는 앱이 (DLQ 토픽 등)
    from confluent_kafka import Consumer, Producer, TopicPartition
    p = Producer({"bootstrap.servers": KAFKA})
    for i in range(3, 6):
        p.produce(kafka_topic, value=f"m{i}".encode())
    p.flush(10)
    g = unique("g-commit")
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": g, "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([kafka_topic])
    msgs = []
    while len(msgs) < 6:
        m = c.poll(5)
        if m is not None and not m.error():
            msgs.append(m)
    c.commit(offsets=[TopicPartition(kafka_topic, 0, 2)], asynchronous=False)                # "offset 2 부터 다시" 만 표현 가능
    c.close()
    assert [o for o, _ in kafka_consume(kafka_topic, g, 4)] == [2, 3, 4, 5]                   # 0,1 은 처리됨으로 간주, 2 이후 전부 재수신
    # RabbitMQ: 메시지마다 ack/nack. 가운데 하나만 requeue 하면 그것만 다시 온다
    q = declare_queue("cmp-ack")
    for i in range(3):
        publish(ch, q, f"m{i}")
    got = consume_n(ch, q, 3, auto_ack=False)
    ch.basic_ack(got[0][0].delivery_tag); ch.basic_nack(got[1][0].delivery_tag, requeue=True); ch.basic_ack(got[2][0].delivery_tag)
    again = consume_n(ch, q, 1)
    assert again[0][2] == b"m1" and again[0][0].redelivered is True
    assert ch.queue_declare(queue=q, durable=True, passive=True).method.message_count == 0
