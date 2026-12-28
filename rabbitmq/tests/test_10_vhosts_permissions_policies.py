"""notes/10-vhosts-permissions-policies.md 의 증거: vhost 격리, 사용자/태그, configure/write/read 권한, topic 권한, policy 와 인자 충돌, operator policy, definitions."""
import json
import threading
import time

import pika
import pytest
import requests

from conftest import Mgmt, connect, consume_n, drain, publish, rabbitmqctl, unique, wait_for


@pytest.fixture(scope="module")
def vhost(mgmt):
    name = unique("vh")
    mgmt.put(f"vhosts/{name}")
    mgmt.put(f"permissions/{name}/learn", {"configure": ".*", "write": ".*", "read": ".*"})
    yield name
    mgmt.delete(f"vhosts/{name}")


@pytest.fixture(scope="module")
def user(mgmt):
    name = unique("user")
    mgmt.put(f"users/{name}", {"password": "pw", "tags": ""})
    yield name
    mgmt.delete(f"users/{name}", ok=False)


def test_vhost_isolation(vhost, mgmt):
    q = unique("same")
    for vh in ("/", vhost):
        c = connect(vhost=vh); ch = c.channel()
        ch.queue_declare(queue=q, durable=True)
        publish(ch, q, vh)
        c.close()
    assert mgmt.get(f"queues/%2F/{q}")["vhost"] == "/" and mgmt.get(f"queues/{vhost}/{q}")["vhost"] == vhost
    assert drain(connect(vhost=vhost).channel(), q) == [vhost.encode()]      # 같은 이름이지만 다른 큐
    # exchange 는 vhost 마다 따로 (amq.* 도 vhost 마다 생긴다)
    assert {e["name"] for e in mgmt.get(f"exchanges/{vhost}")} >= {"amq.direct", "amq.topic"}
    connect().channel().queue_delete(queue=q)
    connect(vhost=vhost).channel().queue_delete(queue=q)


def test_user_without_permission_cannot_open_vhost(vhost, user):
    with pytest.raises(pika.exceptions.ProbableAccessDeniedError) as e:
        connect(vhost=vhost, user=user, password="pw")
    assert "530" in str(e.value) and "NOT_ALLOWED" in str(e.value)
    with pytest.raises(pika.exceptions.ProbableAuthenticationError):
        connect(vhost=vhost, user=user, password="wrong")


def test_configure_write_read_regex(vhost, user, mgmt, declare_exchange):
    # configure: 선언/삭제 대상 이름, write: publish 하는 exchange (bind 의 큐), read: consume 하는 큐 (bind 의 exchange)
    mgmt.put(f"permissions/{vhost}/{user}", {"configure": "^learn-mine-.*", "write": "^(amq\\.default|learn-mine-.*)$", "read": "^learn-mine-.*"})
    c = connect(vhost=vhost, user=user, password="pw")
    ch = c.channel()
    mine = "learn-mine-" + unique("q")[-8:]
    ch.queue_declare(queue=mine, durable=True)
    ch = c.channel()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.queue_declare(queue="learn-other-q", durable=True)
    assert e.value.reply_code == 403 and "configure access" in e.value.reply_text
    # write: default exchange("") 는 권한 검사에서 amq.default 라는 이름으로 본다
    ch = c.channel()
    publish(ch, mine, "ok")
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.basic_publish(exchange="amq.fanout", routing_key="", body=b"no")
        ch.queue_declare(queue=mine, durable=True, passive=True)
    assert e.value.reply_code == 403 and "write access" in e.value.reply_text
    # read: 큐 이름
    admin = connect(vhost=vhost).channel()
    other = unique("other"); admin.queue_declare(queue=other, durable=True)
    ch = c.channel()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.basic_get(other)
    assert e.value.reply_code == 403 and "read access" in e.value.reply_text
    assert drain(c.channel(), mine) == [b"ok"]
    # bind 는 write(큐) + read(exchange)
    ch = c.channel()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.queue_bind(mine, "amq.direct", "k")
    assert e.value.reply_code == 403 and "read access to exchange 'amq.direct'" in e.value.reply_text
    c.close()
    admin.queue_delete(queue=other); admin.queue_delete(queue=mine)


def test_topic_permissions(vhost, user, mgmt):
    mgmt.put(f"permissions/{vhost}/{user}", {"configure": ".*", "write": ".*", "read": ".*"})
    mgmt.put(f"topic-permissions/{vhost}/{user}", {"exchange": "amq.topic", "write": "^orders\\..*", "read": "^orders\\..*"})
    c = connect(vhost=vhost, user=user, password="pw")
    ch = c.channel()
    q = ch.queue_declare(queue="", exclusive=True).method.queue
    ch.queue_bind(q, "amq.topic", "orders.#")
    ch = c.channel()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.queue_bind(q, "amq.topic", "payments.#")
    assert e.value.reply_code == 403 and "read access" in e.value.reply_text
    ch = c.channel()
    publish(ch, "orders.created", "ok", exchange="amq.topic")
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        publish(ch, "payments.created", "no", exchange="amq.topic")
        ch.queue_declare(queue=q, passive=True)
    assert e.value.reply_code == 403 and "write access to topic 'payments.created'" in e.value.reply_text
    assert drain(c.channel(), q) == [b"ok"]
    c.close()
    mgmt.delete(f"topic-permissions/{vhost}/{user}/amq.topic")


def test_policy_vs_queue_argument(vhost, mgmt):
    pol = unique("pol")
    mgmt.put(f"policies/{vhost}/{pol}", {"pattern": "^learn-pol-", "apply-to": "queues", "priority": 1,
                                         "definition": {"message-ttl": 300, "max-length": 2, "dead-letter-exchange": "amq.fanout"}})
    c = connect(vhost=vhost); ch = c.channel()
    plain = "learn-pol-plain-" + unique()[-8:]
    ch.queue_declare(queue=plain, durable=True)
    info = wait_for(lambda: (lambda i: i if i.get("policy") == pol else None)(mgmt.get(f"queues/{vhost}/{plain}")), what="정책 적용")
    assert info["effective_policy_definition"] == {"message-ttl": 300, "max-length": 2, "dead-letter-exchange": "amq.fanout"}
    for i in range(4):
        publish(ch, plain, str(i))
    time.sleep(0.2)
    assert ch.queue_declare(queue=plain, durable=True, passive=True).method.message_count == 2     # max-length 2
    wait_for(lambda: ch.queue_declare(queue=plain, durable=True, passive=True).method.message_count == 0, what="TTL")
    # 큐 인자와 충돌: TTL/max-length 는 작은 쪽, dead-letter-exchange 는 큐 인자가 우선
    argq = "learn-pol-arg-" + unique()[-8:]
    ch.queue_declare(queue=argq, durable=True, arguments={"x-message-ttl": 60000, "x-max-length": 1, "x-dead-letter-exchange": "amq.direct"})
    wait_for(lambda: mgmt.get(f"queues/{vhost}/{argq}").get("policy") == pol, what="정책 적용")
    publish(ch, argq, "a"); publish(ch, argq, "b")
    time.sleep(0.2)
    assert ch.queue_declare(queue=argq, durable=True, passive=True).method.message_count == 1      # min(1, 2)
    wait_for(lambda: ch.queue_declare(queue=argq, durable=True, passive=True).method.message_count == 0, timeout=5, what="min(300, 60000) TTL")
    dead = ch.queue_declare(queue="", exclusive=True).method.queue
    ch.queue_bind(dead, "amq.direct", argq)                                                       # 인자 DLX(amq.direct, key=큐 이름) 로 와야 한다
    publish(ch, argq, "c")
    wait_for(lambda: ch.queue_declare(queue=dead, passive=True).method.message_count == 1, timeout=5, what="DLX 는 인자 쪽")
    # 정책 바꾸면 기존 큐에 즉시 반영, 지우면 풀린다
    mgmt.put(f"policies/{vhost}/{pol}", {"pattern": "^learn-pol-", "apply-to": "queues", "definition": {"max-length": 5}})
    wait_for(lambda: mgmt.get(f"queues/{vhost}/{plain}")["effective_policy_definition"] == {"max-length": 5}, what="정책 갱신")
    mgmt.delete(f"policies/{vhost}/{pol}")
    wait_for(lambda: mgmt.get(f"queues/{vhost}/{plain}").get("policy") is None, what="정책 해제")
    c.close()


def test_policy_priority_and_operator_policy(vhost, mgmt):
    low, high, op = unique("low"), unique("high"), unique("op")
    mgmt.put(f"policies/{vhost}/{low}", {"pattern": ".*", "apply-to": "queues", "priority": 0, "definition": {"max-length": 10}})
    mgmt.put(f"policies/{vhost}/{high}", {"pattern": "^learn-prio-", "apply-to": "queues", "priority": 5, "definition": {"max-length": 3}})
    c = connect(vhost=vhost); ch = c.channel()
    q = "learn-prio-" + unique()[-8:]
    ch.queue_declare(queue=q, durable=True)
    info = wait_for(lambda: (lambda i: i if i.get("policy") == high else None)(mgmt.get(f"queues/{vhost}/{q}")), what="높은 정책")
    assert info["effective_policy_definition"] == {"max-length": 3}                               # 하나만 적용된다 (병합 아님)
    # operator policy: 사용자 정책보다 우선하고 둘 다 있으면 더 제한적인 쪽
    mgmt.put(f"operator-policies/{vhost}/{op}", {"pattern": ".*", "apply-to": "queues", "definition": {"max-length": 2, "message-ttl": 100000}})
    info = wait_for(lambda: (lambda i: i if i.get("operator_policy") == op else None)(mgmt.get(f"queues/{vhost}/{q}")), what="operator 정책")
    assert info["effective_policy_definition"] == {"max-length": 2, "message-ttl": 100000}
    for i in range(5):
        publish(ch, q, str(i))
    time.sleep(0.2)
    assert ch.queue_declare(queue=q, durable=True, passive=True).method.message_count == 2
    for p in (low, high):
        mgmt.delete(f"policies/{vhost}/{p}")
    mgmt.delete(f"operator-policies/{vhost}/{op}")
    c.close()


def test_user_tags_and_management_api_scope(mgmt, user, vhost):
    m = Mgmt(user=user, password="pw")
    assert m.get("overview", ok=False).status_code == 401                                          # 태그 없으면 관리 API 금지
    mgmt.put(f"users/{user}", {"password": "pw", "tags": "management"})
    ov = m.get("overview")
    assert "rabbitmq_version" in ov and "listeners" not in ov                                     # management 태그는 요약만 (노드 정보 없음)
    users = m.get("users", ok=False)
    assert users.status_code == 401                                                               # 사용자 목록은 administrator 만
    assert m.get("vhosts/%2F", ok=False).status_code != 200                                      # 권한 없는 vhost 는 안 보인다
    mgmt.put(f"permissions/{vhost}/{user}", {"configure": ".*", "write": ".*", "read": ".*"})
    assert m.get(f"queues/{vhost}", ok=False).status_code == 200                                  # 권한 있는 vhost 의 큐는 본다
    assert m.get("nodes", ok=False).status_code == 401
    mgmt.put(f"users/{user}", {"password": "pw", "tags": "monitoring"})
    assert m.get("nodes")[0]["name"] == "rabbit@learn-rabbitmq"                                   # monitoring 은 노드 통계까지


def test_deleting_user_closes_its_connections(mgmt, user, vhost):
    mgmt.put(f"permissions/{vhost}/{user}", {"configure": ".*", "write": ".*", "read": ".*"})
    c = connect(vhost=vhost, user=user, password="pw")
    closed = threading.Event()
    c._connection.add_on_close_callback(lambda conn, reason: closed.set())
    wait_for(lambda: any(x["user"] == user for x in mgmt.get("connections")), what="연결 표시")
    # 비밀번호 변경은 기존 연결을 끊지 않는다
    mgmt.put(f"users/{user}", {"password": "pw2", "tags": ""})
    time.sleep(0.5)
    assert c.is_open
    mgmt.delete(f"users/{user}")
    assert closed.wait(10)
    assert c.is_closed


def test_definitions_export_import(mgmt, vhost):
    c = connect(vhost=vhost); ch = c.channel()
    x, q = unique("def-x"), unique("def-q")
    ch.exchange_declare(exchange=x, exchange_type="topic", durable=True)
    ch.queue_declare(queue=q, durable=True, arguments={"x-queue-type": "quorum"})
    ch.queue_bind(q, x, "a.#")
    defs = mgmt.get(f"definitions/{vhost}")
    assert {e["name"] for e in defs["exchanges"]} == {x}                                         # amq.* 는 포함 안 됨
    assert (q, {"x-queue-type": "quorum"}) in [(d["name"], d["arguments"]) for d in defs["queues"]]
    assert [(b["source"], b["destination"], b["routing_key"]) for b in defs["bindings"] if b["source"] == x] == [(x, q, "a.#")]
    # 다른 vhost 에 import (additive). 메시지는 포함되지 않는다
    vh2 = unique("vh2")
    mgmt.put(f"vhosts/{vh2}")
    try:
        mgmt.post(f"definitions/{vh2}", defs)
        assert mgmt.get(f"queues/{vh2}/{q}")["type"] == "quorum"
        assert [b["routing_key"] for b in mgmt.get(f"queues/{vh2}/{q}/bindings") if b["source"] == x] == ["a.#"]
        # 전체 export 에는 users/permissions/policies/vhosts 도 들어간다
        full = mgmt.get("definitions")
        assert {"users", "vhosts", "permissions", "policies", "queues", "exchanges", "bindings"} <= set(full)
        assert all("password_hash" in u for u in full["users"])
    finally:
        mgmt.delete(f"vhosts/{vh2}")
    c.close()
