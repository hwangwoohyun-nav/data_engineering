"""notes/06-quorum-queues.md 의 증거: quorum 큐 선언 제약, 영속성, delivery limit/x-delivery-count, poison message → DLX, Raft 상태, vhost 기본 큐 종류."""
import json
import threading
import time

import pika
import pytest

from conftest import CONTAINER, Mgmt, connect, consume_n, docker, drain, publish, unique, wait_for

QQ = {"x-queue-type": "quorum"}


def test_quorum_queue_declaration_rules(conn, declare_queue, mgmt):
    q = declare_queue("qq", arguments=QQ)
    info = mgmt.queue(q)
    assert info["type"] == "quorum" and info["durable"] is True
    assert info["leader"] == "rabbit@learn-rabbitmq" and info["members"] == ["rabbit@learn-rabbitmq"]
    # durable=False 는 큐 종류를 보기 전에 transient 검사에 걸려 연결이 닫힌다 (541, 00장)
    c = connect()
    with pytest.raises(pika.exceptions.ConnectionClosedByBroker) as e:
        c.channel().queue_declare(queue=unique("bad-qq"), durable=False, arguments=QQ)
    assert e.value.reply_code == 541
    for kw, msg in (({"exclusive": True}, "exclusive"), ({"auto_delete": True}, "auto-delete")):
        ch = conn.channel()
        with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
            ch.queue_declare(queue=unique("bad-qq"), durable=True, arguments=QQ, **kw)
        assert e.value.reply_code == 406 and msg in e.value.reply_text, e.value.reply_text


def ready(ch, q, n=1):
    """quorum 큐는 Raft 커밋 뒤에야 메시지가 보이므로 publish 직후 basic_get 이 비어 있을 수 있다."""
    return wait_for(lambda: ch.queue_declare(queue=q, durable=True, passive=True).method.message_count >= n, what=f"{q} 에 {n}건")


def requeue_loop(ch, q, how, rounds):
    """메시지를 받고 how("nack"/"reject"/"close") 로 되돌리기를 반복. (redelivered, x-delivery-count, x-acquired-count) 목록."""
    seen = []
    conn = ch._wrapper
    for _ in range(rounds):
        m = None
        deadline = time.monotonic() + 2
        while m is None and time.monotonic() < deadline:          # 되돌린 메시지가 다시 보일 때까지(Raft) 잠깐 폴링
            m, p, body = ch.basic_get(q, auto_ack=False)
            if m is None:
                time.sleep(0.1)
        if m is None:
            break                                                 # 한도를 넘어 사라졌다
        h = p.headers or {}
        seen.append((m.redelivered, h.get("x-delivery-count"), h.get("x-acquired-count")))
        if how == "nack":
            ch.basic_nack(m.delivery_tag, requeue=True)
        elif how == "reject":
            ch.basic_reject(m.delivery_tag, requeue=True)
        else:
            ch.close()
            ch = conn.channel()
            ch.basic_qos(prefetch_count=1)
    return seen, ch


def test_nack_requeue_counts_acquired_not_delivery(conn, declare_queue):
    # 4.3+: basic.nack(requeue) 는 "명시적 반납" 이라 x-acquired-count 만 올리고 delivery-limit 에 안 잡힌다 (무한 반납 가능)
    q = declare_queue("qq-nack", arguments=QQ | {"x-delivery-limit": 2})
    ch = conn.channel(); ch.basic_qos(prefetch_count=1)
    publish(ch, q, "m")
    seen, ch = requeue_loop(ch, q, "nack", 6)
    assert seen == [(False, None, None)] + [(True, None, i) for i in range(1, 6)]


def test_reject_and_connection_loss_count_as_failed_delivery(conn, declare_queue):
    for how in ("reject", "close"):
        q = declare_queue(f"qq-{how}", arguments=QQ | {"x-delivery-limit": 2})
        ch = conn.channel(); ch.basic_qos(prefetch_count=1)
        publish(ch, q, "m")
        seen, ch = requeue_loop(ch, q, how, 6)
        # 첫 전달 + 재전달 2번(limit) 까지 오고, 한도를 넘으면 사라진다. 헤더는 재전달부터 1, 2
        assert seen == [(False, None, None), (True, 1, 1), (True, 2, 2)], how


def test_default_delivery_limit_is_20(conn, declare_queue, mgmt):
    q = declare_queue("qq-default-limit", arguments=QQ)
    assert mgmt.queue(q)["arguments"] == QQ                       # 기본값은 arguments 에 안 보인다
    ch = conn.channel(); ch.basic_qos(prefetch_count=1)
    publish(ch, q, "m")
    seen, ch = requeue_loop(ch, q, "reject", 30)
    assert len(seen) == 21 and seen[-1][1] == 20                  # 20번 재전달 뒤 드롭
    # -1 이면 무제한
    q2 = declare_queue("qq-unlimited", arguments=QQ | {"x-delivery-limit": -1})
    publish(ch, q2, "m")
    seen, ch = requeue_loop(ch, q2, "reject", 25)
    assert len(seen) == 25


def test_delivery_limit_dead_letters_with_x_death(conn, declare_queue, declare_exchange):
    dlx = declare_exchange("qq-dlx", "fanout")
    dead = declare_queue("qq-dead", arguments=QQ)
    ch = conn.channel(); ch.basic_qos(prefetch_count=1)
    ch.queue_bind(dead, dlx)
    q = declare_queue("qq-limit", arguments=QQ | {"x-delivery-limit": 2, "x-dead-letter-exchange": dlx})
    publish(ch, q, "poison")
    seen, ch = requeue_loop(ch, q, "reject", 6)
    assert len(seen) == 3
    ready(ch, dead)
    m, p, body = ch.basic_get(dead, auto_ack=True)
    assert body == b"poison"
    death = p.headers["x-death"][0]
    assert (death["reason"], death["queue"], death["count"], death["exchange"]) == ("delivery_limit", q, 1, "")
    # DLX 로 간 메시지의 카운트는 한도를 넘긴 그 실패까지 센 값(limit+1)
    assert p.headers["x-delivery-count"] == 3 and p.headers["x-acquired-count"] == 3
    assert p.headers["x-first-death-reason"] == "delivery_limit" and p.headers["x-first-death-queue"] == q


def test_quorum_status_cli(declare_queue):
    q = declare_queue("qq-status", arguments=QQ)
    out = docker("exec", CONTAINER, "rabbitmq-queues", "quorum_status", q, "--formatter", "json")
    rows = json.loads(out)
    assert len(rows) == 1 and rows[0]["Node Name"] == "rabbit@learn-rabbitmq" and rows[0]["Raft State"] == "leader"
    assert rows[0]["Membership"] == "voter"
    # 단일 노드라 quorum critical 검사는 "노드를 내리면 quorum 을 잃는 큐" 를 찾는다
    out = docker("exec", CONTAINER, "rabbitmq-queues", "check_if_node_is_quorum_critical", check=False)
    assert "Node is not quorum critical" in out or "quorum" in out.lower()


def test_vhost_default_queue_type(mgmt):
    vhost = unique("vh-qq")
    mgmt.put(f"vhosts/{vhost}", {"default_queue_type": "quorum"})
    try:
        mgmt.put(f"permissions/{vhost}/learn", {"configure": ".*", "write": ".*", "read": ".*"})
        c = connect(vhost=vhost); ch = c.channel()
        q = unique("implicit")
        ch.queue_declare(queue=q, durable=True)                              # 인자 없이
        info = mgmt.get(f"queues/{vhost}/{q}")
        assert info["type"] == "quorum" and info["arguments"] == {"x-queue-type": "quorum"}
        # 명시하면 그게 이긴다
        q2 = unique("explicit")
        ch.queue_declare(queue=q2, durable=True, arguments={"x-queue-type": "classic"})
        assert mgmt.get(f"queues/{vhost}/{q2}")["type"] == "classic"
        # 비durable 큐를 인자 없이 선언하면 transient 검사(541) 가 먼저다
        with pytest.raises(pika.exceptions.ConnectionClosedByBroker) as e:
            c.channel().queue_declare(queue=unique("nondurable"))
        assert e.value.reply_code == 541
    finally:
        mgmt.delete(f"vhosts/{vhost}")


def test_quorum_queue_purge_and_delete_counts(ch, declare_queue):
    q = declare_queue("qq-purge", arguments=QQ)
    for i in range(4):
        publish(ch, q, str(i))
    ready(ch, q, 4)
    ch.basic_qos(prefetch_count=1)
    got = consume_n(ch, q, 1, auto_ack=False)                                 # 1개 unacked
    assert ch.queue_purge(queue=q).method.message_count == 3                  # unacked 는 purge 에서 제외
    ch.basic_nack(got[0][0].delivery_tag, requeue=True)
    assert ch.queue_delete(queue=q).method.message_count == 1


# ---- 브로커 재시작: 모듈의 마지막 테스트 (모듈 연결을 끊는다) ----
def test_quorum_messages_are_always_persistent(broker, mgmt):
    q = unique("qq-persist")
    ch = connect().channel()
    ch.queue_declare(queue=q, durable=True, arguments=QQ)
    publish(ch, q, "mode1", delivery_mode=1)
    publish(ch, q, "mode2", delivery_mode=2)
    publish(ch, q, "none")
    ready(ch, q, 3)
    docker("restart", CONTAINER)

    def alive():
        try:
            connect(timeout=3).close()
            return Mgmt().get("overview", ok=False).status_code == 200
        except Exception:  # noqa: BLE001
            return False
    wait_for(alive, timeout=120, interval=1, what="브로커 재기동")
    ch = connect().channel()
    got = [ch.basic_get(q, auto_ack=True) for _ in range(3)]
    assert [b for _, _, b in got] == [b"mode1", b"mode2", b"none"]          # 전부 남는다 (classic 이면 mode2 만)
    assert [p.delivery_mode for _, p, _ in got] == [1, 2, None]              # 플래그는 그대로 돌려준다
    ch.queue_delete(queue=q)
