"""notes/00-setup.md 의 증거: 브로커 버전/플러그인/리스너, pika 연결, publish → get 왕복, 관리 API, rabbitmqctl."""
import pika
import pytest

from conftest import HOST, PORT, Mgmt, connect, diagnostics, drain, publish, rabbitmqctl, unique


def test_versions_are_pinned(mgmt):
    ov = mgmt.get("overview")
    assert ov["rabbitmq_version"] == "4.4.2"
    assert ov["erlang_version"].startswith("29.")
    assert pika.__version__ == "1.5.2"


def test_listeners_and_plugins(mgmt):
    ov = mgmt.get("overview")
    protocols = {(l["protocol"], l["port"]) for l in ov["listeners"]}
    # 컨테이너 안 포트. 호스트 매핑(19672 등) 은 compose 의 일이라 브로커는 모른다
    assert {("amqp", 5672), ("http", 15672), ("http/prometheus", 15692), ("stream", 5552), ("mqtt", 1883), ("clustering", 25672)} <= protocols
    node = mgmt.get("nodes")[0]
    assert {"rabbitmq_management", "rabbitmq_stream", "rabbitmq_mqtt", "rabbitmq_shovel", "rabbitmq_federation", "rabbitmq_prometheus"} <= set(node["enabled_plugins"])
    # exchange 종류: 기본 4개 + 플러그인이 더한 것
    assert {"direct", "fanout", "topic", "headers"} <= {e["name"] for e in ov["exchange_types"]}
    # 4.4 의 기본 큐 종류는 아직 classic (설정으로 quorum 으로 바꿀 수 있다)
    assert ov["default_queue_type"] == "classic"


def test_default_user_replaces_guest(mgmt):
    users = {u["name"]: u["tags"] for u in mgmt.get("users")}
    # RABBITMQ_DEFAULT_USER 를 주면 guest 는 아예 만들어지지 않는다 (loopback_users.guest 설정은 guest 가 있을 때만 의미)
    assert "guest" not in users
    assert users["learn"] == ["administrator"]
    # 권한은 vhost 별. 기본 사용자는 "/" 에 configure/write/read 전부(.*)
    perms = mgmt.get("users/learn/permissions")
    assert [(p["vhost"], p["configure"], p["write"], p["read"]) for p in perms] == [("/", ".*", ".*", ".*")]


def test_wrong_credentials_and_vhost(broker):
    with pytest.raises(pika.exceptions.ProbableAuthenticationError):
        connect(password="wrong")
    # 없는 vhost: 인증은 되지만 접근 거부 (오류 종류가 다르다)
    with pytest.raises(pika.exceptions.ProbableAccessDeniedError):
        connect(vhost="no-such-vhost")


def test_publish_get_roundtrip(ch, mgmt):
    q = unique("setup")
    declared = ch.queue_declare(queue=q, durable=True)
    assert declared.method.queue == q
    assert (declared.method.message_count, declared.method.consumer_count) == (0, 0)

    # exchange="" 는 default exchange: routing key 와 같은 이름의 큐로 직접 간다
    publish(ch, q, "hello")
    publish(ch, q, "world")
    # 재선언(같은 속성) 은 멱등이고 현재 메시지 수를 돌려준다
    assert ch.queue_declare(queue=q, passive=True).method.message_count == 2

    method, props, body = ch.basic_get(queue=q, auto_ack=True)
    assert body == b"hello"                       # FIFO
    assert method.routing_key == q and method.exchange == ""
    assert method.message_count == 1              # get 뒤 큐에 남은 개수
    assert drain(ch, q) == [b"world"]
    assert ch.queue_declare(queue=q, passive=True).method.message_count == 0

    # 관리 API 와 rabbitmqctl 에서도 같은 큐가 보인다
    assert mgmt.queue(q)["type"] == "classic"
    assert q in rabbitmqctl("list_queues", "name")
    ch.queue_delete(queue=q)
    assert mgmt.get(f"queues/%2F/{q}", ok=False).status_code == 404


def test_publish_to_unknown_queue_is_dropped(conn, ch):
    # default exchange 로 보내는데 그 이름의 큐가 없으면 오류 없이 버려진다 (01장 mandatory 로 되돌려 받는 법)
    ghost = unique("ghost")
    publish(ch, ghost, "lost")
    assert ch.is_open
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.queue_declare(queue=ghost, passive=True)
    assert e.value.reply_code == 404
    # 채널 오류(404) 는 그 채널만 닫는다. 연결은 살아 있고 새 채널을 열면 된다
    assert ch.is_closed and conn.is_open
    with pytest.raises(pika.exceptions.ChannelWrongStateError):
        ch.queue_declare(queue=ghost, durable=True)


def test_transient_queue_is_refused_in_4x(conn):
    # 4.4: durable=False 이고 exclusive 도 아닌 큐(transient) 는 deprecated feature 라 기본 거부. 채널이 아니라 연결이 닫힌다 (541)
    ch = conn.channel()
    with pytest.raises(pika.exceptions.ConnectionClosedByBroker) as e:
        ch.queue_declare(queue=unique("transient"))
    assert e.value.reply_code == 541 and "transient_nonexcl_queues" in e.value.reply_text
    assert conn.is_closed
    # exclusive 큐는 transient 여도 된다 (연결이 닫히면 같이 사라지는 게 목적이므로)
    c2 = connect()
    r = c2.channel().queue_declare(queue="", exclusive=True)
    assert r.method.queue.startswith("amq.gen-")
    c2.close()


def test_connection_is_visible_to_broker(conn, mgmt):
    from conftest import wait_for
    # 관리 API 의 connections 는 통계 수집 주기(5초) 뒤에 보인다
    def mine():
        return [c for c in mgmt.get("connections") if c.get("client_properties", {}).get("product") == "Pika Python Client Library" and c["user"] == "learn"]
    conns = wait_for(mine, timeout=20, what="관리 API 에 내 연결")
    assert conns[0]["vhost"] == "/" and conns[0]["protocol"] == "AMQP 0-9-1"
    # 채널은 연결 안의 가상 통로. 채널 2개를 열면 연결은 그대로 1개
    conn.channel(); conn.channel()
    assert conn.is_open


def test_metadata_store_is_khepri(broker):
    assert rabbitmqctl("eval", "rabbit_khepri:is_enabled().").strip() == "true"
    assert "rabbit@learn-rabbitmq" in diagnostics("metadata_store_status")
