"""notes/02-exchanges.md 의 증거: direct/fanout/topic/headers, 와일드카드, exchange→exchange 바인딩, alternate exchange."""
import threading
import time

import pika
import pytest

from conftest import drain, publish, unique


def test_direct_same_key_copies_to_every_bound_queue(ch, declare_exchange, declare_queue):
    x = declare_exchange("direct", "direct")
    q1, q2 = declare_queue("d1"), declare_queue("d2")
    ch.queue_bind(q1, x, "k"); ch.queue_bind(q2, x, "k")
    publish(ch, "k", "m", exchange=x)
    # 같은 key 로 바인딩된 큐 모두가 복사본을 받는다 (큐끼리 나눠 갖는 게 아니다)
    assert drain(ch, q1) == [b"m"] and drain(ch, q2) == [b"m"]


def test_fanout_ignores_routing_key(ch, declare_exchange, declare_queue):
    x = declare_exchange("fan", "fanout")
    q1, q2 = declare_queue("f1"), declare_queue("f2")
    ch.queue_bind(q1, x, "only-this"); ch.queue_bind(q2, x)
    publish(ch, "whatever", "m", exchange=x)
    assert drain(ch, q1) == [b"m"] and drain(ch, q2) == [b"m"]


@pytest.mark.parametrize("pattern,key,expected", [
    ("a.*", "a.b", True), ("a.*", "a", False), ("a.*", "a.b.c", False),
    ("a.#", "a", True), ("a.#", "a.b.c", True), ("a.#", "b.a", False),
    ("#", "", True), ("#", "x.y.z", True), ("*", "", False), ("*", "x", True),
    ("*.b.*", "a.b.c", True), ("*.b.*", "a.b", False),
    ("#.c", "a.b.c", True), ("#.c", "c", True),
    ("a.#.c", "a.c", True), ("a.#.c", "a.x.y.c", True),
])
def test_topic_wildcards(ch, declare_exchange, declare_queue, pattern, key, expected):
    x = declare_exchange("topic", "topic")
    q = declare_queue("t")
    ch.queue_bind(q, x, pattern)
    publish(ch, key, "m", exchange=x)
    assert (drain(ch, q) == [b"m"]) is expected, f"pattern={pattern!r} key={key!r}"
    ch.queue_unbind(q, x, pattern)


def test_topic_overlapping_bindings_deliver_once(ch, declare_exchange, declare_queue):
    x = declare_exchange("topic2", "topic")
    q = declare_queue("t2")
    ch.queue_bind(q, x, "log.#"); ch.queue_bind(q, x, "log.*"); ch.queue_bind(q, x, "#")
    publish(ch, "log.error", "m", exchange=x)
    assert drain(ch, q) == [b"m"]


def test_headers_exchange_match_all_any(ch, declare_exchange, declare_queue):
    x = declare_exchange("hdr", "headers")
    q_all, q_any = declare_queue("h-all"), declare_queue("h-any")
    ch.queue_bind(q_all, x, arguments={"x-match": "all", "format": "pdf", "lang": "ko"})
    ch.queue_bind(q_any, x, arguments={"x-match": "any", "format": "pdf", "lang": "ko"})

    def send(**headers):
        ch.basic_publish(exchange=x, routing_key="ignored", body=b"m", properties=pika.BasicProperties(headers=headers))

    send(format="pdf", lang="ko", extra=1)       # all: 둘 다 맞음 (추가 헤더는 상관없다)
    send(format="pdf")                           # any 만
    send(format="png", lang="en")                # 둘 다 아님
    send(format="PDF", lang="ko")                # 값은 대소문자까지 정확히
    assert drain(ch, q_all) == [b"m"]
    assert drain(ch, q_any) == [b"m", b"m", b"m"]


def test_headers_exchange_ignores_x_prefixed_unless_with_x(ch, declare_exchange, declare_queue):
    x = declare_exchange("hdrx", "headers")
    q, qx = declare_queue("hx"), declare_queue("hx-with")
    ch.queue_bind(q, x, arguments={"x-match": "all", "x-kind": "a"})
    ch.queue_bind(qx, x, arguments={"x-match": "all-with-x", "x-kind": "a"})

    ch.basic_publish(exchange=x, routing_key="", body=b"m", properties=pika.BasicProperties(headers={"x-kind": "a"}))
    ch.basic_publish(exchange=x, routing_key="", body=b"n", properties=pika.BasicProperties(headers={"x-kind": "b"}))
    # 'all' 은 x- 헤더를 조건에서 빼므로 남는 조건이 없어 전부 매치, 'all-with-x' 는 x- 헤더도 비교한다
    assert drain(ch, q) == [b"m", b"n"]
    assert drain(ch, qx) == [b"m"]


def test_exchange_to_exchange_binding(ch, declare_exchange, declare_queue):
    src = declare_exchange("src", "topic")
    dst = declare_exchange("dst", "fanout")
    q = declare_queue("e2e")
    ch.exchange_bind(destination=dst, source=src, routing_key="events.#")
    ch.queue_bind(q, dst)
    publish(ch, "events.user.created", "m", exchange=src)
    publish(ch, "other", "n", exchange=src)
    assert drain(ch, q) == [b"m"]


def test_alternate_exchange_catches_unroutable(ch, declare_exchange, declare_queue, mgmt):
    ae = declare_exchange("ae", "fanout")
    unrouted = declare_queue("unrouted")
    ch.queue_bind(unrouted, ae)
    main = declare_exchange("main", "direct", arguments={"alternate-exchange": ae})
    ok = declare_queue("ok")
    ch.queue_bind(ok, main, "known")

    returned = threading.Event()
    ch.add_on_return_callback(lambda *a: returned.set())
    ch.basic_publish(exchange=main, routing_key="known", body=b"a", mandatory=True)
    ch.basic_publish(exchange=main, routing_key="unknown", body=b"b", mandatory=True)
    time.sleep(0.5)
    assert drain(ch, ok) == [b"a"] and drain(ch, unrouted) == [b"b"]
    assert not returned.is_set()                 # AE 가 받았으면 라우팅 성공으로 친다
    # AE 도 못 받으면 그제야 return
    ch.queue_unbind(unrouted, ae)
    ch.basic_publish(exchange=main, routing_key="unknown", body=b"c", mandatory=True)
    assert returned.wait(5)
    assert mgmt.get(f"exchanges/%2F/{main}")["arguments"] == {"alternate-exchange": ae}


def test_builtin_exchanges(mgmt):
    builtin = {e["name"]: e["type"] for e in mgmt.get("exchanges/%2F") if e["name"].startswith("amq.") or e["name"] == ""}
    assert builtin[""] == "direct" and builtin["amq.direct"] == "direct" and builtin["amq.fanout"] == "fanout"
    assert builtin["amq.topic"] == "topic" and builtin["amq.headers"] == "headers" and builtin["amq.match"] == "headers"
    assert all(e["durable"] for e in mgmt.get("exchanges/%2F") if e["name"].startswith("amq."))
