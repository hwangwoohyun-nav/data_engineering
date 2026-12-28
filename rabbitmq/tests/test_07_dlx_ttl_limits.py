"""notes/07-dlx-ttl-limits.md 의 증거: DLX/x-death, 큐 TTL vs 메시지 expiration, x-expires, x-max-length/overflow, TTL+DLX 지연 재시도."""
import threading
import time

import pika
import pytest

from conftest import connect, consume_n, drain, publish, unique, wait_for


def count(ch, q):
    return ch.queue_declare(queue=q, durable=True, passive=True).method.message_count


def test_queue_ttl_dead_letters_with_reason_expired(ch, declare_exchange, declare_queue):
    dlx = declare_exchange("dlx", "direct")
    dead = declare_queue("dead")
    ch.queue_bind(dead, dlx, "dead-key")
    q = declare_queue("ttl", arguments={"x-message-ttl": 300, "x-dead-letter-exchange": dlx, "x-dead-letter-routing-key": "dead-key"})
    ch.basic_publish("", q, b"m", properties=pika.BasicProperties(headers={"h": 1}, content_type="text/plain"))
    wait_for(lambda: count(ch, q) == 0 and count(ch, dead) == 1, what="만료 → DLX")
    m, p, body = ch.basic_get(dead, auto_ack=True)
    assert body == b"m" and p.content_type == "text/plain" and p.headers["h"] == 1       # 속성은 유지
    assert m.exchange == dlx and m.routing_key == "dead-key"                               # DLX 라우팅 키로 바뀜
    death = p.headers["x-death"][0]
    assert (death["reason"], death["queue"], death["exchange"], death["routing-keys"], death["count"]) == ("expired", q, "", [q], 1)
    assert "time" in death and death["original-expiration"] if "original-expiration" in death else True
    assert p.headers["x-first-death-reason"] == "expired" and p.headers["x-first-death-queue"] == q and p.headers["x-first-death-exchange"] == ""
    assert p.headers["x-last-death-reason"] == "expired"


def test_per_message_expiration_only_at_queue_head(ch, declare_queue):
    q = declare_queue("exp")
    publish(ch, q, "blocker")                                    # TTL 없음, 머리를 막는다
    publish(ch, q, "short", expiration="300")                    # 밀리초 문자열
    time.sleep(0.8)
    assert count(ch, q) == 2                                     # 만료됐지만 머리가 아니라 아직 센다
    assert ch.basic_get(q, auto_ack=True)[2] == b"blocker"
    assert ch.basic_get(q, auto_ack=True) == (None, None, None)  # 머리에 오자 버려진다
    # 머리에 있으면 TTL 지나면서 제거된다
    publish(ch, q, "head", expiration="200")
    wait_for(lambda: count(ch, q) == 0, what="머리 만료")
    # 큐 TTL 과 메시지 TTL 이 둘 다 있으면 작은 쪽
    q2 = declare_queue("exp2", arguments={"x-message-ttl": 10000})
    publish(ch, q2, "m", expiration="200")
    wait_for(lambda: count(ch, q2) == 0, timeout=5, what="작은 TTL")


def test_ttl_zero_and_queue_expires(ch, declare_queue, mgmt):
    # x-message-ttl=0: 도착 즉시 전달할 consumer 가 없으면 버린다
    q = declare_queue("ttl0", arguments={"x-message-ttl": 0})
    publish(ch, q, "m")
    time.sleep(0.3)
    assert count(ch, q) == 0
    # x-expires: 사용(consumer/get/declare) 이 없으면 큐 자체가 사라진다
    q2 = unique("expires")
    ch.queue_declare(queue=q2, durable=True, arguments={"x-expires": 800})
    publish(ch, q2, "m")                                          # publish 는 "사용" 이 아니다
    wait_for(lambda: mgmt.get(f"queues/%2F/{q2}", ok=False).status_code == 404, timeout=10, what="큐 만료")


def test_max_length_overflow_modes(ch, declare_queue, declare_exchange, mgmt):
    dlx = declare_exchange("len-dlx", "fanout")
    dead = declare_queue("len-dead")
    ch.queue_bind(dead, dlx)
    q = declare_queue("maxlen", arguments={"x-max-length": 2, "x-dead-letter-exchange": dlx})
    for i in range(4):
        publish(ch, q, f"m{i}")
    assert drain(ch, q) == [b"m2", b"m3"]                        # 기본 drop-head: 오래된 것부터 버린다
    wait_for(lambda: count(ch, dead) == 2, what="DLX 2건")
    got = [ch.basic_get(dead, auto_ack=True) for _ in range(2)]
    assert [b for _, _, b in got] == [b"m0", b"m1"] and {p.headers["x-death"][0]["reason"] for _, p, _ in got} == {"maxlen"}

    # reject-publish: 새 메시지를 거부. confirm 모드면 nack
    q2 = declare_queue("reject", arguments={"x-max-length": 2, "x-overflow": "reject-publish"})
    ch2 = connect().channel()
    frames = []
    ch2.confirm_delivery(lambda f: frames.append((type(f.method).__name__, f.method.delivery_tag, f.method.multiple)))
    for i in range(4):
        publish(ch2, q2, f"m{i}")
    wait_for(lambda: frames and frames[-1][1] == 4, what="confirm tag 4")
    # 브로커는 multiple 로 묶어 보낸다: Ack(2, multiple) 는 1~2, Nack(4, multiple) 는 3~4
    assert frames == [("Ack", 2, True), ("Nack", 4, True)]
    assert drain(ch2, q2) == [b"m0", b"m1"]
    # 바이트 한도
    q3 = declare_queue("maxbytes", arguments={"x-max-length-bytes": 10})
    publish(ch, q3, "12345"); publish(ch, q3, "67890"); publish(ch, q3, "abc")
    assert drain(ch, q3) == [b"67890", b"abc"]


def test_ttl_only_dead_letter_cycle_is_dropped(ch, declare_exchange, declare_queue):
    # work → (expired) → retry → (expired) → work … 처럼 consumer 의 reject 없이 TTL 만으로 도는 순환은 브로커가 끊는다 (메시지 드롭)
    x_work = declare_exchange("cycle-work", "direct")
    x_retry = declare_exchange("cycle-retry", "direct")
    work = declare_queue("cycle-w", arguments={"x-message-ttl": 150, "x-dead-letter-exchange": x_retry})
    retry = declare_queue("cycle-r", arguments={"x-message-ttl": 150, "x-dead-letter-exchange": x_work})
    ch.queue_bind(work, x_work, "job"); ch.queue_bind(retry, x_retry, "job")
    publish(ch, "job", "m", exchange=x_work)
    time.sleep(1.5)
    assert count(ch, work) == 0 and count(ch, retry) == 0


def test_x_death_accumulates_over_reject_cycles(ch, declare_exchange, declare_queue):
    # consumer 가 reject 하는 순환은 허용되고, 같은 (queue, reason) 항목의 count 가 누적된다
    x_work = declare_exchange("rj-work", "direct")
    x_retry = declare_exchange("rj-retry", "direct")
    work = declare_queue("rj-w", arguments={"x-dead-letter-exchange": x_retry})
    retry = declare_queue("rj-r", arguments={"x-message-ttl": 100, "x-dead-letter-exchange": x_work})
    ch.queue_bind(work, x_work, "job"); ch.queue_bind(retry, x_retry, "job")
    publish(ch, "job", "m", exchange=x_work)
    for i in range(3):
        m, p, body = wait_for(lambda: (lambda r: r if r[0] else None)(ch.basic_get(work, auto_ack=False)), timeout=5, what=f"{i}번째 도착")
        ch.basic_reject(m.delivery_tag, requeue=False)         # 처리 실패 → DLX(retry) → TTL → DLX(work)
    m, p, body = wait_for(lambda: (lambda r: r if r[0] else None)(ch.basic_get(work, auto_ack=True)), timeout=5, what="4번째 도착")
    deaths = {d["queue"]: d for d in p.headers["x-death"]}
    assert set(deaths) == {work, retry}
    assert (deaths[work]["reason"], deaths[work]["count"]) == ("rejected", 3)
    assert (deaths[retry]["reason"], deaths[retry]["count"]) == ("expired", 3)
    assert p.headers["x-death"][0]["queue"] == retry                 # 가장 최근에 죽은 큐가 맨 앞
    assert p.headers["x-first-death-queue"] == work and p.headers["x-first-death-reason"] == "rejected"
    assert p.headers["x-last-death-queue"] == retry and p.headers["x-last-death-reason"] == "expired"
    assert m.routing_key == "job" and deaths[work]["routing-keys"] == ["job"]


def test_delayed_retry_with_ttl_and_dlx(ch, declare_exchange, declare_queue):
    # 소비 실패 → retry 큐(TTL, DLX=main) 에 publish → TTL 뒤 main 큐로 돌아온다
    x_main = declare_exchange("retry-main", "direct")
    main = declare_queue("retry-main-q")
    ch.queue_bind(main, x_main, "task")
    wait_q = declare_queue("retry-wait", arguments={"x-message-ttl": 400, "x-dead-letter-exchange": x_main, "x-dead-letter-routing-key": "task"})
    publish(ch, "task", "job", exchange=x_main)
    m, p, body = ch.basic_get(main, auto_ack=True)
    attempt = (p.headers or {}).get("x-attempt", 0) + 1
    t0 = time.monotonic()
    ch.basic_publish("", wait_q, body, properties=pika.BasicProperties(headers={"x-attempt": attempt}))   # 처리 실패 → 지연 재시도
    m, p, body = wait_for(lambda: (lambda r: r if r[0] else None)(ch.basic_get(main, auto_ack=True)), timeout=5, what="재시도 도착")
    assert time.monotonic() - t0 >= 0.35 and body == b"job"
    assert p.headers["x-attempt"] == 1 and p.headers["x-death"][0]["queue"] == wait_q and p.headers["x-death"][0]["reason"] == "expired"


def test_quorum_dead_letter_strategy_at_least_once(ch, declare_exchange, declare_queue, mgmt):
    dlx = declare_exchange("alo-dlx", "fanout")
    dead = declare_queue("alo-dead", arguments={"x-queue-type": "quorum"})
    ch.queue_bind(dead, dlx)
    args = {"x-queue-type": "quorum", "x-dead-letter-exchange": dlx, "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish", "x-message-ttl": 200}
    q = declare_queue("alo", arguments=args)
    publish(ch, q, "m")
    wait_for(lambda: count(ch, dead) == 1, timeout=10, what="at-least-once DLX")
    assert ch.basic_get(dead, auto_ack=True)[2] == b"m"
    # at-least-once 는 overflow=reject-publish 가 필요하다. drop-head 면 오류 없이 at-most-once 로 조용히(로그 warning) 내려간다
    from conftest import docker
    bad = unique("alo-bad")
    ch.queue_declare(queue=bad, durable=True, arguments=args | {"x-overflow": "drop-head"})
    assert f"Falling back to dead-letter-strategy at-most-once for queue '{bad}'" in docker("logs", "--since", "30s", "learn-rabbitmq")
    ch.queue_delete(queue=bad)
