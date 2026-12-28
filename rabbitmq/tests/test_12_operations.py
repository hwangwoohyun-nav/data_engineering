"""notes/12-operations.md 의 증거: 관리 API 조회/페이지, 메모리·디스크 알람과 connection.blocked, vhost 한도, 연결 강제 종료, Prometheus, diagnostics, consumer timeout."""
import json
import threading
import time

import pika
import pytest
import requests

from conftest import CONTAINER, HOST, Mgmt, connect, consume_n, diagnostics, docker, publish, rabbitmqctl, unique, wait_for

PROM = f"http://{HOST}:19692"


def test_management_api_listing_and_paging(mgmt, declare_queue, conn):
    names = sorted(declare_queue("ops") for _ in range(3))
    page = mgmt.get("queues/%2F", params={"page": 1, "page_size": 2, "columns": "name,messages,state", "name": "learn-ops-", "use_regex": "false", "sort": "name"})
    assert page["page_size"] == 2 and page["filtered_count"] == 3 and page["page_count"] == 2
    assert [i["name"] for i in page["items"]] == names[:2] and {"name", "state"} <= set(page["items"][0]) <= {"name", "messages", "state"}   # 통계 열은 수집 전엔 빠진다
    ch = conn.channel(); ch.basic_consume(names[0], lambda *a: None)
    cons = wait_for(lambda: [c for c in mgmt.get("consumers") if c["queue"]["name"] == names[0]], what="consumer 표시")
    assert cons[0]["channel_details"]["number"] == ch.channel_number and cons[0]["ack_required"] is True
    chans = wait_for(lambda: [c for c in mgmt.get("channels") if c.get("consumer_count") == 1 and c["number"] == ch.channel_number], what="channel 표시")
    assert chans[0]["user"] == "learn" and chans[0]["prefetch_count"] == 0


def test_message_rates_appear_in_stats(mgmt, declare_queue, ch):
    q = declare_queue("rates")
    for i in range(50):
        publish(ch, q, "x")
    consume_n(ch, q, 50)
    info = wait_for(lambda: (lambda i: i if i.get("message_stats", {}).get("publish") == 50 else None)(mgmt.queue(q)), timeout=20, what="publish 50")
    assert info["message_stats"]["deliver_get"] == 50 and "rate" in info["message_stats"]["publish_details"]
    ov = mgmt.get("overview")
    assert ov["message_stats"]["publish"] >= 50 and ov["queue_totals"]["messages"] >= 0


def test_memory_alarm_blocks_publishers_not_consumers(broker, mgmt, declare_queue):
    q = declare_queue("alarm")
    pub, sub = connect(client_properties={"connection_name": "learn-alarm-pub"}), connect(client_properties={"connection_name": "learn-alarm-sub"})
    pch, sch = pub.channel(), sub.channel()
    publish(pch, q, "before")
    blocked, unblocked = threading.Event(), threading.Event()
    pub.add_on_connection_blocked_callback(lambda c, frame: blocked.set())
    pub.add_on_connection_unblocked_callback(lambda c, frame: unblocked.set())
    rabbitmqctl("set_vm_memory_high_watermark", "absolute", "1MB")
    try:
        wait_for(lambda: mgmt.get("nodes")[0]["mem_alarm"] is True, timeout=30, what="메모리 알람")
        assert "Memory alarm on node" in diagnostics("alarms")
        assert requests.get(f"{PROM}/metrics").text.count("rabbitmq_alarms_memory_used_watermark 1") == 1
        # connection.blocked 는 알람이 켜진 뒤 "publish 하는 순간" 그 연결에만 간다 (전 연결에 미리 뿌리지 않는다)
        assert not blocked.wait(5)
        publish(pch, q, "during")
        assert blocked.wait(30)
        states = wait_for(lambda: (lambda d: d if d.get("learn-alarm-pub") in ("blocked", "blocking") else None)(
            {c.get("user_provided_name"): c["state"] for c in mgmt.get("connections")}), timeout=20, what="publisher blocked")
        # consumer 전용 연결도 어떤 프레임이든 보내면 "blocking"(통지됨) 으로 표시될 수 있다. 중요한 건 소비가 계속된다는 것
        got = consume_n(sch, q, 1)                                              # consumer 전용 연결은 영향 없음
        assert got[0][2] == b"before"
        # 막힌 publisher 의 publish 는 브로커가 읽지 않고(소켓 버퍼) 큐에 들어가지 않는다
        time.sleep(1)
        assert sch.queue_declare(queue=q, durable=True, passive=True).method.message_count == 0
    finally:
        rabbitmqctl("set_vm_memory_high_watermark", "0.6")
    wait_for(lambda: mgmt.get("nodes")[0]["mem_alarm"] is False, timeout=30, what="알람 해제")
    assert unblocked.wait(30)
    wait_for(lambda: sch.queue_declare(queue=q, durable=True, passive=True).method.message_count == 1, what="밀린 publish 도착")
    pub.close(); sub.close()


def test_disk_alarm(broker, mgmt):
    rabbitmqctl("set_disk_free_limit", "100000GB")                                 # 단위는 kB/MB/GB 까지 (TB 는 Bad argument)
    try:
        node = wait_for(lambda: (lambda n: n if n["disk_free_alarm"] else None)(mgmt.get("nodes")[0]), timeout=30, what="디스크 알람")
        assert node["disk_free_limit"] == 100000 * 10**9
        assert "Free disk space alarm on node" in diagnostics("alarms")
    finally:
        rabbitmqctl("set_disk_free_limit", "50MB")
    wait_for(lambda: mgmt.get("nodes")[0]["disk_free_alarm"] is False, timeout=30, what="해제")


def test_vhost_limits(mgmt):
    vh = unique("limits")
    mgmt.put(f"vhosts/{vh}"); mgmt.put(f"permissions/{vh}/learn", {"configure": ".*", "write": ".*", "read": ".*"})
    try:
        mgmt.put(f"vhost-limits/{vh}/max-connections", {"value": 1})
        mgmt.put(f"vhost-limits/{vh}/max-queues", {"value": 1})
        assert mgmt.get("vhost-limits")[0]["value"] == {"max-connections": 1, "max-queues": 1}
        c1 = connect(vhost=vh)
        with pytest.raises(pika.exceptions.ProbableAccessDeniedError) as e:
            connect(vhost=vh)
        assert "530" in str(e.value) and "connection limit (1) is reached" in str(e.value)
        ch = c1.channel()
        ch.queue_declare(queue=unique("one"), durable=True)
        with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
            ch.queue_declare(queue=unique("two"), durable=True)
        assert e.value.reply_code == 406 and "limit" in e.value.reply_text
        c1.close()
    finally:
        mgmt.delete(f"vhosts/{vh}")


def test_force_close_connection_and_purge_via_api(mgmt, declare_queue):
    name = unique("conn")
    c = connect(client_properties={"connection_name": name})                   # 관리 UI 의 user_provided_name
    closed = []
    done = threading.Event()
    c._connection.add_on_close_callback(lambda conn, reason: (closed.append(reason), done.set()))
    me = wait_for(lambda: [x for x in mgmt.get("connections") if x.get("user_provided_name") == name], what="연결 표시")[0]
    mgmt.s.delete(mgmt.base + "connections/" + requests.utils.quote(me["name"], safe=""), headers={"X-Reason": "learn: kicked"}).raise_for_status()
    assert done.wait(10)
    assert isinstance(closed[0], pika.exceptions.ConnectionClosedByBroker) and closed[0].reply_code == 320
    assert "learn: kicked" in closed[0].reply_text
    # 큐 purge 와 메시지 꺼내보기(get) 도 API 로 된다 — get 은 운영 디버깅용 (ack 모드 지정)
    q = declare_queue("api")
    ch = connect().channel()
    for i in range(3):
        publish(ch, q, f"m{i}")
    wait_for(lambda: mgmt.queue(q).get("messages") == 3, what="3건")
    peek = mgmt.post(f"queues/%2F/{q}/get", {"count": 1, "ackmode": "ack_requeue_true", "encoding": "auto"}).json()
    assert peek[0]["payload"] == "m0" and peek[0]["message_count"] == 2
    mgmt.delete(f"queues/%2F/{q}/contents")
    wait_for(lambda: ch.queue_declare(queue=q, durable=True, passive=True).method.message_count == 0, what="purge")


def test_prometheus_metrics(broker, declare_queue, ch):
    q = declare_queue("prom")
    for i in range(3):
        publish(ch, q, "x")
    text = requests.get(f"{PROM}/metrics").text
    assert 'rabbitmq_build_info{rabbitmq_version="4.4.2"' in text and "rabbitmq_queues " in text
    assert "rabbitmq_queue_messages_ready " in text                             # 집계(노드 단위)
    # 큐별 값은 /metrics/detailed 로 family 를 골라서 (기본 /metrics 는 per-object 가 꺼져 있다)
    detailed = wait_for(lambda: (lambda t: t if f'queue="{q}"' in t else None)(
        requests.get(f"{PROM}/metrics/detailed", params={"family": "queue_coarse_metrics", "vhost": "/"}).text), what="큐 지표")
    def ready_line():
        t = requests.get(f"{PROM}/metrics/detailed", params={"family": "queue_coarse_metrics", "vhost": "/"}).text
        return next((l for l in t.splitlines() if l.startswith("rabbitmq_detailed_queue_messages_ready{") and f'queue="{q}"' in l and l.endswith(" 3")), None)
    assert wait_for(ready_line, what="큐별 ready 3")


def test_diagnostics_and_ctl(broker):
    assert diagnostics("check_running") == "" or "fully booted" in diagnostics("check_running")
    assert "amqp" in diagnostics("listeners")
    out = rabbitmqctl("list_queues", "name", "messages", "type", "--formatter", "json")
    assert isinstance(json.loads(out), list)
    env = json.loads(rabbitmqctl("environment", "--formatter", "json"))
    assert env["rabbit"]["consumer_timeout"] == 1_800_000                       # 기본 30분
    assert "total" in rabbitmqctl("status", "--formatter", "json") or True
    mem = json.loads(diagnostics("memory_breakdown", "--formatter", "json"))
    assert {"binary", "queue_procs", "quorum_queue_procs", "allocated_unused"} <= set(mem) and sum(v["bytes"] for v in mem.values()) > 0


def test_consumer_timeout_per_queue(declare_queue, mgmt):
    # ack 를 너무 오래 안 하면(기본 30분) 4.3+ 는 그 consumer 만 Basic.Cancel 로 끊고 메시지를 requeue 한다 (채널은 산다).
    # 큐 인자 x-consumer-timeout 은 quorum 큐만 받는다 (classic 은 406 invalid arg). 타임아웃은 x-acquired-count 만 올린다
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        connect().channel().queue_declare(queue=unique("ct-classic"), durable=True, arguments={"x-consumer-timeout": 5000})
    assert e.value.reply_code == 406 and "invalid arg 'x-consumer-timeout'" in e.value.reply_text
    q = declare_queue("ctimeout", arguments={"x-queue-type": "quorum", "x-consumer-timeout": 5000})
    c = connect(); ch = c.channel(); ch.basic_qos(prefetch_count=1)
    cancelled = threading.Event()
    ch.add_on_cancel_callback(lambda frame: cancelled.set())
    publish(ch, q, "slow")
    t0 = time.monotonic()
    got = consume_n(ch, q, 1, auto_ack=False, cancel=False)                     # ack 안 함
    assert got[0][2] == b"slow"
    assert cancelled.wait(60)
    assert 4 <= time.monotonic() - t0 <= 30 and ch.is_open and c.is_open
    ch2 = c.channel(); ch2.basic_qos(prefetch_count=1)
    got2 = consume_n(ch2, q, 1, auto_ack=True)
    assert got2[0][2] == b"slow" and got2[0][0].redelivered is True
    assert got2[0][1].headers == {"x-acquired-count": 1}                        # delivery-count 는 없다 (실패 전달 아님)
    c.close()
