"""notes/08-streams.md 의 증거: stream 큐를 AMQP 0-9-1 로 읽기(x-stream-offset), rstream 프로토콜 클라이언트, 오프셋 저장, retention, filtering, super stream."""
import asyncio
import datetime as dt
import threading
import time

import pika
import pytest
from rstream import (AMQPMessage, Consumer, ConsumerOffsetSpecification, FilterConfiguration, OffsetNotFound, OffsetType,
                     Producer, RouteType, SuperStreamConsumer, SuperStreamCreationOption, SuperStreamProducer, amqp_decoder)

from conftest import HOST, PASSWORD, STREAM_PORT, USER, connect, consume_n, publish, unique, wait_for

STREAM = {"x-queue-type": "stream"}


def _stream_consume(ch, q, n, offset=None, timeout=5, prefetch=10, **kw):
    ch.basic_qos(prefetch_count=prefetch)
    args = {"x-stream-offset": offset} if offset is not None else None
    return consume_n(ch, q, n, timeout=timeout, auto_ack=False, arguments=args, **kw)


def test_stream_declaration_and_amqp_rules(conn, declare_queue, mgmt):
    q = declare_queue("stream", arguments=STREAM)
    assert mgmt.queue(q)["type"] == "stream"
    for kw in ({"exclusive": True}, {"auto_delete": True}):
        ch = conn.channel()
        with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
            ch.queue_declare(queue=unique("bad-stream"), durable=True, arguments=STREAM, **kw)
        assert e.value.reply_code == 406
    # prefetch 없이 consume → 406
    ch = conn.channel()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch.basic_consume(q, lambda *a: None)
    assert e.value.reply_code == 406 and "prefetch" in e.value.reply_text
    # auto_ack 도 안 된다 (크레딧 흐름 제어가 ack 기반). 이건 채널이 아니라 연결이 닫힌다 (540 NOT_IMPLEMENTED)
    c2 = connect(); ch = c2.channel(); ch.basic_qos(prefetch_count=10)
    with pytest.raises(pika.exceptions.ConnectionClosedByBroker) as e:
        ch.basic_consume(q, lambda *a: None, auto_ack=True)
    assert e.value.reply_code == 540 and "automatic acknowledgement not supported" in e.value.reply_text
    # basic_get 도 안 된다
    ch = conn.channel()
    with pytest.raises((pika.exceptions.ChannelClosedByBroker, pika.exceptions.ConnectionClosedByBroker)) as e:
        ch.basic_get(q)
    assert e.value.reply_code in (405, 406, 540), e.value.reply_text


def test_ack_does_not_delete_and_offsets_replay(conn, declare_queue, mgmt):
    q = declare_queue("replay", arguments=STREAM)
    ch = conn.channel()
    for i in range(5):
        publish(ch, q, f"m{i}")
    wait_for(lambda: mgmt.queue(q).get("messages") == 5, what="5건")
    ch = conn.channel()
    got = _stream_consume(ch, q, 5, offset="first")
    assert [b for _, _, b in got] == [b"m0", b"m1", b"m2", b"m3", b"m4"]
    assert [p.headers["x-stream-offset"] for _, p, _ in got] == [0, 1, 2, 3, 4]       # 전달마다 오프셋 헤더
    for m, _, _ in got:
        ch.basic_ack(m.delivery_tag)                                                 # ack 는 크레딧 반환일 뿐
    assert mgmt.queue(q)["messages"] == 5                                            # 그대로 남는다
    # 다시 처음부터, 특정 오프셋부터, 마지막(chunk) 부터, 다음(새 것만) 부터
    assert [b for _, _, b in _stream_consume(conn.channel(), q, 5, offset="first")] == [b"m%d" % i for i in range(5)]
    assert [b for _, _, b in _stream_consume(conn.channel(), q, 2, offset=3)] == [b"m3", b"m4"]
    last = _stream_consume(conn.channel(), q, 5, offset="last", timeout=2)
    assert last and last[-1][2] == b"m4"                                             # "last" 는 마지막 chunk 부터 (1건 이상일 수 있다)
    ch_next = conn.channel()
    got_next = []
    ch_next.basic_qos(prefetch_count=10)
    ch_next.basic_consume(q, lambda c, m, p, body: (got_next.append(body), c.basic_ack(m.delivery_tag)), arguments={"x-stream-offset": "next"})
    time.sleep(0.5)
    assert got_next == []
    publish(conn.channel(), q, "new")
    wait_for(lambda: got_next == [b"new"], what="next 는 새 메시지만")
    # 기본값(인자 없음) 도 next
    ch_def = conn.channel(); got_def = []
    ch_def.basic_qos(prefetch_count=10)
    ch_def.basic_consume(q, lambda c, m, p, body: got_def.append(body))
    time.sleep(0.5)
    assert got_def == []
    # timestamp 오프셋: 그 시각 이후 (datetime)
    got_ts = _stream_consume(conn.channel(), q, 6, offset=dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=5), timeout=3)
    assert len(got_ts) == 6


def test_initial_offset_argument(conn, declare_queue):
    # 4.4: stream-initial-offset 으로 첫 메시지의 오프셋을 정한다 (다른 시스템에서 옮겨 올 때)
    q = declare_queue("initial", arguments=STREAM | {"x-stream-initial-offset": 1000})
    ch = conn.channel()
    publish(ch, q, "a"); publish(ch, q, "b")
    got = _stream_consume(conn.channel(), q, 2, offset="first")
    assert [p.headers["x-stream-offset"] for _, p, _ in got] == [1000, 1001]


def test_retention_is_per_segment(conn, declare_queue, mgmt):
    # 세그먼트 크기를 작게 두고 바이트 한도를 넘기면 오래된 세그먼트부터 지워진다. 한도는 세그먼트 단위로만 적용된다
    q = declare_queue("retention", arguments=STREAM | {"x-stream-max-segment-size-bytes": 100_000, "x-max-length-bytes": 250_000})
    ch = conn.channel()
    body = b"x" * 1000
    for i in range(600):                                                             # 600 kB → 세그먼트 6개쯤
        ch.basic_publish("", q, body)
    # 남는 건 세그먼트 2~3개(200~300건) 안팎. 통계 반영이 늦으므로 범위로 기다린다
    info = wait_for(lambda: (lambda i: i if 100 <= i.get("messages", 0) < 600 else None)(mgmt.queue(q)), timeout=40, what="retention 적용")
    assert 100 <= info["messages"] < 600
    # 첫 오프셋은 0 이 아니다 (지워진 세그먼트만큼 건너뛴다)
    got = _stream_consume(conn.channel(), q, 1, offset="first")
    assert got[0][1].headers["x-stream-offset"] > 0


def _run(coro):
    return asyncio.run(coro)


def test_rstream_producer_consumer_and_offset_tracking(declare_queue, mgmt):
    q = declare_queue("rstream", arguments=STREAM)
    received = []

    async def main():
        async with Producer(HOST, port=STREAM_PORT, username=USER, password=PASSWORD) as producer:
            ids = [await producer.send_wait(q, AMQPMessage(body=f"s{i}".encode(), application_properties={"i": i})) for i in range(5)]
            assert ids == [1, 2, 3, 4, 5]                                            # publishing id (producer 단위, 중복 제거용)

        done = asyncio.Event()
        async with Consumer(HOST, port=STREAM_PORT, username=USER, password=PASSWORD) as consumer:
            async def on_message(msg: AMQPMessage, ctx):
                received.append((bytes(msg.body), ctx.offset, dict(msg.application_properties or {})))
                if ctx.offset == 2:
                    await consumer.store_offset(ctx.stream, ctx.subscriber_name, ctx.offset)   # 서버에 오프셋 저장
                if len(received) == 5:
                    done.set()
            await consumer.subscribe(q, on_message, decoder=amqp_decoder, subscriber_name="learn-app",
                                     offset_specification=ConsumerOffsetSpecification(OffsetType.FIRST))
            await asyncio.wait_for(done.wait(), 10)
            assert await consumer.query_offset(q, "learn-app") == 2
            with pytest.raises(OffsetNotFound):
                await consumer.query_offset(q, "nobody")
    _run(main())
    assert [(b, o) for b, o, _ in received] == [(b"s0", 0), (b"s1", 1), (b"s2", 2), (b"s3", 3), (b"s4", 4)]
    assert received[0][2] == {b"i": 0}                                                # AMQP 1.0 디코더는 키를 bytes 로 준다
    # AMQP 0-9-1 로도 같은 메시지를 읽는다 (AMQP 1.0 → 0-9-1 변환: application_properties 가 headers)
    got = _stream_consume(connect().channel(), q, 5, offset="first")
    assert [b for _, _, b in got] == [b"s0", b"s1", b"s2", b"s3", b"s4"]
    assert got[0][1].headers["i"] == 0 and got[0][1].headers["x-stream-offset"] == 0


def test_rstream_resume_from_stored_offset(declare_queue):
    q = declare_queue("resume", arguments=STREAM)

    async def main():
        async with Producer(HOST, port=STREAM_PORT, username=USER, password=PASSWORD) as p:
            for i in range(6):
                await p.send_wait(q, AMQPMessage(body=f"r{i}".encode()))
        async with Consumer(HOST, port=STREAM_PORT, username=USER, password=PASSWORD) as c:
            await c.store_offset(q, "worker", 3)                                     # 3 까지 처리했다고 기록
            start = await c.query_offset(q, "worker")
            got = []
            done = asyncio.Event()

            async def cb(msg, ctx):
                got.append((bytes(msg.body), ctx.offset))
                if ctx.offset == 5:
                    done.set()
            # 저장된 오프셋 "다음" 부터 읽는 건 클라이언트 몫
            await c.subscribe(q, cb, decoder=amqp_decoder, subscriber_name="worker",
                              offset_specification=ConsumerOffsetSpecification(OffsetType.OFFSET, start + 1))
            await asyncio.wait_for(done.wait(), 10)
            return got
    got = _run(main())
    assert got == [(b"r4", 4), (b"r5", 5)]


def test_filtering_is_server_side_bloom_plus_client_check(declare_queue):
    q = declare_queue("filter", arguments=STREAM)
    ch = connect().channel()
    for region, i in [("us", 0), ("eu", 1), ("us", 2), ("asia", 3), ("eu", 4)]:
        ch.basic_publish("", q, f"{region}-{i}".encode(), properties=pika.BasicProperties(headers={"x-stream-filter-value": region, "region": region}))
    ch.basic_publish("", q, b"nofilter", properties=None)

    async def main():
        got = []
        async with Consumer(HOST, port=STREAM_PORT, username=USER, password=PASSWORD) as c:
            done = asyncio.Event()

            async def cb(msg, ctx):
                got.append(bytes(msg.body))
                if bytes(msg.body) == b"eu-4":
                    done.set()
            await c.subscribe(q, cb, decoder=amqp_decoder,
                              offset_specification=ConsumerOffsetSpecification(OffsetType.FIRST),
                              filter_input=FilterConfiguration(values_to_filter=["eu"],
                                                               predicate=lambda m: (m.application_properties or {}).get(b"region") == b"eu",
                                                               match_unfiltered=False))
            await asyncio.wait_for(done.wait(), 10)
            await asyncio.sleep(0.5)
        return got
    assert _run(main()) == [b"eu-1", b"eu-4"]
    # AMQP 0-9-1 쪽 필터: x-stream-filter 인자. 서버 필터는 chunk 단위 블룸이라 클라이언트가 다시 걸러야 한다
    ch2 = connect().channel(); ch2.basic_qos(prefetch_count=10)
    got2 = consume_n(ch2, q, 6, timeout=3, auto_ack=False, arguments={"x-stream-offset": "first", "x-stream-filter": "eu"})
    bodies = [b for _, _, b in got2]
    assert b"eu-1" in bodies and b"eu-4" in bodies                                   # 걸러진 것은 포함, 나머지는 chunk 구성에 따라 섞여 올 수 있다


def test_super_stream_partitions(mgmt):
    name = unique("super")

    async def route_key(msg):
        return msg.application_properties["key"]

    async def main():
        producer = SuperStreamProducer(HOST, port=STREAM_PORT, username=USER, password=PASSWORD, super_stream=name,
                                       super_stream_creation_option=SuperStreamCreationOption(n_partitions=3),
                                       routing_extractor=route_key, routing=RouteType.Hash)       # extractor 는 async 여야 한다
        async with producer:
            confirmed = asyncio.Event(); n = {"c": 0}

            async def on_confirm(status):
                n["c"] += 1
                if n["c"] == 30:
                    confirmed.set()
            for i in range(30):
                await producer.send(AMQPMessage(body=f"p{i}".encode(), application_properties={"key": f"k{i % 5}"}), on_publish_confirm=on_confirm)
            await asyncio.wait_for(confirmed.wait(), 10)
        by_partition = {}
        async with SuperStreamConsumer(HOST, port=STREAM_PORT, username=USER, password=PASSWORD, super_stream=name) as c:
            done = asyncio.Event()

            async def cb(msg, ctx):
                by_partition.setdefault(ctx.stream, []).append(msg.application_properties[b"key"])
                if sum(len(v) for v in by_partition.values()) == 30:
                    done.set()
            await c.subscribe(cb, decoder=amqp_decoder, offset_specification=ConsumerOffsetSpecification(OffsetType.FIRST))
            await asyncio.wait_for(done.wait(), 10)
        return by_partition
    try:
        by_partition = _run(main())
        assert set(by_partition) <= {f"{name}-0", f"{name}-1", f"{name}-2"}
        # 같은 key 는 항상 같은 파티션
        for keys in by_partition.values():
            assert all(k in keys for k in set(keys))
        owner = {}
        for part, keys in by_partition.items():
            for k in keys:
                assert owner.setdefault(k, part) == part
        # 관리 API: super stream = direct exchange + 파티션 스트림 3개 (바인딩 키 "0","1","2")
        assert mgmt.get(f"exchanges/%2F/{name}")["type"] == "direct"
        binds = {b["routing_key"]: b["destination"] for b in mgmt.get(f"exchanges/%2F/{name}/bindings/source")}
        assert binds == {"0": f"{name}-0", "1": f"{name}-1", "2": f"{name}-2"}
        assert mgmt.queue(f"{name}-0")["type"] == "stream"
    finally:
        async def cleanup():
            async with Producer(HOST, port=STREAM_PORT, username=USER, password=PASSWORD) as p:
                for i in range(3):
                    await p.delete_stream(f"{name}-{i}", missing_ok=True)
        _run(cleanup())
        mgmt.delete(f"exchanges/%2F/{name}")
