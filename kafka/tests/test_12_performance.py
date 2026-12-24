"""notes/12-performance.md 의 증거. 압축/배치/파티션 수/fetch 설정이 바이트·요청 수·지연·병렬도에 미치는 영향을 숫자로 본다.
시간 측정은 비율로만 assert 한다 (절대값은 머신마다 다르다)."""
import json
import re
import threading
import time

from confluent_kafka import Consumer, Producer, TopicPartition

from conftest import broker_exec, consumer_conf, producer_conf, wait_for

RECORD = json.dumps({"event": "page_view", "user_id": 123456, "url": "https://example.com/products/42", "ua": "Mozilla/5.0"}).encode()


def log_size(name, partition=0):
    files = broker_exec("ls", f"/var/lib/kafka/data/{name}-{partition}").split()
    return sum(int(broker_exec("stat", "-c", "%s", f"/var/lib/kafka/data/{name}-{partition}/{f}")) for f in files if f.endswith(".log"))


def produce(name, n, value=RECORD, **conf):
    p = Producer(producer_conf(**conf))
    p.list_topics(name, timeout=5)
    for _ in range(n):
        p.produce(name, value=value, partition=0)
        p.poll(0)
    assert p.flush(30) == 0
    return p


def test_compression_shrinks_bytes_on_the_wire_and_on_disk(topic):
    sizes = {}
    for codec in ("none", "gzip", "snappy", "lz4", "zstd"):
        name = topic(prefix=codec)
        produce(name, 1000, **{"compression.type": codec, "linger.ms": 50})
        sizes[codec] = log_size(name)
    assert sizes["none"] > 1000 * len(RECORD)                           # 레코드 + 배치 헤더
    for codec in ("gzip", "snappy", "lz4", "zstd"):
        assert sizes[codec] < sizes["none"] / 5                           # 반복 많은 JSON 은 5배 이상 줄어든다 (배치 단위로 압축하니까)
    assert sizes["zstd"] < sizes["snappy"]                                # zstd/gzip 이 더 작고 snappy/lz4 가 더 빠르다 (여기선 크기만)
    name = topic(prefix="verify")
    produce(name, 10, **{"compression.type": "zstd"})
    c = Consumer(consumer_conf())
    c.assign([TopicPartition(name, 0, 0)])
    assert all(m.value() == RECORD for m in c.consume(10, timeout=10))   # consumer 는 아무 설정 없이 풀어 읽는다
    c.close()


def test_linger_trades_latency_for_fewer_requests(topic):
    def requests_for(linger_ms, n=500):
        stats = []
        p = Producer(producer_conf(**{"linger.ms": linger_ms, "statistics.interval.ms": 100, "stats_cb": lambda s: stats.append(json.loads(s))}))
        name = topic(prefix=f"linger{linger_ms}")
        p.list_topics(name, timeout=5)
        for _ in range(n):
            p.produce(name, value=RECORD, partition=0)
            p.poll(0.002)                                                 # 메시지마다 잠깐 양보: linger=0 이면 거의 매번 전송된다
        p.flush(30)
        time.sleep(0.3)
        p.poll(0.3)
        last = stats[-1]
        produce_reqs = sum(b["req"].get("Produce", 0) for b in last["brokers"].values())   # 브로커별 요청 종류 카운터
        return produce_reqs, last["txmsgs"]                                               # 최상위 txmsgs = 전송한 메시지 수

    tx0, msgs0 = requests_for(0)
    tx100, msgs100 = requests_for(100)
    assert msgs0 >= 500 and msgs100 >= 500
    assert tx0 > 50 and tx100 < 20                                        # linger=0: 수백 번 요청, linger=100ms: 몇 번 (요청당 메시지 수 = 처리량)
    assert tx0 / tx100 > 5


def test_batch_num_messages_caps_batch_size(topic):
    name = topic()
    produce(name, 100, **{"linger.ms": 500, "batch.num.messages": 10})
    dump = broker_exec("/opt/kafka/bin/kafka-dump-log.sh", "--files", f"/var/lib/kafka/data/{name}-0/00000000000000000000.log")
    batches = re.findall(r"baseOffset: (\d+) lastOffset: (\d+)", dump)
    assert len(batches) == 10 and all(int(b) - int(a) == 9 for a, b in batches)   # 500ms 를 기다려도 배치는 10개씩 끊긴다 (batch.size 바이트 상한도 같은 역할)


def test_partitions_bound_consumer_parallelism(topic):
    per_message = 0.002                                                   # 메시지당 2ms "처리"

    def run(partitions, consumers, n=600):
        name = topic(partitions=partitions, prefix=f"p{partitions}c{consumers}")
        group = f"learn-g-par-{name[-8:]}"
        cs = [Consumer(consumer_conf(group)) for _ in range(consumers)]
        for c in cs:
            c.subscribe([name])

        def settled():                                                    # 전원 join 이 끝난 뒤에 메시지를 넣는다 (아니면 첫 멤버가 혼자 다 먹는다)
            for c in cs:
                c.poll(0.2)
            parts = [c.assignment() for c in cs]
            return sum(map(len, parts)) == partitions and sum(1 for x in parts if x) == min(consumers, partitions)
        wait_for(settled, timeout=30, what="할당 완료")
        p = Producer(producer_conf())
        p.list_topics(name, timeout=5)
        for i in range(n):
            p.produce(name, value=RECORD, partition=i % partitions)
        assert p.flush(30) == 0
        counts = [0] * consumers
        done = threading.Event()

        def work(i):
            while not done.is_set():
                m = cs[i].poll(0.2)
                if m is None or m.error():
                    continue
                time.sleep(per_message)
                counts[i] += 1
                if sum(counts) >= n:
                    done.set()
        threads = [threading.Thread(target=work, args=(i,)) for i in range(consumers)]
        t0 = time.monotonic()
        for t in threads:
            t.start()
        done.wait(60)
        elapsed = time.monotonic() - t0
        for t in threads:
            t.join()
        for c in cs:
            c.close()
        return elapsed, counts

    t1, _ = run(partitions=1, consumers=3)                                # 파티션 1개: consumer 3개여도 1개만 일한다
    t3, counts = run(partitions=3, consumers=3)
    assert all(c > 0 for c in counts)                                     # 파티션 3개: 셋 다 일한다
    assert t1 / t3 > 1.8                                                  # 처리 시간이 2배 이상 줄어든다 (이론상 3배)


def test_fetch_min_bytes_adds_latency_on_quiet_topics(topic):
    name = topic()
    Producer(producer_conf()).produce(name, value=b"x", partition=0)
    produce(name, 1)

    def first_poll_latency(**conf):
        c = Consumer(consumer_conf(**conf))
        c.assign([TopicPartition(name, 0, 0)])
        t0 = time.monotonic()
        m = c.poll(10)
        c.close()
        assert m is not None and m.error() is None
        return time.monotonic() - t0

    quick = first_poll_latency()                                          # 기본 fetch.min.bytes=1: 있는 만큼 바로
    slow = first_poll_latency(**{"fetch.min.bytes": 1_000_000, "fetch.wait.max.ms": 1500})   # 1MB 모일 때까지 최대 1.5초 기다린다
    assert quick < 1.0 and slow > 1.2                                     # 조용한 토픽에서 큰 fetch.min.bytes 는 그대로 지연이 된다
