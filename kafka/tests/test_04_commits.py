"""notes/04-commits.md 의 증거. 커밋 오프셋 = "다음에 읽을 위치". 언제 커밋하느냐가 중복(at-least-once)과 유실(at-most-once)을 가른다."""
import json
import subprocess
import sys
import textwrap
import time

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, Producer, TopicPartition

from conftest import BOOTSTRAP, consumer_conf, producer_conf


def fill(name, n):
    p = Producer(producer_conf())
    for i in range(n):
        p.produce(name, value=f"m{i}", partition=0)
    assert p.flush(10) == 0


def read(group, name, n, **conf):
    """그룹으로 n 개 읽고 (커밋 없이) consumer 를 돌려준다."""
    c = Consumer(consumer_conf(group, **conf))
    c.subscribe([name])
    msgs = []
    while len(msgs) < n:
        m = c.poll(10)
        assert m is not None, f"{len(msgs)}개 받고 타임아웃"
        msgs.append(m)
    return c, msgs


def committed(admin, group, name):
    res = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group, [TopicPartition(name, 0)])])
    return res[group].result().topic_partitions[0].offset


def crash_consumer(group, name, n, sleep_s, **conf):
    """별도 프로세스에서 n 개를 poll 한 뒤 close() 없이 os._exit → 진짜 크래시. 반환: 읽은 값 목록."""
    code = textwrap.dedent(f"""
        import os, json, sys
        from confluent_kafka import Consumer
        c = Consumer({{"bootstrap.servers": {BOOTSTRAP!r}, "group.id": {group!r}, "auto.offset.reset": "earliest",
                      "session.timeout.ms": 6000, "heartbeat.interval.ms": 2000, **{conf!r}}})   # 6000 = 브로커 허용 최소
        c.subscribe([{name!r}])
        got = []
        while len(got) < {n}:
            m = c.poll(10)
            if m is not None and m.error() is None:
                got.append(m.value().decode())
        import time; time.sleep({sleep_s})
        c.poll(0)                       # auto commit 은 poll 안에서 일어난다
        print(json.dumps(got)); sys.stdout.flush()
        os._exit(0)
    """)
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr[-1000:]
    return json.loads(r.stdout.strip().splitlines()[-1])


def test_commit_stores_next_offset_not_the_message_offset(admin, topic):
    name = topic()
    fill(name, 10)
    group = f"learn-g-next-{name[-8:]}"
    c, msgs = read(group, name, 5, **{"enable.auto.commit": False})
    assert c.committed([TopicPartition(name, 0)], timeout=5)[0].offset == -1001   # OFFSET_INVALID: 아직 커밋 없음
    assert c.position([TopicPartition(name, 0)])[0].offset == 5                   # 로컬 읽기 위치는 5
    done = c.commit(message=msgs[4], asynchronous=False)                          # 오프셋 4 메시지를 "처리했다"
    assert done[0].offset == 5 and committed(admin, group, name) == 5             # 저장되는 건 4 가 아니라 5 (다음에 읽을 위치)
    c.close()
    c2, msgs2 = read(group, name, 5)
    assert [m.offset() for m in msgs2] == [5, 6, 7, 8, 9]                          # 커밋 지점부터 이어 읽는다
    c2.close()


def test_auto_commit_marks_polled_not_processed(admin, topic):
    name = topic()
    fill(name, 10)
    group = f"learn-g-auto-{name[-8:]}"
    c, msgs = read(group, name, 10, **{"auto.commit.interval.ms": 500})   # enable.auto.commit=true 가 기본
    time.sleep(1.0)
    c.poll(0.1)                                                                   # 주기 커밋은 poll 안에서
    assert committed(admin, group, name) == 10                                    # 처리 여부와 무관하게 "poll 한 데까지" 커밋됐다
    c.close()


def test_crash_before_auto_commit_redelivers_all(topic):
    name = topic()
    fill(name, 10)
    group = f"learn-g-crash1-{name[-8:]}"
    first = crash_consumer(group, name, 10, sleep_s=0, **{"auto.commit.interval.ms": 5000})   # 커밋 주기 전에 죽음
    t0 = time.monotonic()
    second = crash_consumer(group, name, 10, sleep_s=0, **{"auto.commit.interval.ms": 5000})
    assert first == second == [f"m{i}" for i in range(10)]                        # 전부 다시 읽는다: at-least-once (중복)
    assert time.monotonic() - t0 > 5                                              # 죽은 멤버가 session.timeout.ms 동안 파티션을 쥐고 있어 그만큼 기다렸다


def test_crash_after_auto_commit_resumes(topic):
    name = topic()
    fill(name, 10)
    group = f"learn-g-crash2-{name[-8:]}"
    crash_consumer(group, name, 10, sleep_s=1.5, **{"auto.commit.interval.ms": 500})          # 커밋 주기가 지난 뒤 죽음
    fill(name, 3)
    later = crash_consumer(group, name, 3, sleep_s=0)
    assert later == ["m0", "m1", "m2"]                                            # 10개는 커밋됐으니 새 3개만


def test_commit_before_processing_loses_messages(topic):
    name = topic()
    fill(name, 10)
    group = f"learn-g-amo-{name[-8:]}"
    c, msgs = read(group, name, 10, **{"enable.auto.commit": False})
    c.commit(asynchronous=False)                                                  # 처리 전에 커밋 = at-most-once
    c.close()                                                                     # 여기서 처리 중 죽었다고 치자
    fill(name, 2)
    c2, msgs2 = read(group, name, 2)
    assert [m.value() for m in msgs2] == [b"m0", b"m1"] and msgs2[0].offset() == 10   # 10개는 처리 못 했는데 다시 안 온다 (유실)
    c2.close()


def test_store_offsets_pattern_commits_only_what_was_processed(admin, topic):
    name = topic()
    fill(name, 10)
    group = f"learn-g-store-{name[-8:]}"
    c, msgs = read(group, name, 10, **{"enable.auto.offset.store": False, "auto.commit.interval.ms": 300})
    for m in msgs[:6]:                                                            # 6개만 "처리" 했다
        c.store_offsets(message=m)
    time.sleep(0.8)
    c.poll(0.1)
    assert committed(admin, group, name) == 6                                     # auto commit 이 커밋하는 건 store 한 데까지
    c.close()                                                                     # close 도 store 된 6 까지만 커밋
    assert committed(admin, group, name) == 6


def test_close_commits_with_auto_commit_on(admin, topic):
    name = topic()
    fill(name, 10)
    group = f"learn-g-close-{name[-8:]}"
    c, _ = read(group, name, 10, **{"auto.commit.interval.ms": 60_000})           # 주기 커밋은 아직 멀었지만
    c.close()
    assert committed(admin, group, name) == 10                                    # close() 가 마지막 오프셋을 커밋한다
