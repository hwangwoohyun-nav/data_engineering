"""notes/06-producer-reliability.md 의 증거. acks / enable.idempotence / min.insync.replicas 가 유실·중복을 어떻게 막는지 (3 브로커 클러스터)."""
import pytest
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from conftest import CLUSTER_BOOTSTRAP, consumer_conf, docker, producer_conf, wait_for
from test_05_replication import isr_ids, kill, quiet  # noqa: F401  (kill 픽스처 재사용)


def produce(name, values, **conf):
    reports = []
    p = Producer(producer_conf(CLUSTER_BOOTSTRAP, **conf))
    p.list_topics(name, timeout=5)
    for v in values:
        p.produce(name, value=v, partition=0, on_delivery=lambda e, m: reports.append((e, m)))
    left = p.flush(30)
    return reports, left


def read_all(name, n, timeout=20):
    c = Consumer(consumer_conf(bootstrap=CLUSTER_BOOTSTRAP))
    c.assign([TopicPartition(name, 0, 0)])
    msgs = c.consume(n, timeout=timeout)
    c.close()
    return [m.value() for m in msgs]


def test_acks_levels(cluster_topic):
    name = cluster_topic(partitions=1)
    reports, _ = produce(name, [b"a0"], acks=0)
    assert reports[0][0] is None and reports[0][1].offset() is None      # acks=0: 응답을 안 받으니 오프셋을 모른다 (None). "성공" 도 보냈다는 뜻일 뿐
    reports, _ = produce(name, [b"a1"], acks=1)
    assert reports[0][1].offset() == 1                                   # acks=1: 리더가 썼다는 응답
    reports, _ = produce(name, [b"aall"], acks="all")
    assert reports[0][1].offset() == 2                                   # acks=all: ISR 전부가 썼다는 응답
    assert read_all(name, 3) == [b"a0", b"a1", b"aall"]


def test_idempotence_forces_safe_settings():
    Producer(producer_conf(CLUSTER_BOOTSTRAP, **{"enable.idempotence": True}))           # acks=all, retries=무한, in-flight<=5 로 자동 설정
    with pytest.raises(KafkaException) as e:
        Producer(producer_conf(CLUSTER_BOOTSTRAP, **{"enable.idempotence": True, "acks": 1}))
    assert "acks" in str(e.value)                                        # 멱등 + acks=1 은 모순이라 생성 자체를 거부한다
    with pytest.raises(KafkaException) as e:
        Producer(producer_conf(CLUSTER_BOOTSTRAP, **{"enable.idempotence": True, "max.in.flight.requests.per.connection": 10}))
    assert "in.flight" in str(e.value)


def test_min_insync_replicas_rejects_acks_all_when_isr_is_too_small(cluster_admin, cluster_topic, kill):
    name = cluster_topic(partitions=1, **{"min.insync.replicas": "3"})   # ISR 3개가 전부 써야 성공
    reports, left = produce(name, [b"ok"], acks="all")
    assert left == 0 and reports[0][0] is None
    leader, _, _ = isr_ids(cluster_admin, name)
    killed = next(n for n in (1, 2, 3) if n != leader)                   # 팔로워 하나 (리더를 죽이면 선출 직후 HW 상태가 실행마다 달라 비결정적)
    kill(killed)                                                          # → ISR 2 < min.insync.replicas 3
    wait_for(lambda: (s := quiet(lambda: isr_ids(cluster_admin, name))) and len(s[2]) == 2 and s, timeout=60, interval=2, what="ISR 2개")

    reports, left = produce(name, [b"rejected"], acks="all", retries=0)
    assert left == 0 and reports[0][0] is not None
    assert reports[0][0].name() == "NOT_ENOUGH_REPLICAS"                 # 브로커가 거부: 유실 대신 실패를 돌려준다
    reports, left = produce(name, [b"rejected-2"], acks="all", **{"message.timeout.ms": 6000})
    assert reports[0][0].name() == "_MSG_TIMED_OUT"                      # 기본(retries=무한)이면 재시도만 하다 타임아웃으로 보고된다. 원인은 로그에만
    reports, left = produce(name, [b"leader-only"], acks=1)
    assert left == 0 and reports[0][0] is None and reports[0][1].offset() == 1   # acks=1 은 min.insync.replicas 를 안 본다 → "성공"
    c = Consumer(consumer_conf(bootstrap=CLUSTER_BOOTSTRAP))
    assert c.get_watermark_offsets(TopicPartition(name, 0), timeout=10) == (0, 1)   # 리더 로그엔 오프셋 1 이 있지만 high watermark 는 1 에 멈춰 있다
    c.close()
    assert read_all(name, 2, timeout=5) == [b"ok"]                       # ISR < min.insync.replicas 인 동안 HW 가 멈춘다 (Kafka 4.x ELR, KIP-966)

    docker("start", f"learn-kafka-{killed}")
    wait_for(lambda: (s := quiet(lambda: isr_ids(cluster_admin, name))) and len(s[2]) == 3 and s, timeout=90, interval=2, what="ISR 복구")
    c = Consumer(consumer_conf(bootstrap=CLUSTER_BOOTSTRAP))
    assert c.get_watermark_offsets(TopicPartition(name, 0), timeout=10) == (0, 2)   # ISR 이 차면 HW 가 올라간다
    c.close()
    assert read_all(name, 2) == [b"ok", b"leader-only"]                  # 그제야 consumer 에게 보인다


def test_idempotent_producer_survives_leader_failover_without_dupes_or_gaps(cluster_admin, cluster_topic, kill):
    name = cluster_topic(partitions=1)
    n = 3000
    reports = []
    p = Producer(producer_conf(CLUSTER_BOOTSTRAP, **{"enable.idempotence": True, "linger.ms": 20, "message.timeout.ms": 60000}))
    p.list_topics(name, timeout=5)
    leader, _, _ = isr_ids(cluster_admin, name)
    for i in range(n):
        p.produce(name, value=f"{i}".encode(), partition=0, on_delivery=lambda e, m: reports.append(e))
        p.poll(0)
        if i == 500:
            kill(leader)                                                  # 보내는 도중 리더 크래시 (fencing 까지 ~10초 블로킹)
    assert p.flush(60) == 0
    assert all(e is None for e in reports)                               # 재시도 끝에 전부 성공
    got = read_all(name, n, timeout=30)
    assert got == [f"{i}".encode() for i in range(n)]                    # 중복도, 빠짐도, 순서 바뀜도 없다
