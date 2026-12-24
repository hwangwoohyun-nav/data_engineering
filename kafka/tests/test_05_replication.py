"""notes/05-replication.md 의 증거. 3 브로커 클러스터에서 복제·리더·ISR·컨트롤러가 브로커 크래시 때 어떻게 움직이는지.

관찰은 세션 공용 cluster_admin 하나로 한다 (topic.metadata.refresh.interval.ms=2000). 브로커를 죽인 직후 한두 번은
죽은 노드를 컨트롤러로 기억한 채 '_TIMED_OUT' 이 나므로 wait_for 안에서는 예외를 None 으로 취급한다.
"""
import re

import pytest
from confluent_kafka import Consumer, KafkaException, Producer, TopicCollection, TopicPartition
from confluent_kafka.admin import ConfigResource, NewTopic

from conftest import CLUSTER_BOOTSTRAP, consumer_conf, docker, producer_conf, wait_for

ALL = [1, 2, 3]


def quiet(fn):
    try:
        return fn()
    except Exception:      # KafkaException(_TIMED_OUT) 또는 future 의 TimeoutError
        return None


def alive_nodes(admin):
    return sorted(n.id for n in admin.describe_cluster(request_timeout=5).result(timeout=15).nodes)


def partition0(admin, name):
    return admin.describe_topics(TopicCollection([name]), request_timeout=5)[name].result(timeout=15).partitions[0]


def isr_ids(admin, name):
    p = partition0(admin, name)
    return (p.leader.id if p.leader else None), sorted(r.id for r in p.replicas), sorted(r.id for r in p.isr)


def quorum_leader(via_node):
    """진짜 KRaft 컨트롤러(쿼럼 리더). 클라이언트 메타데이터의 controller 는 KRaft 에서는 임의의 브로커다."""
    out = docker("exec", f"learn-kafka-{via_node}", "/opt/kafka/bin/kafka-metadata-quorum.sh",
                 "--bootstrap-server", "localhost:9092", "describe", "--status", check=False)
    m = re.search(r"LeaderId:\s+(\d+)", out)
    return int(m.group(1)) if m else None


def produce(name, values, **conf):
    reports = []
    p = Producer(producer_conf(CLUSTER_BOOTSTRAP, **conf))
    for v in values:
        p.produce(name, value=v, partition=0, on_delivery=lambda e, m: reports.append(e))
    p.flush(15)
    return reports


def read_all(name, n):
    c = Consumer(consumer_conf(bootstrap=CLUSTER_BOOTSTRAP))
    c.assign([TopicPartition(name, 0, 0)])
    msgs = c.consume(n, timeout=15)
    c.close()
    return [m.value() for m in msgs]


@pytest.fixture
def kill(cluster_admin):
    """kill(node_id) 로 브로커를 SIGKILL 하고 fencing(클러스터에서 사라짐)까지 기다린다. 테스트가 끝나면 되살려 3대 복귀를 기다린다."""
    killed = []

    def _kill(node_id):
        docker("kill", f"learn-kafka-{node_id}")                     # SIGKILL: controlled shutdown 없이 크래시
        killed.append(node_id)
        wait_for(lambda: quiet(lambda: alive_nodes(cluster_admin)) == sorted(set(ALL) - set(killed)),
                 timeout=90, interval=2, what=f"브로커 {node_id} fencing")

    yield _kill
    for node_id in killed:
        docker("start", f"learn-kafka-{node_id}")
    if killed:
        wait_for(lambda: quiet(lambda: alive_nodes(cluster_admin)) == ALL, timeout=90, interval=2, what="브로커 3대 복귀")


def test_three_brokers_and_replicated_topic(cluster_admin, cluster_topic):
    assert alive_nodes(cluster_admin) == ALL
    name = cluster_topic(partitions=1)                                    # replication_factor=3
    leader, replicas, isr = isr_ids(cluster_admin, name)
    assert replicas == ALL and isr == ALL and leader in isr               # 리더 1 + 팔로워 2, 전부 동기화 상태
    cfg = next(iter(cluster_admin.describe_configs([ConfigResource(ConfigResource.Type.TOPIC, name)]).values())).result(timeout=15)
    assert cfg["min.insync.replicas"].value == "1"                        # 브로커 기본값 상속 (06장에서 2로 올린다)


def test_replication_factor_cannot_exceed_broker_count(cluster_admin):
    name = "learn-rf4"
    with pytest.raises(KafkaException) as e:
        cluster_admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=4)])[name].result(timeout=15)
    assert e.value.args[0].name() == "INVALID_REPLICATION_FACTOR"


def test_killing_the_leader_elects_a_new_one_from_isr(cluster_admin, cluster_topic, kill):
    name = cluster_topic(partitions=1)
    assert [e for e in produce(name, [b"before"]) if e] == []
    old_leader, _, _ = isr_ids(cluster_admin, name)
    kill(old_leader)                                                      # fencing 까지 약 10초 (broker.session.timeout.ms=9000)

    leader, _, isr = wait_for(lambda: quiet(lambda: isr_ids(cluster_admin, name)), timeout=60, interval=2, what="메타데이터")
    assert leader != old_leader and leader in isr and isr == sorted(set(ALL) - {old_leader})   # 남은 ISR 중 새 리더, ISR 2개
    assert [e for e in produce(name, [b"during"]) if e] == []             # 브로커 하나 죽어도 쓰기/읽기 계속
    assert read_all(name, 2) == [b"before", b"during"]

    docker("start", f"learn-kafka-{old_leader}")
    _, _, isr = wait_for(lambda: (s := quiet(lambda: isr_ids(cluster_admin, name))) and len(s[2]) == 3 and s,
                         timeout=90, interval=2, what="ISR 복구")
    assert isr == ALL
    assert isr_ids(cluster_admin, name)[0] == leader                      # 돌아와도 리더는 안 돌려받는다 (preferred leader 선출은 주기적/수동)
    assert read_all(name, 2) == [b"before", b"during"]


def test_rf1_topic_is_unavailable_when_its_only_broker_dies(cluster_admin, cluster_topic, kill):
    name = cluster_topic(partitions=1, replication=1)                      # 복제 없음
    assert [e for e in produce(name, [b"x"]) if e] == []
    leader, replicas, _ = isr_ids(cluster_admin, name)
    assert len(replicas) == 1
    kill(leader)
    assert wait_for(lambda: quiet(lambda: isr_ids(cluster_admin, name)), timeout=60, interval=2, what="메타데이터")[0] in (None, -1)   # 리더 없음
    errs = produce(name, [b"y"], **{"message.timeout.ms": 5000})
    assert errs and errs[0] is not None                                    # 리더가 없어 못 쓴다: RF=1 은 가용성이 없다
    assert errs[0].name() in ("_MSG_TIMED_OUT", "LEADER_NOT_AVAILABLE", "NOT_LEADER_OR_FOLLOWER")


def test_client_visible_controller_is_not_the_kraft_leader(cluster_admin):
    seen = {cluster_admin.describe_cluster(request_timeout=5).result(timeout=15).controller.id for _ in range(10)}
    assert len(seen) > 1                                                   # 호출마다 다른 브로커를 '컨트롤러' 라고 알려준다
    assert quorum_leader(1) in ALL                                         # 진짜 쿼럼 리더는 kafka-metadata-quorum.sh 로


def test_killing_the_kraft_leader_elects_a_new_one(cluster_admin, kill):
    old = quorum_leader(1)
    survivor = next(n for n in ALL if n != old)
    kill(old)
    def new_leader():
        l = quorum_leader(survivor)
        return l if l not in (old, None, -1) else None
    new = wait_for(new_leader, timeout=60, interval=2, what="새 쿼럼 리더")
    assert new != old and new in set(ALL) - {old}                         # 투표자 3 중 2 가 살아 있으면 새 리더가 뽑힌다
    assert alive_nodes(cluster_admin) == sorted(set(ALL) - {old})          # 그 사이 클러스터 메타데이터 서비스도 계속된다
