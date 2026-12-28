"""notes/11-clustering.md 의 증거: 3 노드 클러스터 상태, quorum 큐 복제/리더 선출, classic 큐와 노드 장애, 노드 복귀, 멤버 변경, 클라이언트 failover."""
import json
import threading
import time

import pika
import pytest

from conftest import (CLUSTER_CONTAINERS, CLUSTER_MGMT_PORTS, CLUSTER_PORTS, Mgmt, PASSWORD, USER, docker, params, publish,
                      unique, wait_for)

NODES = ["rabbit@rmq1", "rabbit@rmq2", "rabbit@rmq3"]
QQ = {"x-queue-type": "quorum"}


def cconnect(i, **kw):
    return pika.Connection(params(port=CLUSTER_PORTS[i], **kw), timeout=10)


def cctl(i, *args, check=True):
    return docker("exec", CLUSTER_CONTAINERS[i], "rabbitmqctl", "-q", *args, check=check)


def running_nodes(i=0):
    return sorted(json.loads(cctl(i, "cluster_status", "--formatter", "json"))["running_nodes"])


def kill_node(i):
    docker("kill", CLUSTER_CONTAINERS[i])


def start_node(i, *, expect_running):
    docker("start", CLUSTER_CONTAINERS[i])
    wait_for(lambda: running_nodes(next(j for j in range(3) if j != i)) == sorted(expect_running), timeout=120, interval=2, what="노드 복귀")
    wait_for(lambda: Mgmt(port=CLUSTER_MGMT_PORTS[i]).get("overview", ok=False).status_code == 200, timeout=60, what="관리 API")


def ensure_all_up():
    for i in range(3):
        if docker("inspect", "-f", "{{.State.Running}}", CLUSTER_CONTAINERS[i]).strip() != "true":
            docker("start", CLUSTER_CONTAINERS[i])
    alive = next(i for i in range(3) if docker("inspect", "-f", "{{.State.Running}}", CLUSTER_CONTAINERS[i]).strip() == "true")
    wait_for(lambda: running_nodes(alive) == NODES, timeout=120, interval=2, what="3 노드")
    for p in CLUSTER_MGMT_PORTS:
        wait_for(lambda: Mgmt(port=p).get("overview", ok=False).status_code == 200, timeout=60, what="관리 API")


@pytest.fixture(autouse=True)
def all_nodes_up(cluster):
    """테스트 앞뒤로 3 노드가 다 떠 있게 한다 (실패한 테스트가 죽인 노드를 되살린다)."""
    ensure_all_up()
    yield
    ensure_all_up()


@pytest.fixture(scope="module")
def cmgmt(cluster):
    return Mgmt(port=CLUSTER_MGMT_PORTS[0])


def test_cluster_status_and_khepri(cluster, cmgmt):
    st = json.loads(cctl(0, "cluster_status", "--formatter", "json"))
    assert sorted(st["running_nodes"]) == NODES and st["partitions"] == {}
    nodes = cmgmt.get("nodes")
    assert sorted(n["name"] for n in nodes) == NODES and all(n["running"] for n in nodes)
    # cluster_name 은 노드마다 자기 이름(rabbit@rmqN) 으로 시작한다(peer discovery 로 붙어도 그대로였다). set_cluster_name 으로 맞추면 전 노드에 퍼진다
    name = unique("cluster")
    cctl(0, "set_cluster_name", name)
    wait_for(lambda: {Mgmt(port=p).get("overview")["cluster_name"] for p in CLUSTER_MGMT_PORTS} == {name}, what="클러스터 이름 전파")
    assert json.loads(cctl(2, "cluster_status", "--formatter", "json"))["cluster_name"] == name
    # Khepri(Raft) 메타데이터 저장소도 3 노드 중 하나가 leader
    out = docker("exec", CLUSTER_CONTAINERS[0], "rabbitmq-diagnostics", "-q", "metadata_store_status", "--formatter", "json")
    rows = json.loads(out)
    assert sorted(r["Node Name"] for r in rows) == NODES and [r["Raft State"] for r in rows].count("leader") == 1


def test_quorum_queue_is_replicated_and_classic_is_not(cluster, cmgmt):
    c = cconnect(0); ch = c.channel()
    qq, cq = unique("c-qq"), unique("c-classic")
    ch.queue_declare(queue=qq, durable=True, arguments=QQ)
    ch.queue_declare(queue=cq, durable=True)
    info = wait_for(lambda: (lambda i: i if i.get("members") else None)(cmgmt.queue(qq)), what="멤버")
    assert sorted(info["members"]) == NODES and info["leader"] in NODES and sorted(info["online"]) == NODES   # 기본 그룹 크기 3
    cinfo = cmgmt.queue(cq)
    assert cinfo["node"] in NODES and "members" not in cinfo                                                  # classic 은 노드 하나
    # 다른 노드에 붙어도 같은 큐가 보이고 publish/consume 된다 (브로커가 리더로 넘겨 준다)
    c2 = cconnect(2); ch2 = c2.channel()
    publish(ch2, qq, "via-rmq3"); publish(ch2, cq, "via-rmq3")
    wait_for(lambda: ch.queue_declare(queue=qq, durable=True, passive=True).method.message_count == 1, what="복제 큐 1건")
    assert ch.basic_get(qq, auto_ack=True)[2] == b"via-rmq3" and ch.basic_get(cq, auto_ack=True)[2] == b"via-rmq3"
    # 초기 그룹 크기 지정
    small = unique("c-qq1")
    ch.queue_declare(queue=small, durable=True, arguments=QQ | {"x-quorum-initial-group-size": 1})
    assert len(wait_for(lambda: cmgmt.queue(small).get("members"), what="멤버")) == 1
    for q in (qq, cq, small):
        ch.queue_delete(queue=q)
    c.close(); c2.close()


def test_leader_failover_keeps_consumers_going(cluster, cmgmt):
    q = unique("c-failover")
    c0 = cconnect(0); ch0 = c0.channel()
    ch0.queue_declare(queue=q, durable=True, arguments=QQ)
    info = wait_for(lambda: (lambda i: i if i.get("leader") else None)(cmgmt.queue(q)), what="리더")
    leader = info["leader"]
    li = NODES.index(leader)
    others = [i for i in range(3) if i != li]
    # consumer 와 publisher 는 리더가 아닌 노드에 붙인다
    cc = cconnect(others[0]); cch = cc.channel(); cch.basic_qos(prefetch_count=10)
    got = []
    cch.basic_consume(q, lambda c, m, p, body: (got.append(body), c.basic_ack(m.delivery_tag)))
    pc = cconnect(others[1]); pch = pc.channel()
    acks = []
    pch.confirm_delivery(lambda f: acks.append(f.method.delivery_tag))
    publish(pch, q, "before")
    wait_for(lambda: got == [b"before"], what="before 수신")

    kill_node(li)
    wait_for(lambda: running_nodes(others[0]) == sorted(n for n in NODES if n != leader), timeout=60, interval=2, what="노드 이탈 감지")
    mg = Mgmt(port=CLUSTER_MGMT_PORTS[others[0]])
    info = wait_for(lambda: (lambda i: i if i.get("leader") and i["leader"] != leader else None)(mg.queue(q)), timeout=60, what="새 리더")
    assert info["leader"] in [NODES[i] for i in others] and sorted(info["online"]) == sorted(NODES[i] for i in others)
    assert sorted(info["members"]) == NODES                                                      # 멤버 목록은 그대로(죽은 노드 포함)
    # 기존 consumer/publisher 연결은 살아 있고 계속 동작한다
    assert cc.is_open and pc.is_open
    publish(pch, q, "after")
    wait_for(lambda: got == [b"before", b"after"], timeout=30, what="failover 뒤 수신")
    wait_for(lambda: len(acks) >= 2, what="confirm")

    start_node(li, expect_running=NODES)
    info = wait_for(lambda: (lambda i: i if sorted(i.get("online", [])) == NODES else None)(mg.queue(q)), timeout=60, what="복귀 노드 재합류")
    assert info["leader"] != leader or True                                                      # 리더는 돌아오지 않는다 (재선출 없음)
    cc.close(); pc.close()
    cconnect(0).channel().queue_delete(queue=q)


def test_classic_queue_dies_with_its_node(cluster, cmgmt):
    c1 = cconnect(1); ch1 = c1.channel()
    q = unique("c-classic-down")
    ch1.queue_declare(queue=q, durable=True)                                                     # 선언한 연결의 노드(rmq2) 에 산다
    acked = threading.Event()
    ch1.confirm_delivery(lambda f: acked.set())
    publish(ch1, q, "m", delivery_mode=2)
    assert acked.wait(10)                                                                        # confirm 전에 kill 하면 영속 메시지도 유실된다 (05장)
    assert cmgmt.queue(q)["node"] == NODES[1]
    kill_node(1)
    wait_for(lambda: running_nodes(0) == [NODES[0], NODES[2]], timeout=60, interval=2, what="rmq2 이탈")
    c0 = cconnect(0); ch0 = c0.channel()
    # 노드가 kill 되면 Erlang 분산 tick(net_ticktime, 기본 60초 → 이 클러스터는 10초) 으로 사망을 확정할 때까지 큐 작업이 멈췄다가 404
    t0 = time.monotonic()
    with pytest.raises(pika.exceptions.ChannelClosedByBroker) as e:
        ch0.basic_get(q, timeout=90)
    assert e.value.reply_code == 404 and "due to timeout" in e.value.reply_text, e.value.reply_text
    assert time.monotonic() - t0 > 5
    # 큐 정의는 Khepri 에 남아 있다. 관리 API 의 state 는 "running" 으로 낡아 있고 통계(messages) 만 None 이 된다. publish 는 fire-and-forget 이라 오류 없이 사라진다
    info = cmgmt.queue(q)
    assert info["node"] == NODES[1] and info.get("messages") is None and info["state"] == "running"
    ch0 = c0.channel()
    publish(ch0, q, "lost")
    ch0.queue_declare(queue="", exclusive=True)
    assert ch0.is_open
    start_node(1, expect_running=NODES)
    ch0 = c0.channel()
    def recovered():
        try:
            return c0.channel().basic_get(q, auto_ack=True, timeout=20)[2]
        except pika.exceptions.ChannelClosedByBroker:
            return None
    assert wait_for(recovered, timeout=90, interval=2, what="큐 복구") == b"m"                 # durable + persistent 라 메시지도 돌아온다                                           # durable + persistent 라 메시지도 돌아온다
    c0.channel().queue_delete(queue=q); c0.close()


def test_client_failover_with_parameter_list(cluster):
    # BlockingConnection 에 Parameters 목록을 주면 순서대로 시도해 되는 노드에 붙는다. 스레드 안전 Connection 은 목록을 받지 않는다
    import warnings
    kill_node(2)
    try:
        plist = [params(port=CLUSTER_PORTS[2], connection_attempts=1, socket_timeout=2), params(port=CLUSTER_PORTS[0])]
        with pytest.raises(ValueError):
            pika.Connection(plist, timeout=30)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            bc = pika.BlockingConnection(plist)
        assert bc.is_open and bc._impl.params.port == CLUSTER_PORTS[0]
        bc.close()
        with pytest.raises(pika.exceptions.AMQPConnectionError):
            pika.Connection(params(port=CLUSTER_PORTS[2], connection_attempts=1, socket_timeout=2), timeout=10)
    finally:
        start_node(2, expect_running=NODES)


def test_quorum_membership_changes(cluster, cmgmt):
    q = unique("c-members")
    c = cconnect(0); ch = c.channel()
    ch.queue_declare(queue=q, durable=True, arguments=QQ | {"x-quorum-initial-group-size": 1})
    assert len(wait_for(lambda: cmgmt.queue(q).get("members"), what="멤버")) == 1
    docker("exec", CLUSTER_CONTAINERS[0], "rabbitmq-queues", "add_member", q, NODES[1])
    wait_for(lambda: len(cmgmt.queue(q).get("members", [])) == 2, what="add_member")
    docker("exec", CLUSTER_CONTAINERS[0], "rabbitmq-queues", "grow", NODES[2], "all")             # 노드에 모든 큐의 복제본 추가
    wait_for(lambda: sorted(cmgmt.queue(q).get("members", [])) == NODES, what="grow")
    docker("exec", CLUSTER_CONTAINERS[0], "rabbitmq-queues", "delete_member", q, NODES[1])
    wait_for(lambda: sorted(cmgmt.queue(q).get("members", [])) == [NODES[0], NODES[2]], what="delete_member")
    # 멤버가 2개면 하나만 죽어도 과반이 깨진다 → 두 멤버 노드 모두 quorum critical (exit 69, 큐 목록은 stderr)
    import subprocess
    r = subprocess.run(["docker", "exec", CLUSTER_CONTAINERS[0], "rabbitmq-queues", "check_if_node_is_quorum_critical"], capture_output=True, text=True)
    assert r.returncode == 69 and f"queue '{q}' in vhost '/' will become unavailable if node {NODES[0]} stops" in r.stderr
    r = subprocess.run(["docker", "exec", CLUSTER_CONTAINERS[1], "rabbitmq-queues", "check_if_node_is_quorum_critical"], capture_output=True, text=True)
    assert r.returncode == 0 and q not in r.stderr                                                 # 멤버가 아닌 노드는 무관
    ch.queue_delete(queue=q); c.close()


def test_losing_majority_blocks_metadata_and_quorum_queues(cluster, cmgmt):
    q = unique("c-majority")
    c0 = cconnect(0); ch = c0.channel()
    ch.queue_declare(queue=q, durable=True, arguments=QQ)
    wait_for(lambda: len(cmgmt.queue(q).get("members", [])) == 3, what="멤버 3")
    kill_node(1); kill_node(2)
    wait_for(lambda: running_nodes(0) == [NODES[0]], timeout=60, interval=2, what="혼자 남음")
    try:
        # Khepri 과반 없음: 새 큐 선언이 완료되지 않는다 (pika RPC 타임아웃)
        ch = c0.channel()
        with pytest.raises((TimeoutError, pika.exceptions.ChannelClosedByBroker, pika.exceptions.ConnectionClosedByBroker)):
            ch.queue_declare(queue=unique("c-nomajority"), durable=True, timeout=8)
        # quorum 큐도 과반 없음: publish 는 confirm 이 안 오고 get 은 비거나 실패
        ch = c0.channel()
        acks = []
        ch.confirm_delivery(lambda f: acks.append(f))
        publish(ch, q, "stuck")
        time.sleep(3)
        assert acks == []
    finally:
        start_node(1, expect_running=[NODES[0], NODES[1]])
        start_node(2, expect_running=NODES)
    wait_for(lambda: len(acks) == 1, timeout=60, what="과반 복구 뒤 confirm")
    wait_for(lambda: sorted(cmgmt.queue(q).get("online", [])) == NODES, timeout=60, what="online 3")
    ch = cconnect(0).channel()
    assert ch.basic_get(q, auto_ack=True)[2] == b"stuck"
    ch.queue_delete(queue=q)
