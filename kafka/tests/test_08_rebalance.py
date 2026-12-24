"""notes/08-rebalance.md 의 증거. eager vs cooperative 리밸런스, static membership, max.poll.interval.ms 초과."""
import time

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from conftest import consumer_conf, producer_conf, wait_for


class Tracker:
    """리밸런스 콜백 기록. 각 항목은 (이벤트, 파티션 번호 집합)."""
    def __init__(self):
        self.events = []

    def on_assign(self, c, parts):
        self.events.append(("assign", {p.partition for p in parts}))

    def on_revoke(self, c, parts):
        self.events.append(("revoke", {p.partition for p in parts}))

    def on_lost(self, c, parts):
        self.events.append(("lost", {p.partition for p in parts}))

    def of(self, kind):
        return [ps for k, ps in self.events if k == kind]


def member(name, group, **conf):
    t = Tracker()
    c = Consumer(consumer_conf(group, **{"session.timeout.ms": 6000, "heartbeat.interval.ms": 2000, **conf}))
    c.subscribe([name], on_assign=t.on_assign, on_revoke=t.on_revoke, on_lost=t.on_lost)
    return c, t


def settle(consumers, total, timeout=30):
    """poll 을 돌려 리밸런스를 진행시키고, 전체 total 개가 할당되고 모든 멤버가 최소 1개씩 가질 때까지 기다린다."""
    def ok():
        for c in consumers:
            c.poll(0.2)
        parts = [c.assignment() for c in consumers]
        return parts if sum(map(len, parts)) == total and all(parts) else None
    return wait_for(ok, timeout=timeout, what=f"파티션 {total}개 할당")


def test_eager_rebalance_revokes_everything_from_everyone(topic):
    name = topic(partitions=4)
    group = f"learn-g-eager-{name[-8:]}"
    a, ta = member(name, group, **{"partition.assignment.strategy": "range"})
    settle([a], 4)
    assert ta.events == [("assign", {0, 1, 2, 3})]
    b, tb = member(name, group, **{"partition.assignment.strategy": "range"})
    settle([a, b], 4)
    assert ta.events[1] == ("revoke", {0, 1, 2, 3})                      # 새 멤버가 오면 A 는 전부 뺏겼다가
    assert ta.events[2][0] == "assign" and len(ta.events[2][1]) == 2      # 다시 2개를 받는다 (그 사이 A 는 아무것도 못 읽는다: stop-the-world)
    assert tb.events == [("assign", tb.events[0][1])] and len(tb.events[0][1]) == 2
    a.close(); b.close()


def test_cooperative_sticky_revokes_only_what_moves(topic):
    name = topic(partitions=4)
    group = f"learn-g-coop-{name[-8:]}"
    strategy = {"partition.assignment.strategy": "cooperative-sticky"}
    a, ta = member(name, group, **strategy)
    settle([a], 4)
    b, tb = member(name, group, **strategy)
    settle([a, b], 4)
    revoked = ta.of("revoke")
    assert len(revoked) == 1 and len(revoked[0]) == 2                     # 옮겨 갈 2개만 revoke, 나머지 2개는 계속 읽는다
    assert a.assignment() and {p.partition for p in a.assignment()} == {0, 1, 2, 3} - revoked[0]
    assert tb.of("assign") == [set(), revoked[0]]                         # B 는 1라운드에 빈 할당, A 가 내놓은 뒤 2라운드에 그 2개 (2단계 프로토콜)
    a.close(); b.close()


def test_static_membership_restart_does_not_rebalance_others(topic):
    name = topic(partitions=4)
    group = f"learn-g-static-{name[-8:]}"
    a, ta = member(name, group, **{"group.instance.id": "a"})
    b, tb = member(name, group, **{"group.instance.id": "b"})
    pa, pb = settle([a, b], 4)
    b_parts = {p.partition for p in pb}
    before = len(ta.events)                                               # (B 가 처음 합류할 때의 revoke 는 센다: 그건 정상 리밸런스)
    b.close()                                                             # static 멤버의 close 는 LeaveGroup 을 보내지 않는다
    time.sleep(1)
    a.poll(0.5)
    b2, tb2 = member(name, group, **{"group.instance.id": "b"})           # 같은 instance id 로 재시작 (session.timeout 6초 안에)
    settle([a, b2], 4)
    assert {p.partition for p in b2.assignment()} == b_parts              # 같은 파티션을 그대로 돌려받고
    assert ta.events[before:] == []                                       # A 는 B 의 재시작 동안 아무 콜백도 받지 않았다 (리밸런스 없음)
    a.close(); b2.close()


def test_exceeding_max_poll_interval_kicks_the_member(topic):
    name = topic(partitions=2)
    group = f"learn-g-mpi-{name[-8:]}"
    slow, ts = member(name, group, **{"max.poll.interval.ms": 7000})      # 7초 안에 poll 을 안 하면 "죽은 것" 으로 본다
    fast, tf = member(name, group)
    settle([slow, fast], 2)
    assert len(slow.assignment()) == 1 and len(fast.assignment()) == 1
    time.sleep(8.5)                                                       # slow 가 처리에 오래 걸린다 (poll 안 함). 하트비트는 백그라운드에서 계속 간다

    m = slow.poll(1)
    assert m is not None and m.error() is not None
    assert m.error().code() == KafkaError._MAX_POLL_EXCEEDED               # poll 이 에러 메시지로 알려 준다: "Application maximum poll interval exceeded"
    wait_for(lambda: slow.poll(0.5) is None and ts.of("lost"), timeout=10, what="on_lost 콜백")   # 콜백은 그다음 poll 에서 전달된다
    assert ts.of("revoke") == [] and ts.of("lost") == [{ts.events[0][1].pop()}]   # 파티션은 revoke 가 아니라 lost 로 빠졌다
    settle([slow, fast], 2)                                               # slow 는 다음 poll 에서 자동 재가입해 다시 나눠 갖는다
    assert len(slow.assignment()) == 1 and len(fast.assignment()) == 1
    slow.close(); fast.close()


def test_on_assign_can_override_the_starting_offset(topic):
    name = topic(partitions=1)
    p = Producer(producer_conf())
    for i in range(10):
        p.produce(name, value=f"{i}", partition=0)
    p.flush(5)

    def from_offset_7(c, parts):
        for tp in parts:
            tp.offset = 7
        c.assign(parts)                                                   # 콜백에서 직접 assign 하면 그 오프셋부터 (committed/auto.offset.reset 무시)

    c = Consumer(consumer_conf())
    c.subscribe([name], on_assign=from_offset_7)
    got = []
    deadline = time.monotonic() + 15
    while len(got) < 3 and time.monotonic() < deadline:
        m = c.poll(0.5)
        if m is not None and m.error() is None:
            got.append(m.value())
    assert got == [b"7", b"8", b"9"]
    c.close()
