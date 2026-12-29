"""notes/05-streams-consumer-groups.md 의 증거: XGROUP, XREADGROUP > / 0, PEL·XACK·XPENDING, XCLAIM/XAUTOCLAIM 복구,
8.8 XNACK 와 8.4 XREADGROUP CLAIM, 8.2 XACKDEL/XTRIM 의 KEEPREF|DELREF|ACKED."""
import threading
import time

import pytest
import redis

from conftest import fresh


def test_group_create_offsets_and_lag(r, key):
    s = key("s")
    with pytest.raises(redis.ResponseError, match="requires the key to exist"):
        r.xgroup_create(s, "g", "$")
    assert r.xgroup_create(s, "g", "$", mkstream=True) and r.exists(s) and r.xlen(s) == 0   # MKSTREAM: 길이 0 스트림 생성
    with pytest.raises(redis.ResponseError, match="BUSYGROUP"):
        r.xgroup_create(s, "g", "$")
    ids = [r.xadd(s, {"i": i}) for i in range(5)]
    r.xgroup_create(s, "from-start", "0")                    # 0 = 전체 히스토리, $ = 생성 시점 이후
    r.xgroup_create(s, "from-mid", ids[1])                   # 임의 ID = 그 ID 다음부터
    g = {x["name"]: x for x in r.xinfo_groups(s)}
    assert g["g"]["last-delivered-id"] == "0-0" and g["g"]["lag"] == 5           # $ 로 만들었지만 그땐 비어 있었다
    assert g["from-start"]["lag"] == 5
    assert g["from-mid"]["entries-read"] is None and g["from-mid"]["lag"] is None   # 임의 ID 는 읽은 수를 모른다 → lag 도 NULL
    assert len(r.xreadgroup("from-mid", "c", {s: ">"})[0][1]) == 3
    assert r.xreadgroup("from-mid", "c", {s: ">"}) == []                        # 더 없으면 []
    g = {x["name"]: x for x in r.xinfo_groups(s)}
    assert g["from-mid"]["lag"] == 0 and g["from-mid"]["entries-read"] == 5 and g["from-mid"]["consumers"] == 1


def test_partition_within_group_fanout_across_groups(r, key):
    s = key("s")
    ids = [r.xadd(s, {"i": i}) for i in range(4)]
    r.xgroup_create(s, "g1", "0")
    r.xgroup_create(s, "g2", "0")
    a = [i for i, _ in r.xreadgroup("g1", "c1", {s: ">"}, count=2)[0][1]]
    b = [i for i, _ in r.xreadgroup("g1", "c2", {s: ">"}, count=2)[0][1]]
    assert a == ids[:2] and b == ids[2:]                                       # 같은 그룹: 서로 다른 메시지 (분배)
    assert [i for i, _ in r.xreadgroup("g2", "x", {s: ">"})[0][1]] == ids     # 다른 그룹: 전부 다시 (fan-out)
    assert [i for i, _ in r.xread({s: "0"})[0][1]] == ids                      # XREAD 는 그룹과 무관하게 전부
    # 소비자는 처음 보이면 자동 생성, 컨슈머 이름이 곧 소유자
    assert {c["name"]: c["pending"] for c in r.xinfo_consumers(s, "g1")} == {"c1": 2, "c2": 2}
    # 숫자 ID = 내 PEL 히스토리 (그 ID 보다 큰 것). 다시 받으면 delivery count 증가
    assert [i for i, _ in r.xreadgroup("g1", "c1", {s: "0"})[0][1]] == ids[:2]
    assert [i for i, _ in r.xreadgroup("g1", "c1", {s: ids[0]})[0][1]] == [ids[1]]
    assert r.xreadgroup("g1", "c1", {s: "0"}, count=1, noack=True)[0][1][0][0] == ids[0]   # 히스토리 읽기엔 NOACK 무시
    pel = {p["message_id"]: p for p in r.xpending_range(s, "g1", "-", "+", 10)}
    assert pel[ids[0]]["times_delivered"] == 3 and pel[ids[1]]["times_delivered"] == 3 and pel[ids[2]]["times_delivered"] == 1
    assert pel[ids[0]]["consumer"] == "c1" and pel[ids[2]]["consumer"] == "c2"
    # 블로킹: 대기 중인 두 소비자에게 메시지가 하나씩 간다 (XREAD 는 둘 다 받았다)
    got = {}

    def consumer(name):
        c = fresh()
        got[name] = c.xreadgroup("g1", name, {s: ">"}, count=1, block=5000)
        c.close()

    threads = [threading.Thread(target=consumer, args=(n,)) for n in ("b1", "b2")]
    for t in threads:
        t.start()
    time.sleep(0.3)
    new = [r.xadd(s, {"n": 1}), r.xadd(s, {"n": 2})]
    for t in threads:
        t.join()
    delivered = sorted(i for res in got.values() for i, _ in res[0][1])
    assert delivered == sorted(new) and all(len(res[0][1]) == 1 for res in got.values())


def test_ack_pending_and_noack(r, key):
    s = key("s")
    ids = [r.xadd(s, {"i": i}) for i in range(4)]
    r.xgroup_create(s, "g", "0")
    r.xreadgroup("g", "c1", {s: ">"}, count=3)
    summary = r.xpending(s, "g")
    assert summary == {"pending": 3, "min": ids[0], "max": ids[2], "consumers": [{"name": "c1", "pending": 3}]}
    assert r.xack(s, "g", ids[0], ids[0], ids[3], "9-9") == 1                  # 실제 PEL 에 있던 것만 센다 (중복/미전달/없음 제외)
    assert r.xpending(s, "g")["pending"] == 2
    time.sleep(0.25)
    assert [p["message_id"] for p in r.xpending_range(s, "g", "-", "+", 10, idle=200)] == ids[1:3]     # IDLE 필터
    assert r.xpending_range(s, "g", "-", "+", 10, idle=200, consumername="nobody") == []
    assert [p["message_id"] for p in r.xpending_range(s, "g", f"({ids[1]}", "+", 10)] == [ids[2]]      # ( 배타로 PEL 페이징
    assert r.xreadgroup("g", "c2", {s: ">"}, noack=True)[0][1][0][0] == ids[3]                        # NOACK: 읽자마자 ack 된 셈
    assert r.xpending(s, "g")["pending"] == 2 and r.xinfo_groups(s)[0]["last-delivered-id"] == ids[3]
    assert r.xinfo_consumers(s, "g")[1] == {"name": "c2", "pending": 0, "idle": pytest.approx(0, abs=50), "inactive": pytest.approx(0, abs=50)}


def test_claim_and_autoclaim_recover_from_dead_consumer(r, key):
    s = key("s")
    ids = [r.xadd(s, {"i": i}) for i in range(4)]
    r.xgroup_create(s, "g", "0")
    r.xreadgroup("g", "dead", {s: ">"})                                       # 4 개를 받고 죽었다
    time.sleep(0.3)
    assert r.xclaim(s, "g", "alive", 1000, [ids[0]]) == []                     # min-idle 1 초 안 지남 → 못 가져감
    assert r.xclaim(s, "g", "alive", 200, [ids[0]]) == [(ids[0], {"i": "0"})]
    assert r.xclaim(s, "g", "alive", 0, [ids[1]], justid=True) == [ids[1]]     # JUSTID 는 delivery count 안 올림
    assert r.xclaim(s, "g", "alive", 200, [ids[0]]) == []                      # 방금 claim 해서 idle 이 리셋됐다
    pel = {p["message_id"]: p for p in r.xpending_range(s, "g", "-", "+", 10)}
    assert pel[ids[0]]["times_delivered"] == 2 and pel[ids[1]]["times_delivered"] == 1
    assert pel[ids[0]]["consumer"] == pel[ids[1]]["consumer"] == "alive"
    # 삭제된 엔트리가 PEL 에 남으면: 히스토리 읽기엔 필드가 None, XAUTOCLAIM 은 PEL 에서 치우고 3 번째 요소로 알려 준다
    r.xdel(s, ids[2])
    assert r.xreadgroup("g", "dead", {s: "0"})[0][1] == [(ids[2], {}), (ids[3], {"i": "3"})]   # 와이어는 nil, redis-py 는 {}
    cursor, claimed, deleted = r.xautoclaim(s, "g", "alive", 0, "0-0", count=10)   # 바로 위 히스토리 읽기가 idle 을 리셋했으므로 0
    assert cursor == "0-0" and [i for i, _ in claimed] == [ids[0], ids[1], ids[3]] and deleted == [ids[2]]   # 자기 것도 다시 claim 됨
    assert r.xautoclaim(s, "g", "alive", 0, "0-0", justid=True) == [ids[0], ids[1], ids[3]]   # JUSTID 면 redis-py 는 ID 리스트만
    assert r.xpending(s, "g")["consumers"] == [{"name": "alive", "pending": 3}]
    assert {c["name"]: c["pending"] for c in r.xinfo_consumers(s, "g")} == {"dead": 0, "alive": 3}   # 소비자 dead 는 남는다
    # 커서 페이징: COUNT 1 씩
    cursor, claimed, _ = r.xautoclaim(s, "g", "alive2", 0, "0-0", count=1)
    assert cursor == ids[1] and [i for i, _ in claimed] == [ids[0]]
    # 삭제된 PEL 참조는 DELREF 로 한 번에 정리 (8.2)
    r.xreadgroup("g", "z", {s: ">"})
    r.xdel(s, ids[3])
    assert r.xdelex(s, ids[3], ref_policy="DELREF") == [-1] and ids[3] not in {p["message_id"] for p in r.xpending_range(s, "g", "-", "+", 10)}


def test_xnack_and_readgroup_claim(r, key):
    """8.8 XNACK: 소유권을 그룹에 되돌린다. 8.4 XREADGROUP CLAIM: 읽으면서 idle 메시지를 먼저 가져온다."""
    s = key("s")
    ids = [r.xadd(s, {"i": i}) for i in range(3)]
    r.xgroup_create(s, "g", "0")
    r.xreadgroup("g", "c1", {s: ">"})
    r.xreadgroup("g", "c1", {s: "0"})                                        # 전부 delivery 2
    assert r.xnack(s, "g", "FAIL", ids[0]) == 1 and r.xnack(s, "g", "SILENT", ids[1]) == 1 and r.xnack(s, "g", "FATAL", ids[2]) == 1
    assert r.xnack(s, "g", "FAIL", "9-9") == 0                                 # PEL 에 없으면 무시
    pel = {p["message_id"]: p for p in r.xpending_range(s, "g", "-", "+", 10)}
    assert all(p["consumer"] == "" and p["time_since_delivered"] == -1 for p in pel.values())   # 소유자 없음, idle -1
    assert pel[ids[0]]["times_delivered"] == 2 and pel[ids[1]]["times_delivered"] == 1 and pel[ids[2]]["times_delivered"] == 2 ** 63 - 1
    assert r.xinfo_stream(s, full=True)["groups"][0]["nacked-count"] == 3
    assert r.xinfo_consumers(s, "g")[0]["pending"] == 0                        # c1 의 PEL 에서는 빠졌다
    new = r.xadd(s, {"i": "new"})
    # CLAIM min-idle: NACK 된 것은 idle 0 이라 즉시, 그 다음 새 메시지. 가져온 항목은 (id, fields, idle, deliveries) 4-tuple
    got = r.xreadgroup("g", "c2", {s: ">"}, claim_min_idle_time=60_000, count=10)[0][1]
    assert [e[0] for e in got] == ids + [new]
    assert got[0][3] == 2 and got[0][2] > 10_000 and got[3][2:] == (0, 0)     # 4번째 = 이전 delivery 수, NACK 은 delivery time 0 → idle 이 epoch 만큼, 새 메시지는 (0, 0)
    assert {p["message_id"]: p["times_delivered"] for p in r.xpending_range(s, "g", "-", "+", 10)}[ids[0]] == 3   # claim 뒤 PEL 은 +1
    assert r.xinfo_stream(s, full=True)["groups"][0]["nacked-count"] == 0
    assert r.xreadgroup("g", "c3", {s: "0"}, claim_min_idle_time=0) == [[s, []]]   # 숫자 ID 면 CLAIM 무시


def test_xackdel_and_trim_reference_policies(r, key):
    """8.2: 그룹이 둘일 때 ACKED 는 모두 ack 한 것만 지우고, KEEPREF 는 PEL 참조를 남기며, DELREF 는 참조까지 지운다."""
    s = key("s")
    ids = [r.xadd(s, {"i": i}) for i in range(4)]
    r.xgroup_create(s, "g1", "0")
    r.xgroup_create(s, "g2", "0")
    r.xreadgroup("g1", "c", {s: ">"})
    r.xreadgroup("g2", "c", {s: ">"})
    assert r.xackdel(s, "g1", ids[0], ref_policy="ACKED") == [2]               # g1 은 ack, g2 가 아직 → 삭제 안 함
    assert r.xlen(s) == 4 and r.xpending(s, "g1")["pending"] == 3 and r.xpending(s, "g2")["pending"] == 4
    assert r.xackdel(s, "g2", ids[0], ref_policy="ACKED") == [1]               # 마지막 참조가 ack → 삭제
    assert r.xlen(s) == 3
    assert r.xackdel(s, "g1", ids[1], "9-9", ref_policy="KEEPREF") == [1, -1]   # 삭제하되 g2 의 PEL 참조는 남긴다
    assert ids[1] in {p["message_id"] for p in r.xpending_range(s, "g2", "-", "+", 10)}
    assert r.xreadgroup("g2", "c", {s: "0"})[0][1][0] == (ids[1], {})           # 매달린 참조 (nil 필드)
    assert r.xackdel(s, "g1", ids[2], ref_policy="DELREF") == [1]
    assert ids[2] not in {p["message_id"] for p in r.xpending_range(s, "g2", "-", "+", 10)}   # 모든 그룹의 PEL 에서 제거
    # XTRIM ACKED: 모두 ack 되지 않은 ids[3] 은 남는다. 결과 포함 ids[1] 매달린 것도 길이에 없음
    assert r.xtrim(s, maxlen=0, approximate=False, ref_policy="ACKED") == 0 and r.xlen(s) == 1
    r.xack(s, "g1", ids[3])
    r.xack(s, "g2", ids[3])
    assert r.xtrim(s, maxlen=0, approximate=False, ref_policy="ACKED") == 1 and r.xlen(s) == 0
    # 기본(KEEPREF) trim 은 PEL 을 무시하고 지운다 → 04장처럼 참조만 남는다
    more = [r.xadd(s, {"i": i}) for i in range(2)]
    r.xreadgroup("g1", "c", {s: ">"})
    assert r.xtrim(s, maxlen=0, approximate=False) == 2
    assert {p["message_id"] for p in r.xpending_range(s, "g1", "-", "+", 10)} >= set(more)


def test_group_management(r, key):
    s = key("s")
    ids = [r.xadd(s, {"i": i}) for i in range(3)]
    r.xgroup_create(s, "g", "0")
    r.xreadgroup("g", "c1", {s: ">"}, count=2)
    assert r.xgroup_createconsumer(s, "g", "c2") == 1 and r.xgroup_createconsumer(s, "g", "c2") == 0
    assert r.xgroup_delconsumer(s, "g", "c1") == 2                            # 반환값 = 버려진 pending 수 (ack 아님, 그냥 소멸)
    assert r.xpending(s, "g")["pending"] == 0 and [c["name"] for c in r.xinfo_consumers(s, "g")] == ["c2"]
    assert r.xreadgroup("g", "c2", {s: ">"})[0][1][0][0] == ids[2]            # 지워진 소비자의 메시지는 다시 안 온다
    assert r.xgroup_setid(s, "g", "0", entries_read=0)                        # 되감기 (재처리)
    assert r.xinfo_groups(s)[0]["last-delivered-id"] == "0-0"
    assert len(r.xreadgroup("g", "c2", {s: ">"})[0][1]) == 3
    assert r.xgroup_setid(s, "g", "$") and r.xinfo_groups(s)[0]["lag"] == 0
    assert r.xgroup_destroy(s, "g") and not r.xgroup_destroy(s, "g")          # 그룹 삭제: PEL/소비자 모두 소멸
    assert r.xinfo_groups(s) == [] and r.xlen(s) == 3
