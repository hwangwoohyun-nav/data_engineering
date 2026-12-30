"""notes/04-batch.md 의 증거: batch_read/batch_operate/batch_write/batch_remove 와 BatchRecords 의 레코드별 result,
필터 표현식(27), 부분 실패(-16 vs 레코드 코드), 같은 키 순서 비보장, 타임아웃(9/-15), 200 건 지연 비교, 서버 배치 통계."""
import time

import aerospike
import pytest
from aerospike import exception as ex
from aerospike_helpers import expressions as exp
from aerospike_helpers.batch import records as br
from aerospike_helpers.operations import operations as op

from conftest import MEM_NS, NS, ns_stats


def test_batch_read_returns_per_record_results(client, setname):
    s = setname("04")
    keys = [(NS, s, i) for i in range(5)]
    for i in range(3):
        client.put(keys[i], {"i": i, "j": -i})
    res = client.batch_read(keys)
    assert isinstance(res, br.BatchRecords) and res.result == 0                 # 전체 result 0 = 배치 자체는 성공
    assert [r.result for r in res.batch_records] == [0, 0, 0, 2, 2]               # 없는 키는 레코드별 2 (예외 아님)
    assert res.batch_records[0].record[2] == {"i": 0, "j": 0} and res.batch_records[3].record is None
    assert res.batch_records[0].key[:3] == keys[0] and len(res.batch_records[0].key[3]) == 20   # key 튜플 = (ns, set, 사용자 키, digest)
    assert [r.record[2] for r in client.batch_read(keys[:2], ["i"]).batch_records] == [{"i": 0}, {"i": 1}]   # bin 선택
    r = client.batch_read(keys[:1], []).batch_records[0]                           # 빈 bin 목록 = exists 처럼 meta 만
    assert r.record[1]["gen"] == 1 and len(r.record) == 2
    # 네임스페이스가 섞여도 된다. 없는 셋/키는 2
    res = client.batch_read([(NS, s, 0), (MEM_NS, s, 0)])
    assert [(r.key[0], r.result) for r in res.batch_records] == [(NS, 0), (MEM_NS, 2)]
    # respond_all_keys=False 면 못 찾은 키도 그대로 2 로 돌아온다 (SC/재시도 최적화 플래그일 뿐 결과 모양은 같다)
    assert [r.result for r in client.batch_read(keys[:4], policy={"respond_all_keys": False}).batch_records] == [0, 0, 0, 2]


def test_batch_operate_and_filter_expression(client, setname):
    s = setname("04")
    keys = [(NS, s, i) for i in range(5)]
    for i in range(5):
        client.put(keys[i], {"i": i})
    res = client.batch_operate(keys, [op.increment("i", 10), op.read("i")])        # 같은 연산 목록을 모든 키에
    assert [r.record[2]["i"] for r in res.batch_records] == [10, 11, 12, 13, 14]
    # 없는 키에 increment 는 레코드를 만든다. 쓰기 정책(ttl) 은 policy_batch_write
    r = client.batch_operate([(NS, s, "new")], [op.increment("c", 1), op.read("c")], policy_batch_write={"ttl": 50}).batch_records[0]
    assert r.record[2] == {"c": 1} and 45 <= r.record[1]["ttl"] <= 50
    assert client.batch_operate([(NS, s, "zzz")], [op.read("i")]).batch_records[0].result == 2   # 읽기만 있으면 없는 키는 2
    # 필터 표현식: 조건에 안 맞는 레코드는 27 FilteredOut (레코드별)
    res = client.batch_read(keys, policy={"expressions": exp.GT(exp.IntBin("i"), 12).compile()})
    assert [r.result for r in res.batch_records] == [27, 27, 27, 0, 0]
    assert ns_stats(client)["batch_sub_read_filtered_out"] != "0"
    # 같은 키를 두 번 넣으면 두 번 적용된다
    assert [r.record[2]["i"] for r in client.batch_operate([keys[0], keys[0]], [op.increment("i", 1), op.read("i")]).batch_records] == [11, 12]


def test_batch_write_mixed_and_partial_failure(client, setname):
    """batch_write 는 BatchRecords([Write/Read/Remove/Apply]) 로 레코드마다 다른 연산·정책을 준다. 트랜잭션이 아니다:
    하나가 실패해도 나머지는 적용되고, 전체 result 는 -16(BATCH_FAILED), 실패 레코드만 자기 코드를 갖는다."""
    s = setname("04")
    keys = [(NS, s, i) for i in range(5)]
    for i in range(3):
        client.put(keys[i], {"i": i})
    with pytest.raises(ex.ParamError, match="BatchRecords instance"):            # 평범한 list 는 안 받는다
        client.batch_write([br.Read(keys[0], [op.read("i")])])
    recs = br.BatchRecords([
        br.Write(keys[0], [op.write("w", 1), op.read("w")]),
        br.Read(keys[1], [op.read("i")]),
        br.Remove(keys[2]),
        br.Write(keys[4], [op.increment("i", 1)], policy={"exists": aerospike.POLICY_EXISTS_UPDATE}),   # 없는 키 UPDATE → 2
        br.Read(keys[3], None, read_all_bins=True),                                                      # 없는 키 → 2
    ])
    res = client.batch_write(recs)
    assert res is recs and res.result == 0                                        # 입력 객체가 그대로 채워져 돌아온다. "없음"(2) 은 배치 실패로 치지 않는다
    assert [(type(r).__name__, r.result) for r in res.batch_records] == [("Write", 0), ("Read", 0), ("Remove", 0), ("Write", 2), ("Read", 2)]
    assert res.batch_records[0].record[2] == {"w": 1} and res.batch_records[2].record[1]["gen"] == 0
    assert client.exists(keys[2])[1] is None and client.get(keys[0])[2] == {"i": 0, "w": 1}   # 성공한 것은 적용됨
    # gen 불일치 한 건 + 정상 한 건: 정상 건은 커밋된다 (부분 실패), 실패 건에 message/in_doubt
    client.put(keys[0], {"i": 0})
    res = client.batch_write(br.BatchRecords([
        br.Write(keys[0], [op.write("i", 100)], meta={"gen": 99}, policy={"gen": aerospike.POLICY_GEN_EQ}),
        br.Write(keys[1], [op.write("i", 100)], policy={"ttl": 100}),
    ]))
    assert res.result == -16
    a, b = res.batch_records
    assert a.result == 3 and a.message.endswith("AEROSPIKE_ERR_RECORD_GENERATION") and a.in_doubt is False
    assert b.result == 0 and client.get(keys[1])[2] == {"i": 100} and client.get(keys[1])[1]["ttl"] <= 100
    # 전부 성공이면 0, batch_remove 도 레코드별 코드
    assert client.batch_write(br.BatchRecords([br.Write((NS, s, f"w{i}"), [op.write("v", i)]) for i in range(300)])).result == 0
    assert [r.result for r in client.batch_remove(keys[:3]).batch_records] == [0, 0, 2]


def test_same_key_twice_in_one_batch_is_not_ordered(client, setname):
    """한 배치 안의 서브 트랜잭션은 병렬로 처리되므로 같은 키의 Write 뒤 Read 가 옛 값을 볼 수 있다. 최종 상태는 맞다."""
    k = (NS, setname("04"), "same")
    stale = 0
    for _ in range(100):
        client.put(k, {"i": 0})
        res = client.batch_write(br.BatchRecords([br.Write(k, [op.increment("i", 100)]), br.Read(k, [op.read("i")])]))
        assert res.result == 0 and client.get(k)[2] == {"i": 100}
        if res.batch_records[1].record[2]["i"] != 100:
            stale += 1
    assert 0 < stale < 100, f"stale={stale}: 순서가 보장된다면 0, 항상 역순이면 100 이어야 하는데 섞여 나온다"


def test_batch_timeout_marks_every_record(client, setname):
    s = setname("04")
    res = client.batch_read([(NS, s, f"t{i}") for i in range(3000)], policy={"total_timeout": 1})
    assert res.result == 9 and set(r.result for r in res.batch_records) <= {-15, 2, 9}   # 9 TIMEOUT, 레코드는 -15 NO_RESPONSE(응답 전 끊김)
    assert -15 in {r.result for r in res.batch_records}


def test_batch_is_much_faster_than_single_gets(client, setname):
    s = setname("04")
    keys = [(NS, s, f"k{i}") for i in range(200)]
    for k in keys:
        client.put(k, {"v": 1})
    t = time.perf_counter()
    for k in keys:
        client.get(k)
    single = time.perf_counter() - t
    t = time.perf_counter()
    res = client.batch_read(keys)
    batch = time.perf_counter() - t
    assert all(r.result == 0 for r in res.batch_records)
    assert batch * 3 < single, f"200 gets {single*1000:.1f}ms vs batch {batch*1000:.1f}ms"   # 왕복 200 → 1 (로컬에서도 3배 이상)
    st = ns_stats(client)
    assert int(st["batch_sub_read_success"]) >= 200                                           # 서버는 배치를 sub-transaction 으로 센다
