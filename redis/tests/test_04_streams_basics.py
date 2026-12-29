"""notes/04-streams-basics.md 의 증거: XADD ID 규칙, XRANGE/XREAD, 블로킹 fan-out, 매크로 노드와 trimming, XDEL/XDELEX, 8.6 IDMP."""
import threading
import time

import pytest
import redis

from conftest import fresh, unique


def test_xadd_ids_and_fields(r, key):
    s = key("s")
    i1 = r.xadd(s, {"b": "2", "a": "1"})
    i2 = r.xadd(s, {"a": "1"})
    ms1, seq1 = map(int, i1.split("-"))
    ms2, seq2 = map(int, i2.split("-"))
    assert abs(ms1 - time.time() * 1000) < 5000 and (ms2, seq2) > (ms1, seq1)   # <ms>-<seq>, 단조 증가
    assert r.type(s) == "stream" and r.object("encoding", s) == "stream"
    assert r.xrange(s)[0] == (i1, {"b": "2", "a": "1"})                  # 필드 순서 보존
    assert list(r.xrange(s)[0][1]) == ["b", "a"]
    # 명시적 ID: 마지막보다 커야 하고 0-0 은 불가. <ms>-* 는 시퀀스만 자동
    big = key("explicit")
    assert r.xadd(big, {"a": 1}, id="5-*") == "5-0" and r.xadd(big, {"a": 1}, id="5-*") == "5-1"
    assert r.xadd(big, {"a": 1}, id="7") == "7-0"                        # 시퀀스 생략 = 0
    with pytest.raises(redis.ResponseError, match="equal or smaller"):
        r.xadd(big, {"a": 1}, id="6-0")
    with pytest.raises(redis.ResponseError, match="greater than 0-0"):
        r.xadd(key("zero"), {"a": 1}, id="0-0")
    assert r.xadd(big, {"a": 1}).split("-")[0] != "7"                   # * 는 현재 시각(ms) 로 돌아간다 (7 보다 크므로)
    info = r.xinfo_stream(big)
    assert info["length"] == 4 and info["entries-added"] == 4 and info["radix-tree-keys"] == 1
    assert info["first-entry"][0] == "5-0" and info["last-generated-id"] == info["last-entry"][0]
    # NOMKSTREAM: 없는 스트림은 만들지 않는다
    none = key("none")
    assert r.xadd(none, {"a": 1}, nomkstream=True) is None and not r.exists(none)


def test_xrange_and_xrevrange(r, key):
    s = key("s")
    ids = [r.xadd(s, {"i": i}, id=f"{i}-0") for i in range(1, 11)]
    assert [i for i, _ in r.xrange(s, "-", "+")] == ids                 # - + 는 최소/최대
    assert [i for i, _ in r.xrange(s, "3", "5")] == ["3-0", "4-0", "5-0"]      # ms 만 주면 seq 0 / 끝은 최대 seq
    assert [i for i, _ in r.xrange(s, "(3-0", "+", count=2)] == ["4-0", "5-0"]   # ( 는 배타, COUNT 로 페이징
    assert [i for i, _ in r.xrevrange(s, "+", "-", count=2)] == ["10-0", "9-0"]
    assert r.xrevrange(s, "+", "-", count=1)[0][1] == {"i": "10"}
    assert r.xlen(s) == 10 and r.xlen(unique("nokey")) == 0
    page, last = [], "0-0"
    while True:
        batch = r.xrange(s, f"({last}", "+", count=3)
        if not batch:
            break
        page += batch
        last = batch[-1][0]
    assert [i for i, _ in page] == ids                                  # 배타 커서로 중복 없이 전체 순회


def test_xread_blocking_fans_out_to_every_reader(r, key):
    s = key("s")
    first = r.xadd(s, {"n": "1"})
    assert r.xread({s: "0"}) == [[s, [(first, {"n": "1"})]]]           # 0 = 처음부터
    assert r.xread({s: first}) == []                                     # 마지막으로 본 ID 보다 큰 것만
    assert r.xread({s: "$"}) == []                                       # $ = 지금 이후 (블로킹 첫 호출용)
    assert r.xread({s: "+"}) == [[s, [(first, {"n": "1"})]]]            # 7.4 + = 마지막 엔트리 하나
    assert r.xread({s: "$"}, block=200) == []                            # 타임아웃이면 nil (redis-py 는 [] 로 바꾼다)
    got = {}

    def reader(name):
        c = fresh()
        got[name] = c.xread({s: "$"}, block=5000)
        c.close()

    threads = [threading.Thread(target=reader, args=(n,)) for n in ("c1", "c2")]
    for t in threads:
        t.start()
    time.sleep(0.3)
    new = r.xadd(s, {"n": "2"})
    for t in threads:
        t.join()
    assert got["c1"] == got["c2"] == [[s, [(new, {"n": "2"})]]]        # 리스트 BLPOP 과 달리 모두에게 전달된다
    # 8.10 MAXCOUNT/MAXSIZE: 여러 스트림에 걸친 누적 상한 (COUNT 는 스트림별)
    a, b = key("a"), key("b")
    for i in range(5):
        r.xadd(a, {"i": i})
        r.xadd(b, {"i": i})
    assert [(k, len(v)) for k, v in r.xread({a: "0", b: "0"}, count=3)] == [(a, 3), (b, 3)]
    assert [(k, len(v)) for k, v in r.xread({a: "0", b: "0"}, count=3, max_count=4)] == [(a, 3), (b, 1)]
    assert [(k, len(v)) for k, v in r.xread({a: "0", b: "0"}, max_count=7)] == [(a, 5), (b, 2)]
    with pytest.raises(redis.DataError):
        r.xread({a: "0"}, count=5, max_count=2)                          # MAXCOUNT ≥ COUNT (redis-py 가 먼저 거른다)
    big = r.xadd(a, {"blob": "x" * 5000})
    res = r.xread({a: "0", b: "0"}, max_size=100)
    assert len(res) == 1 and 1 <= len(res[0][1]) < 5                     # 바이트 예산으로 잘린다
    assert r.xread({a: f"({big}"[1:] if False else r.xrange(a, count=5)[-1][0]}, max_size=50)[0][1][0][0] == big   # 한 건은 항상 준다


def test_macro_nodes_and_trimming(r, key):
    assert r.config_get("stream-node-max-entries")["stream-node-max-entries"] == "100"
    s = key("s")
    for _ in range(350):
        r.xadd(s, {"f": "v" * 10})
    info = r.xinfo_stream(s)
    assert info["radix-tree-keys"] == 4                                  # 100/100/100/50 → 매크로 노드(listpack) 4 개
    assert r.xtrim(s, maxlen=100, approximate=True) == 200 and r.xlen(s) == 150   # ~ 는 노드 통째로만 지운다
    assert r.xtrim(s, maxlen=100, approximate=False) == 50 and r.xlen(s) == 100   # = 는 정확히
    assert r.xinfo_stream(s)["entries-added"] == 350                     # 평생 추가 수는 유지
    mid = r.xrange(s, count=60)[-1][0]
    assert r.xtrim(s, minid=mid, approximate=False) == 59 and r.xrange(s, count=1)[0][0] == mid   # MINID: mid 이상만 남김
    # XADD 에 붙이는 cap: redis-py 기본은 approximate=True
    capped = key("cap")
    for i in range(250):
        r.xadd(capped, {"i": i}, maxlen=100)
    assert 100 <= r.xlen(capped) < 250
    r.xadd(capped, {"i": "x"}, maxlen=10, approximate=False)
    assert r.xlen(capped) == 10
    assert r.xtrim(capped, maxlen=0, approximate=False) == 10 and r.xlen(capped) == 0 and r.exists(capped)   # 길이 0 스트림은 남는다
    last = r.xinfo_stream(capped)["last-generated-id"]
    new = r.xadd(capped, {"i": 1}, id=f"{last.split('-')[0]}-*")
    assert tuple(map(int, new.split("-"))) > tuple(map(int, last.split("-")))   # 비어도 last-generated-id 를 기억해 ID 는 계속 증가 (수치 비교)


def test_xdel_marks_until_node_is_empty(r, key):
    s = key("s")
    ids = [r.xadd(s, {"f": "v" * 10}) for _ in range(200)]
    before = r.memory_usage(s)
    assert r.xdel(s, *ids[25:75]) == 50 and r.xlen(s) == 150
    assert r.memory_usage(s) == before and r.xinfo_stream(s)["radix-tree-keys"] == 2   # 삭제 표시만, 메모리 그대로
    assert r.xdel(s, *ids[:25], *ids[75:100]) == 50
    assert r.memory_usage(s) < before and r.xinfo_stream(s)["radix-tree-keys"] == 1    # 노드가 비면 해제
    info = r.xinfo_stream(s)
    assert info["max-deleted-entry-id"] == ids[99] and info["entries-added"] == 200 and info["length"] == 100
    assert r.xdel(s, ids[0], "999999999999999-0") == 0                   # 없는 ID 는 세지 않음
    # 8.2 XDELEX: ID 별 코드 (-1 없음, 1 삭제). 그룹이 없으면 ACKED 도 그냥 지운다
    assert r.xdelex(s, ids[100], "9-9", ref_policy="KEEPREF") == [1, -1]
    assert r.xdelex(s, ids[101], ref_policy="ACKED") == [1]
    assert r.xdelex(s, ids[102], ref_policy="DELREF") == [1]
    assert r.xlen(s) == 97


def test_idempotent_producer_idmp(r, key):
    """8.6: XADD IDMP pid iid / IDMPAUTO pid. 같은 (pid, iid) 는 원래 엔트리 ID 를 돌려주고 추가하지 않는다."""
    s = key("s")
    a = r.xadd(s, {"order": "1"}, idmp=("svc-a", "tx-1"))
    assert r.xadd(s, {"order": "1-retry"}, idmp=("svc-a", "tx-1")) == a      # 내용이 달라도 iid 가 같으면 중복
    assert r.xadd(s, {"order": "1"}, idmp=("svc-b", "tx-1")) != a            # pid 가 다르면 독립
    auto = r.xadd(s, {"order": "2"}, idmpauto="svc-a")
    assert r.xadd(s, {"order": "2"}, idmpauto="svc-a") == auto                # IDMPAUTO: 내용 해시가 iid
    assert r.xadd(s, {"order": "3"}, idmpauto="svc-a") != auto
    info = r.xinfo_stream(s)
    assert info["pids-tracked"] == 2 and info["iids-added"] == 4 and info["iids-duplicates"] == 2   # added 는 새 iid 만
    assert info["idmp-duration"] == 100 and info["idmp-maxsize"] == 100     # stream-idmp-duration/maxsize 서버 기본
    assert r.xlen(s) == 4
    with pytest.raises(redis.DataError, match="only be used with id"):
        r.xadd(s, {"a": 1}, id="9999999999999-0", idmp=("svc-a", "x"))      # 명시적 ID 와는 못 쓴다 (redis-py 가 먼저 거른다)
    with pytest.raises(redis.ResponseError):
        r.execute_command("XADD", s, "IDMP", "svc-a", "x", "9999999999999-0", "a", 1)   # 서버도 거부
    # XCFGSET: 바꾸면 그 키의 IDMP 맵이 비워진다. MAXSIZE 는 pid 당 상한(오래된 iid 부터 제거), DURATION 은 초
    assert r.execute_command("XCFGSET", s, "IDMP-DURATION", 1, "IDMP-MAXSIZE", 2) == "OK"
    assert r.xinfo_stream(s)["iids-tracked"] == 0
    assert r.xadd(s, {"order": "1"}, idmp=("svc-a", "tx-1")) != a            # 맵이 비어 다시 추가된다
    k1 = r.xadd(s, {"o": 1}, idmp=("svc-c", "k1"))
    r.xadd(s, {"o": 2}, idmp=("svc-c", "k2"))
    r.xadd(s, {"o": 3}, idmp=("svc-c", "k3"))                                 # maxsize 2 → k1 이 밀려난다
    assert r.xadd(s, {"o": 1}, idmp=("svc-c", "k1")) != k1
    k9 = r.xadd(s, {"o": 9}, idmp=("svc-d", "k9"))
    assert r.xadd(s, {"o": 9}, idmp=("svc-d", "k9")) == k9
    time.sleep(2.5)
    assert r.xadd(s, {"o": 9}, idmp=("svc-d", "k9")) != k9                    # DURATION 1초가 지나면 중복으로 안 본다
