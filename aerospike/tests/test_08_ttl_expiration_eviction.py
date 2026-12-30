"""notes/08-ttl-expiration-eviction.md 의 증거: TTL 은 write policy 로(meta 는 무시), 만료 읽기 2 → nsup 가 지움(expired_objects), 셋 default-ttl,
read-touch(policy/set-config), apply-ttl-reductions(8.1), nsup-period 0 이면 TTL 쓰기 22, 셋 stop-writes-count 22,
eviction(evict-used-pct, 짧은 TTL 부터, TTL 0 과 disable-eviction 셋은 제외, 전부 지워야 하면 안 지움, evict-tenths-pct), stop-writes 8(읽기/삭제는 됨)."""
import time

import aerospike
import pytest
from aerospike import exception as ex
from aerospike_helpers.operations import operations as op

from conftest import MEM_NS, NS, info, ns_stats, set_stats, wait_for

NEVER = 4294967295


def cfg(client, ns, **kv):
    """set-config 는 한 호출에 키 하나만 반영된다(둘째 키는 조용히 무시) → 키마다 호출."""
    for k, v in kv.items():
        assert info(client, f"set-config:context=namespace;id={ns};{k}={v}") == "ok"


def set_cfg(client, ns, set_name, **kv):
    for k, v in kv.items():
        assert info(client, f"set-config:context=namespace;id={ns};set={set_name};{k}={v}") == "ok"


def test_set_config_applies_only_first_key(client):
    cfg(client, MEM_NS, **{"evict-tenths-pct": "5"})
    assert info(client, "set-config:context=namespace;id=mem;evict-tenths-pct=7;nsup-threads=2") == "ok"
    conf = dict(x.split("=", 1) for x in info(client, "get-config:context=namespace;id=mem").split(";"))
    assert conf["evict-tenths-pct"] == "7" and conf["nsup-threads"] == "1"                     # 둘째 키는 무시되는데 응답은 ok
    cfg(client, MEM_NS, **{"evict-tenths-pct": "5"})


def test_ttl_expiration_and_nsup(client, setname):
    s = setname("08")
    k = (NS, s, "e")
    client.put(k, {"a": 1}, meta={"ttl": 2})
    assert client.get(k)[1]["ttl"] == NEVER                                                   # 클라이언트 20: meta 의 ttl 은 조용히 무시된다
    client.put(k, {"a": 1}, policy={"ttl": 2})
    assert client.get(k)[1]["ttl"] == 2                                                       # 남은 초. void-time 은 초 단위라 실제 수명은 2~3 초
    before = int(ns_stats(client)["expired_objects"])
    time.sleep(3.2)
    with pytest.raises(ex.RecordNotFound):                                                      # nsup 가 지우기 전이라도 읽기는 void-time 을 보고 2 를 준다
        client.get(k)
    wait_for(lambda: set_stats(client, NS, s)["objects"] == "0", timeout=15, what="nsup expire")   # nsup-period 5 초마다 인덱스를 돌며 삭제
    assert int(ns_stats(client)["expired_objects"]) > before
    client.put(k, {"a": 2})
    assert client.get(k)[1] == {"ttl": NEVER, "gen": 1}                                          # 만료 뒤 다시 쓰면 새 레코드(gen 1)
    # TTL 특수값: -1 never, -2 don't update(갱신 때 남은 TTL 유지), 0 namespace default(-3 는 클라이언트 정책 기본값)
    assert (aerospike.TTL_NEVER_EXPIRE, aerospike.TTL_DONT_UPDATE, aerospike.TTL_NAMESPACE_DEFAULT, aerospike.TTL_CLIENT_DEFAULT) == (2**32 - 1, 2**32 - 2, 0, 2**32 - 3)   # 부호 없는 32비트 (-1, -2, 0, -3)
    client.put(k, {"a": 3}, policy={"ttl": 100})
    client.put(k, {"a": 4}, policy={"ttl": aerospike.TTL_DONT_UPDATE})
    assert 98 <= client.get(k)[1]["ttl"] <= 100
    client.operate(k, [op.touch()], policy={"ttl": 300})                                        # touch 는 bin 을 안 바꾸고 TTL 만 다시 건다
    assert client.get(k)[1]["ttl"] == 300
    # 셋 단위 default-ttl 이 네임스페이스(0) 보다 우선한다
    set_cfg(client, NS, s, **{"default-ttl": "7"})
    try:
        client.put((NS, s, "d"), {"a": 1})
        assert client.get((NS, s, "d"))[1]["ttl"] == 7
    finally:
        set_cfg(client, NS, s, **{"default-ttl": "0"})


def test_read_touch_and_ttl_reductions(client, setname):
    s = setname("08")
    k = (NS, s, "touch")
    client.put(k, {"a": 1}, policy={"ttl": 10})
    assert client.get(k, policy={"read_touch_ttl_percent": 50})[1]["ttl"] == 10               # 남은 비율이 50% 넘으면 touch 안 함
    time.sleep(6)
    assert client.get(k, policy={"read_touch_ttl_percent": 50})[1]["ttl"] <= 4                # 남은 비율 < 50% → 읽으면서 touch (응답은 touch 전 값)
    assert client.get(k)[1]["ttl"] == 10                                                      # 원래 TTL(10) 로 되살아난다
    # 셋 기본값 default-read-touch-ttl-pct=100 이면 모든 읽기가 touch
    set_cfg(client, NS, s, **{"default-read-touch-ttl-pct": "100"})
    try:
        time.sleep(1.2)
        assert client.get(k)[1]["ttl"] <= 9 and client.get(k)[1]["ttl"] == 10
    finally:
        set_cfg(client, NS, s, **{"default-read-touch-ttl-pct": "0"})
    # 8.1 apply-ttl-reductions=false: TTL 을 줄이는 쓰기는 void-time 을 안 바꾼다(콜드 스타트 좀비 방지). 늘리는 건 된다. mem 네임스페이스로 실험
    k2 = (MEM_NS, s, "red")
    cfg(client, MEM_NS, **{"apply-ttl-reductions": "false"})
    try:
        client.put(k2, {"a": 1}, policy={"ttl": 100})
        client.put(k2, {"a": 2}, policy={"ttl": 10})
        assert client.get(k2)[1]["ttl"] >= 99 and client.get(k2)[2] == {"a": 2}               # bin 은 바뀌고 TTL 만 유지
        client.put(k2, {"a": 3}, policy={"ttl": 200})
        assert client.get(k2)[1]["ttl"] >= 199
        client.put(k2, {"a": 4}, policy={"ttl": aerospike.TTL_NEVER_EXPIRE})
        assert client.get(k2)[1]["ttl"] >= 199                                                  # never-expire 로 바꾸는 것도 "줄이기"로 취급되어 무시
    finally:
        cfg(client, MEM_NS, **{"apply-ttl-reductions": "true"})
    client.put(k2, {"a": 5}, policy={"ttl": 10})
    assert client.get(k2)[1]["ttl"] == 10


def test_ttl_requires_nsup_and_set_stop_writes_count(client, setname):
    s = setname("08")
    cfg(client, MEM_NS, **{"nsup-period": "0"})
    try:
        with pytest.raises(ex.ForbiddenError) as e:                                            # nsup 가 안 돌면 TTL 쓰기 자체를 거부(22) — 만료가 영영 안 지워지니까
            client.put((MEM_NS, s, "t"), {"a": 1}, policy={"ttl": 5})
        assert e.value.code == 22
        client.put((MEM_NS, s, "t"), {"a": 1})                                                   # TTL 없는 쓰기는 된다
        cfg(client, MEM_NS, **{"allow-ttl-without-nsup": "true"})
        client.put((MEM_NS, s, "t"), {"a": 1}, policy={"ttl": 5})
    finally:
        cfg(client, MEM_NS, **{"allow-ttl-without-nsup": "false", "nsup-period": "5"})
    # 셋의 stop-writes-count: 레코드 수가 차면 새 레코드 생성만 22 로 거부, 기존 레코드 갱신은 허용
    set_cfg(client, NS, s, **{"stop-writes-count": "2"})
    try:
        client.put((NS, s, 1), {"a": 1})
        client.put((NS, s, 2), {"a": 1})
        with pytest.raises(ex.ForbiddenError):
            client.put((NS, s, 3), {"a": 1})
        client.put((NS, s, 1), {"a": 2})
        assert set_stats(client, NS, s)["stop-writes-count"] == "2"
    finally:
        set_cfg(client, NS, s, **{"stop-writes-count": "0"})


def test_eviction_and_stop_writes(client, setname):
    """evict-used-pct 를 넘으면 nsup 가 void-time 이 가까운(TTL 짧은) 레코드부터 evict-tenths-pct 비율씩 지운다. TTL 0 과 disable-eviction 셋은 제외."""
    s, s_keep = setname("08"), setname("08keep")

    def mem():
        st = ns_stats(client, MEM_NS)
        return {k: st[k] for k in ("data_used_pct", "evicted_objects", "evict_ttl", "hwm_breached", "stop_writes")}

    blob = bytearray(b"x" * 100_000)
    evicted0 = int(mem()["evicted_objects"])                                                      # 네임스페이스 누적 통계
    cfg(client, MEM_NS, **{"evict-tenths-pct": "1000"})                                           # 한 번에 100% 까지 허용
    set_cfg(client, MEM_NS, s_keep, **{"disable-eviction": "true"})
    try:
        for i in range(100):
            client.put((MEM_NS, s, i), {"b": blob, "i": i}, policy={"ttl": 1000 + i * 1000})   # 10MB, TTL 1000s~100000s
        for i in range(10):
            client.put((MEM_NS, s, f"nottl{i}"), {"b": blob})                                    # 1MB, TTL 0
            client.put((MEM_NS, s_keep, i), {"b": blob}, policy={"ttl": 500})                    # 1MB, 가장 짧은 TTL 이지만 보호된 셋
        assert mem()["data_used_pct"] == "2"                                                     # 12MB / 512MB
        cfg(client, MEM_NS, **{"evict-used-pct": "2"})
        wait_for(lambda: mem()["hwm_breached"] == "true", timeout=15, what="hwm breached")
        time.sleep(6)                                                                             # nsup 한 바퀴 이상
        assert int(mem()["evicted_objects"]) == evicted0                                         # 대상 100 개를 전부 지워야 하는 계산이면 안 지운다 ("would evict all ... not evicting!")
        cfg(client, MEM_NS, **{"evict-tenths-pct": "500"})                                        # 한 번에 50%
        wait_for(lambda: int(mem()["evicted_objects"]) >= evicted0 + 45, timeout=15, what="evicted")
        wait_for(lambda: mem()["hwm_breached"] == "false", timeout=15, what="below hwm")
        m = mem()
        assert 45 <= int(m["evicted_objects"]) - evicted0 <= 55 and 45000 < int(m["evict_ttl"]) <= 56000   # evict_ttl: 이 TTL 아래가 지워졌다 (히스토그램 버킷 경계라 ±)
        rem = [r[2] for r in client.query(MEM_NS, s).results()]
        left = sorted(r["i"] for r in rem if "i" in r)
        assert left == list(range(left[0], 100)) and 45 <= left[0] <= 55                             # TTL 짧은 i 부터 연속으로 지워졌다
        assert sum(1 for r in rem if "i" not in r) == 10                                           # TTL 0 은 안 지워진다
        assert set_stats(client, MEM_NS, s_keep)["objects"] == "10"                                # disable-eviction 셋도 그대로
        # stop-writes: 임계를 넘으면 쓰기(생성/갱신/touch) 는 8 ServerFull, 읽기와 삭제는 된다
        cfg(client, MEM_NS, **{"stop-writes-used-pct": "1"})
        wait_for(lambda: mem()["stop_writes"] == "true", timeout=15, what="stop_writes")
        with pytest.raises(ex.ServerFull) as e:
            client.put((MEM_NS, s, "new"), {"a": 1})
        assert e.value.code == 8
        with pytest.raises(ex.ServerFull):
            client.put((MEM_NS, s, "nottl0"), {"a": 1})
        with pytest.raises(ex.ServerFull):
            client.operate((MEM_NS, s, "nottl0"), [op.touch()])
        assert client.get((MEM_NS, s, "nottl1"))[2]["b"] == blob
        assert client.remove((MEM_NS, s, "nottl1")) == 0
    finally:
        cfg(client, MEM_NS, **{"stop-writes-used-pct": "70", "evict-used-pct": "0", "evict-tenths-pct": "5"})
        set_cfg(client, MEM_NS, s_keep, **{"disable-eviction": "false"})
    wait_for(lambda: mem()["stop_writes"] == "false", timeout=15, what="stop_writes off")


