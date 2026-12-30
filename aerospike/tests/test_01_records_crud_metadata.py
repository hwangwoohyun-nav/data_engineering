"""notes/01-records-crud-metadata.md 의 증거: put/get/select/exists/remove/remove_bin/touch, bin 타입과 직렬화, generation 정책(CAS 경쟁),
exists 정책, TTL 은 정책으로(매 put 이 TTL 을 다시 정함), key SEND 와 사용자 키 저장, 1MB 한도."""
import threading

import aerospike
import pytest
from aerospike import exception as ex

from conftest import NS, aql, set_stats


def test_put_is_upsert_and_merges_bins(client, setname):
    """put 은 레코드가 없으면 만들고 있으면 bin 단위로 합친다 (다른 bin 은 유지). 타입은 bin 마다 자유롭게 바뀐다 (schemaless)."""
    k = (NS, setname("01"), "u1")
    client.put(k, {"a": 1, "b": "x"})
    client.put(k, {"b": "y", "c": [1]})
    assert client.get(k)[2] == {"a": 1, "b": "y", "c": [1]}
    client.put(k, {"a": "now a string"})
    assert client.get(k)[2]["a"] == "now a string"
    # select 는 bin 일부만 (없는 bin 은 무시), remove_bin 은 bin 삭제, aerospike.null() 값도 bin 삭제, None 값은 아예 안 보내진다
    assert client.select(k, ["a", "c", "zz"])[2] == {"a": "now a string", "c": [1]}
    client.remove_bin(k, ["b"])
    client.put(k, {"c": aerospike.null(), "n": None})
    assert client.get(k)[2] == {"a": "now a string"}
    # 마지막 bin 을 지우면 레코드 자체가 사라진다 (bin 없는 레코드는 없다)
    client.remove_bin(k, ["a"])
    assert client.exists(k)[1] is None
    # remove 는 0 을 돌려주고, 없는 레코드 remove 는 RecordNotFound(2)
    client.put(k, {"a": 1})
    assert client.remove(k) == 0
    with pytest.raises(ex.RecordNotFound):
        client.remove(k)


def test_bin_types_and_serializer(client, setname):
    k = (NS, setname("01"), "types")
    geo = aerospike.GeoJSON({"type": "Point", "coordinates": [127.0, 37.5]})
    client.put(k, {"i": 2**63 - 1, "f": 1.5, "s": "한글", "by": b"\x00", "ba": bytearray(b"\x01"), "bo": True,
                   "l": [1, "a", None], "m": {"k": [1], 1: "int key"}, "geo": geo})
    bins = client.get(k)[2]
    assert bins["i"] == 2**63 - 1 and bins["f"] == 1.5 and bins["s"] == "한글" and bins["bo"] is True
    assert bins["by"] == b"\x00" and bins["ba"] == b"\x01" and isinstance(bins["ba"], bytes)   # bytearray 도 bytes 로 돌아온다
    assert bins["l"] == [1, "a", None] and bins["m"] == {"k": [1], 1: "int key"}            # 맵 키는 str/int/bytes 만
    assert isinstance(bins["geo"], aerospike.GeoJSON) and bins["geo"].unwrap() == {"type": "Point", "coordinates": [127.0, 37.5]}
    with pytest.raises(ex.ParamError, match="exceeds sys.maxsize"):
        client.put(k, {"big": 2**63})                             # 정수는 64비트 부호 있는 정수
    with pytest.raises(ex.ParamError, match="invalid type"):
        client.put(k, {"m3": {1.5: "a"}})                         # float 맵 키 불가
    # tuple/set/임의 객체는 기본 SERIALIZER_NONE 에서 거부된다. 20.0 에는 SERIALIZER_PYTHON(pickle) 이 없다 (JSON/USER 만)
    for bad in [(1, 2), {1, 2}, object()]:
        with pytest.raises(ex.ParamError, match="Cannot serialize"):
            client.put(k, {"x": bad})
    assert not hasattr(aerospike, "SERIALIZER_PYTHON") and hasattr(aerospike, "SERIALIZER_JSON")
    # bool 은 서버 네이티브 bool(7.0+). send_bool_as=INTEGER 클라이언트는 1/0 으로 쓴다
    c2 = aerospike.client({"hosts": client.get_nodes(), "use_services_alternate": True, "send_bool_as": aerospike.INTEGER}).connect()
    try:
        c2.put(k, {"bo2": True})
    finally:
        c2.close()
    assert client.get(k)[2]["bo2"] == 1 and client.get(k)[2]["bo"] is True


def test_record_size_limit_and_bin_count(client, setname):
    s = setname("01")
    client.put((NS, s, "big"), {"d": b"x" * 900_000})
    assert int(set_stats(client, NS, s)["data_used_bytes"]) > 900_000
    with pytest.raises(ex.RecordTooBig) as e:                   # max-record-size 1MB (write block 안에 들어가야 한다, 09장)
        client.put((NS, s, "big2"), {"d": b"x" * 1_100_000})
    assert e.value.code == 13
    client.put((NS, s, "manybins"), {f"b{i}": i for i in range(1000)})
    assert len(client.get((NS, s, "manybins"))[2]) == 1000
    with pytest.raises(ex.BinNameError):                        # 네임스페이스당 bin 이름 종류 한도(65535) 를 넘기면 21
        client.put((NS, s, "manybins2"), {f"c{i}": i for i in range(70000)})


def test_generation_policies(client, setname):
    """gen 은 쓰기마다 +1. POLICY_GEN_EQ/GT 와 meta={"gen": n} 으로 compare-and-set."""
    k = (NS, setname("01"), "gen")
    client.put(k, {"a": 1})
    assert client.get(k)[1]["gen"] == 1
    client.put(k, {"a": 2})
    assert client.get(k)[1]["gen"] == 2
    with pytest.raises(ex.RecordGenerationError) as e:
        client.put(k, {"a": 3}, meta={"gen": 1}, policy={"gen": aerospike.POLICY_GEN_EQ})
    assert e.value.code == 3
    client.put(k, {"a": 3}, meta={"gen": 2}, policy={"gen": aerospike.POLICY_GEN_EQ})
    assert client.get(k) [1]["gen"] == 3 and client.get(k)[2] == {"a": 3}
    with pytest.raises(ex.RecordGenerationError):              # GT: 보낸 gen 이 서버 gen 보다 커야 한다
        client.put(k, {"a": 4}, meta={"gen": 3}, policy={"gen": aerospike.POLICY_GEN_GT})
    client.put(k, {"a": 4}, meta={"gen": 10}, policy={"gen": aerospike.POLICY_GEN_GT})
    assert client.get(k)[1]["gen"] == 4                         # 서버 gen 은 그래도 +1 일 뿐 10 이 되진 않는다
    client.put(k, {"a": 5}, meta={"gen": 999})                 # 정책이 IGNORE(기본) 면 meta gen 은 무시
    assert client.get(k)[1]["gen"] == 5
    with pytest.raises(ex.RecordGenerationError):              # remove 도 gen 조건 가능 (remove 정책은 "generation" 키)
        client.remove(k, policy={"gen": aerospike.POLICY_GEN_EQ, "generation": 999})


def test_cas_with_generation_prevents_lost_updates(client, setname):
    """read-modify-write 를 스레드 4개가 각 100번: 그냥 put 은 갱신이 사라지고, GEN_EQ + 재시도는 정확히 400."""
    s = setname("01")
    cas, naive = (NS, s, "cas"), (NS, s, "naive")
    client.put(cas, {"n": 0})
    client.put(naive, {"n": 0})
    retries = []

    def cas_worker():
        for _ in range(100):
            while True:
                _, meta, bins = client.get(cas)
                try:
                    client.put(cas, {"n": bins["n"] + 1}, meta={"gen": meta["gen"]}, policy={"gen": aerospike.POLICY_GEN_EQ})
                    break
                except ex.RecordGenerationError:
                    retries.append(1)

    def naive_worker():
        for _ in range(100):
            _, _, bins = client.get(naive)
            client.put(naive, {"n": bins["n"] + 1})

    ts = [threading.Thread(target=cas_worker) for _ in range(4)] + [threading.Thread(target=naive_worker) for _ in range(4)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert client.get(cas)[2]["n"] == 400 and client.get(cas)[1]["gen"] == 401 and len(retries) > 0
    assert client.get(naive)[2]["n"] < 400                      # lost update (02장의 operate increment 가 정답)


def test_exists_policies(client, setname):
    k = (NS, setname("01"), "ex")
    client.put(k, {"a": 1}, policy={"exists": aerospike.POLICY_EXISTS_CREATE})
    with pytest.raises(ex.RecordExistsError) as e:             # CREATE_ONLY: 있으면 5
        client.put(k, {"a": 2}, policy={"exists": aerospike.POLICY_EXISTS_CREATE})
    assert e.value.code == 5
    with pytest.raises(ex.RecordNotFound):                     # UPDATE_ONLY: 없으면 2
        client.put((NS, k[1], "missing"), {"a": 1}, policy={"exists": aerospike.POLICY_EXISTS_UPDATE})
    client.put(k, {"b": 2}, policy={"exists": aerospike.POLICY_EXISTS_UPDATE})
    assert client.get(k)[2] == {"a": 1, "b": 2}                 # UPDATE 도 bin 합치기
    client.put(k, {"c": 3}, policy={"exists": aerospike.POLICY_EXISTS_REPLACE})
    assert client.get(k)[2] == {"c": 3}                         # REPLACE: 다른 bin 을 지운다 (있어야 함)
    with pytest.raises(ex.RecordNotFound):
        client.put((NS, k[1], "missing"), {"a": 1}, policy={"exists": aerospike.POLICY_EXISTS_REPLACE})
    client.put((NS, k[1], "missing"), {"a": 1}, policy={"exists": aerospike.POLICY_EXISTS_CREATE_OR_REPLACE})
    assert client.get((NS, k[1], "missing"))[2] == {"a": 1}


def test_ttl_is_set_per_write_via_policy(client, setname):
    """TTL 은 쓰기 정책 ttl 로 준다 (20.0 에서 meta["ttl"] 제거). 모든 put 이 TTL 을 다시 정한다: 안 주면 네임스페이스 기본(0 = 영구) 으로 돌아간다."""
    k = (NS, setname("01"), "ttl")
    client.put(k, {"a": 1}, policy={"ttl": 100})
    assert 95 <= client.get(k)[1]["ttl"] <= 100
    client.put(k, {"a": 2})                                     # ttl 을 안 준 put → 기본값(영구) 으로 리셋!
    assert client.get(k)[1]["ttl"] == 4294967295
    client.put(k, {"a": 3}, policy={"ttl": 50})
    client.put(k, {"a": 4}, policy={"ttl": aerospike.TTL_DONT_UPDATE})    # -2: 기존 TTL 유지
    assert 45 <= client.get(k)[1]["ttl"] <= 50
    client.put(k, {"a": 5}, policy={"ttl": aerospike.TTL_NEVER_EXPIRE})   # -1: 영구
    assert client.get(k)[1]["ttl"] == 4294967295
    client.put(k, {"a": 6}, policy={"ttl": aerospike.TTL_NAMESPACE_DEFAULT})  # 0: 네임스페이스 default-ttl (우리는 0 = 영구)
    assert client.get(k)[1]["ttl"] == 4294967295
    assert (aerospike.TTL_NAMESPACE_DEFAULT, aerospike.TTL_NEVER_EXPIRE, aerospike.TTL_DONT_UPDATE) == (0, 4294967295, 4294967294)
    client.touch(k, 200)                                        # touch: bin 은 그대로, TTL 과 gen 만 갱신
    assert 195 <= client.get(k)[1]["ttl"] <= 200 and client.get(k)[2] == {"a": 6}
    # 옛 API meta={"ttl": …} 은 20.0 에서 제거됐는데 오류 없이 **무시**된다 → TTL 이 기본값으로 리셋된다 (조용한 함정)
    client.put(k, {"a": 7}, meta={"ttl": 100})
    assert client.get(k)[1]["ttl"] == 4294967295


def test_user_key_storage_with_key_send_policy(client, setname):
    """서버는 기본적으로 digest 만 저장한다. key: POLICY_KEY_SEND 로 쓴 레코드만 사용자 키가 저장돼 스캔/aql 에 PK 로 보인다.
    단건 읽기의 키 튜플은 클라이언트가 채운다: get 은 (읽기 정책 key 가 SEND 가 아니면) None, select/exists 는 요청한 키를 그대로 돌려준다."""
    s = setname("01")
    a, b = (NS, s, "A"), (NS, s, "B")
    client.put(a, {"v": 1})
    client.put(b, {"v": 1}, policy={"key": aerospike.POLICY_KEY_SEND})
    send = {"key": aerospike.POLICY_KEY_SEND}
    for k in (a, b):
        assert client.get(k)[0][2] is None                     # 서버에 저장됐든 아니든 get 기본은 None
        assert client.get(k, policy=send)[0][2] == k[2]        # 읽기 정책 SEND 면 클라이언트가 요청 키를 채운다 (A 도!)
        assert client.select(k, ["v"])[0][2] == k[2] and client.exists(k)[0][2] == k[2]
    out = aql(f"select * from {NS}.{s}")                        # 스캔은 서버에 저장된 키만 보여준다
    assert '"B"' in out and '"A"' not in out
    # 한 번 SEND 로 저장된 키는 그 뒤 digest 정책 put 에도 남는다
    client.put(b, {"v": 2})
    assert '"B"' in aql(f"select * from {NS}.{s}")
