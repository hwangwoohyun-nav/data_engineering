"""notes/02-operate-atomic.md 의 증거: operate/operate_ordered 한 왕복 안의 읽기+쓰기 원자성, increment/append/prepend/touch/delete 연산,
동시 increment 정확성, 타입 불일치(12)·오버플로 wrap, 8.2 문자열 연산과 구조화 오류(subcode), 비트 연산, HLL 연산."""
import threading

import aerospike
import pytest
from aerospike import exception as ex
from aerospike_helpers import HyperLogLog
from aerospike_helpers.operations import bitwise_operations as bop
from aerospike_helpers.operations import hll_operations as hop
from aerospike_helpers.operations import operations as op
from aerospike_helpers.operations import string_operations as sop

from conftest import NS


def test_operate_runs_many_ops_in_one_atomic_round_trip(client, setname):
    k = (NS, setname("02"), "o")
    client.put(k, {"n": 10, "s": "ab", "f": 1.5})
    key, meta, bins = client.operate(k, [op.increment("n", 5), op.append("s", "cd"), op.increment("f", 0.25),
                                         op.read("n"), op.read("s"), op.read("f")])
    assert bins == {"n": 15, "s": "abcd", "f": 1.75} and meta["gen"] == 2          # 연산 묶음이 gen +1 한 번
    # operate 는 bin 이름 dict 라 같은 bin 을 두 번 읽으면 하나로 합쳐진다. operate_ordered 는 순서대로 (bin, value) 목록
    assert client.operate(k, [op.read("n"), op.increment("n", 1), op.read("n")])[2] == {"n": 16}
    assert client.operate_ordered(k, [op.read("n"), op.increment("n", 1), op.read("n"), op.read("n")])[2] == [("n", 16), ("n", 17), ("n", 17)]
    # 쓰기 연산은 결과가 없고(값 None/생략), 읽기만 결과를 만든다. 없는 bin 읽기는 빈 결과
    assert client.operate(k, [op.increment("n", 1)])[2] == {}
    assert client.operate(k, [op.read("zzz")])[2] == {}
    # 쓰기 정책(ttl/gen) 은 operate 전체에 걸린다. touch 연산은 인자 없이 정책 ttl 을 쓴다
    client.operate(k, [op.touch(), op.read("n")], policy={"ttl": 100})
    assert 95 <= client.get(k)[1]["ttl"] <= 100
    with pytest.raises(ex.RecordGenerationError):
        client.operate(k, [op.increment("n", 1)], meta={"gen": 1}, policy={"gen": aerospike.POLICY_GEN_EQ})
    # delete 연산: 읽고 지우기를 한 번에 (결과 meta gen 0)
    client.put((NS, k[1], "d"), {"a": 1})
    res = client.operate((NS, k[1], "d"), [op.read("a"), op.delete()])
    assert res[2] == {"a": 1} and res[1]["gen"] == 0 and client.exists((NS, k[1], "d"))[1] is None
    with pytest.raises(ex.ParamError, match="No operations"):
        client.operate(k, [])


def test_increment_append_semantics(client, setname):
    s = setname("02")
    k = (NS, s, "inc")
    client.put(k, {"n": 1, "s": "a"})
    # 단축 메서드 increment/append/prepend 는 새 값이 아니라 0 을 돌려준다. 값을 받으려면 operate + read
    assert client.increment(k, "n", 3) == 0 and client.append(k, "s", "b") == 0 and client.prepend(k, "s", "z") == 0
    assert client.get(k)[2] == {"n": 4, "s": "zab"}
    assert client.operate(k, [op.increment("n", 1), op.read("n")])[2] == {"n": 5}
    # 없는 bin/없는 레코드에 increment 하면 0 에서 시작해 만들어진다 (카운터 초기화 불필요)
    assert client.operate(k, [op.increment("new", 7), op.read("new")])[2] == {"new": 7}
    assert client.operate((NS, s, "nope"), [op.increment("cnt", 1), op.read("cnt")])[2] == {"cnt": 1}
    # 타입 불일치는 BinIncompatibleType(12): 문자열에 increment, 정수에 append, 정수 bin 에 float increment
    with pytest.raises(ex.BinIncompatibleType) as e:
        client.operate(k, [op.increment("s", 1)])
    assert e.value.code == 12
    with pytest.raises(ex.BinIncompatibleType):
        client.operate(k, [op.append("n", "x")])
    with pytest.raises(ex.BinIncompatibleType):
        client.operate(k, [op.increment("n", 1.5)])
    # 64비트 오버플로는 오류 없이 wrap 한다
    client.put(k, {"big": 2**63 - 1})
    assert client.operate(k, [op.increment("big", 1), op.read("big")])[2] == {"big": -2**63}
    # write 연산에 null 은 bin 삭제, 같은 bin 에 여러 쓰기 후 읽기는 누적 결과
    assert client.operate(k, [op.write("s", aerospike.null()), op.read("s")])[2] == {}
    assert client.operate_ordered(k, [op.write("x", 1), op.increment("x", 2), op.read("x"), op.increment("x", 3), op.read("x")])[2] == [("x", 3), ("x", 6)]


def test_concurrent_increments_are_exact(client, setname):
    """01장의 read-modify-write 와 달리 increment 는 서버에서 레코드 락 안에 수행되므로 8 스레드 × 200 = 정확히 1600."""
    k = (NS, setname("02"), "cnt")
    client.put(k, {"n": 0})

    def w():
        for _ in range(200):
            client.increment(k, "n", 1)

    ts = [threading.Thread(target=w) for _ in range(8)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert client.get(k)[2] == {"n": 1600} and client.get(k)[1]["gen"] == 1601


def test_string_operations_server_side(client, setname):
    """8.2 문자열 연산: 서버가 유니코드 코드포인트 단위로 읽기/수정/변환한다. 수정 연산은 결과가 없고 읽기 연산만 값을 돌려준다."""
    k = (NS, setname("02"), "str")
    client.put(k, {"s": "Hello, World", "num": "42", "pad": "  x  ", "u": "한글abc"})
    res = client.operate_ordered(k, [
        sop.strlen("s"), sop.substr("s", 7), sop.substr_range("s", 0, 5), sop.find("s", "o"), sop.find("s", "o", 2),
        sop.regex_replace("s", "o", "0", sop.RegexFlags.GLOBAL), op.read("s"),
        sop.to_integer("num"), sop.split_separator("s", ","), sop.lower("s"), op.read("s"),
        sop.trim("pad"), op.read("pad"), sop.contains("s", "w0rld"),
        sop.strlen("u"), sop.byte_length("u"), sop.char_at("u", 1), sop.upper("u"), op.read("u"),
    ])[2]
    assert res == [("s", 12), ("s", "World"), ("s", "Hello"), ("s", 4), ("s", 8),
                   ("s", None), ("s", "Hell0, W0rld"),
                   ("num", 42), ("s", ["Hell0", " W0rld"]), ("s", None), ("s", "hell0, w0rld"),
                   ("pad", None), ("pad", "x"), ("s", True),
                   ("u", 5), ("u", 9), ("u", "글"), ("u", None), ("u", "한글ABC")]        # strlen 은 코드포인트, byte_length 는 UTF-8 바이트
    # 적용 불가(숫자 아닌 문자열 to_integer) 는 OpNotApplicable(26). error_detail_verbosity 를 올리면 subcode 와 메시지가 온다 (8.2)
    with pytest.raises(ex.OpNotApplicable) as e:
        client.operate(k, [sop.to_integer("s")])
    assert e.value.code == 26 and e.value.msg.endswith("AEROSPIKE_ERR_OP_NOT_APPLICABLE") and e.value.subcode == 0   # 기본 verbosity 0: 코드 이름뿐
    with pytest.raises(ex.OpNotApplicable) as e:
        client.operate(k, [sop.to_integer("s")], policy={"error_detail_verbosity": 3})
    assert e.value.subcode == 10 and "string_to_integer: string is not a valid integer" in e.value.msg


def test_bitwise_operations_on_blob(client, setname):
    k = (NS, setname("02"), "bits")
    client.put(k, {"bits": bytearray(b"\x00\x00")})
    res = client.operate_ordered(k, [
        bop.bit_set("bits", 0, 1, bytearray(b"\x80")),     # 비트 0 켜기 (값은 MSB 정렬 바이트)
        bop.bit_set("bits", 15, 1, bytearray(b"\x80")),    # 비트 15 켜기
        bop.bit_count("bits", 0, 16), bop.bit_get("bits", 0, 8), bop.bit_get_int("bits", 0, 16, False),
        bop.bit_lscan("bits", 0, 16, True), op.read("bits"),
    ])[2]
    assert res == [("bits", None), ("bits", None), ("bits", 2), ("bits", b"\x80"), ("bits", 0x8001), ("bits", 0), ("bits", b"\x80\x01")]


def test_hll_operations(client, setname):
    k = (NS, setname("02"), "hll")
    res = client.operate_ordered(k, [hop.hll_init("h", 12), hop.hll_add("h", ["a", "b", "c", "a"]), hop.hll_get_count("h"), hop.hll_describe("h")])[2]
    assert res == [("h", None), ("h", 3), ("h", 3), ("h", [12, 0])]      # add 는 "새로 들어간 수", describe 는 [index_bits, minhash_bits]
    h2 = client.operate(k, [hop.hll_add("h2", ["c", "d"], 12), op.read("h2")])[2]["h2"]
    assert isinstance(h2, HyperLogLog) and len(bytes(h2)) == 3083              # 2^12 레지스터 ≈ 3KB
    union, inter, sim = [v for _, v in client.operate_ordered(k, [hop.hll_get_union_count("h", [h2]), hop.hll_get_intersect_count("h", [h2]), hop.hll_get_similarity("h", [h2])])[2]]
    assert union == 4 and inter == 1 and sim == 0.25
    # 10만 개 유니크 → 12 index bits 의 표준 오차 1.04/sqrt(4096) ≈ 1.6%
    vals = [f"u{i}" for i in range(100_000)]
    for i in range(0, 100_000, 5000):
        client.operate(k, [hop.hll_add("big", vals[i:i + 5000], 12)])
    est = client.operate(k, [hop.hll_get_count("big")])[2]["big"]
    assert abs(est - 100_000) / 100_000 < 0.03
