"""notes/05-expressions.md 의 증거: 필터 표현식(27), 메타데이터 표현식, 연산 표현식(expression_read/write 와 플래그), 조건부 쓰기(상한 카운터),
리스트/맵/문자열/수치 표현식, ICU RegexCompare vs 레거시 POSIX CmpRegex, 8.2 맵 동등 비교·exp_trace 구조화 오류, 경로 표현식(select/modify_by_path)."""
import aerospike
import pytest
from aerospike import exception as ex
from aerospike_helpers import cdt_ctx
from aerospike_helpers import expressions as exp
from aerospike_helpers.operations import expression_operations as eop
from aerospike_helpers.operations import operations as op

from conftest import NS


def _rec(client, s, name="e", **extra):
    k = (NS, s, name)
    bins = {"i": 5, "s": "hello", "l": [1, 2, 3], "m": {"a": 1}, "f": 1.5}
    bins.update(extra)
    client.put(k, bins, policy={"ttl": 1000, "key": aerospike.POLICY_KEY_SEND})
    return k


def test_filter_expression_on_single_record_ops(client, setname):
    """정책 expressions 가 False 면 연산을 하지 않고 FilteredOut(27). 읽기/쓰기/삭제/operate 모두에 걸 수 있다."""
    k = _rec(client, setname("05"))
    with pytest.raises(ex.FilteredOut) as e:
        client.get(k, policy={"expressions": exp.GT(exp.IntBin("i"), 10).compile()})
    assert e.value.code == 27
    assert client.get(k, policy={"expressions": exp.And(exp.GE(exp.IntBin("i"), 5), exp.Eq(exp.StrBin("s"), "hello")).compile()})[2]["i"] == 5
    with pytest.raises(ex.FilteredOut):                                       # 삭제도 조건부로 (TTL 10초 미만일 때만)
        client.remove(k, policy={"expressions": exp.LT(exp.TTL(), 10).compile()})
    # 없는 bin 이나 타입이 다른 bin 을 비교하면 Unknown → 필터는 False(27). Not(BinExists) 로 먼저 거른다
    for bad in (exp.GT(exp.IntBin("nope"), 1), exp.GT(exp.IntBin("s"), 1)):
        with pytest.raises(ex.FilteredOut):
            client.get(k, policy={"expressions": bad.compile()})
    client.get(k, policy={"expressions": exp.Or(exp.Not(exp.BinExists("nope")), exp.GT(exp.IntBin("nope"), 1)).compile()})
    # 상한 카운터: i < 7 일 때만 +1 → 7 에서 멈춘다 (02장의 오버플로 wrap 을 막는 방법)
    hits = 0
    for _ in range(5):
        try:
            client.operate(k, [op.increment("i", 1)], policy={"expressions": exp.LT(exp.IntBin("i"), 7).compile()})
        except ex.FilteredOut:
            hits += 1
    assert client.get(k)[2]["i"] == 7 and hits == 3
    # 컴파일 결과는 4-튜플 리스트, base64 로 직렬화할 수 있다 (aql/asadm 에 붙여 넣는 형태)
    compiled = exp.GT(exp.IntBin("i"), 10).compile()
    assert isinstance(compiled, list) and len(compiled) == 3 and len(compiled[0]) == 4
    assert client.get_expression_base64(compiled) == "kwOTUQKhaQo="


def test_metadata_expressions(client, setname):
    s = setname("05")
    k = _rec(client, s)
    res = client.operate(k, [
        eop.expression_read("ttl", exp.TTL().compile()), eop.expression_read("lut", exp.LastUpdateTime().compile()),
        eop.expression_read("void", exp.VoidTime().compile()), eop.expression_read("since", exp.SinceUpdateTime().compile()),
        eop.expression_read("sz", exp.RecordSize().compile()), eop.expression_read("set", exp.SetName().compile()),
        eop.expression_read("key", exp.KeyStr().compile()), eop.expression_read("kex", exp.KeyExists().compile()),
        eop.expression_read("ex", exp.BinExists("zz").compile()), eop.expression_read("type", exp.BinType("l").compile()),
        eop.expression_read("dig", exp.DigestMod(4096).compile()),
    ])[2]
    assert 995 <= res["ttl"] <= 1000 and res["lut"] > 1.7e18 and res["void"] - res["lut"] >= 995 * 10**9   # 나노초 epoch, void = lut + ttl
    assert res["since"] < 5000 and res["sz"] == 128 and res["set"] == s                                     # since 는 ms, 레코드 크기는 16B 단위 반올림
    assert res["key"] == "e" and res["kex"] is True and res["ex"] is False and res["type"] == aerospike.AS_BYTES_LIST == 20
    d = aerospike.calc_digest(NS, s, "e")
    assert 0 <= res["dig"] < 4096 and res["dig"] != ((d[0] | d[1] << 8) & 0xFFF)   # DigestMod 는 샤딩용 해시값일 뿐 파티션 ID(앞 12비트) 가 아니다
    # 키를 보내지 않은 레코드는 KeyExists False
    client.put((NS, s, "nokey"), {"i": 1})
    assert client.operate((NS, s, "nokey"), [eop.expression_read("kex", exp.KeyExists().compile())])[2] == {"kex": False}


def test_expression_write_and_flags(client, setname):
    """expression_write 는 서버가 계산한 값을 bin 에 쓴다. 플래그: UPDATE_ONLY/CREATE_ONLY, EVAL_NO_FAIL(Unknown 이면 조용히 건너뜀), ALLOW_DELETE(결과 nil 이면 bin 삭제)."""
    k = _rec(client, setname("05"))
    res = client.operate_ordered(k, [
        eop.expression_write("i2", exp.Add(exp.Mul(exp.IntBin("i"), 2), 1).compile()), op.read("i2"),
        eop.expression_write("grade", exp.Let(exp.Def("x", exp.IntBin("i")),
                                              exp.Cond(exp.GT(exp.Var("x"), 3), "big", exp.GT(exp.Var("x"), 1), "mid", "small")).compile()), op.read("grade"),
    ])[2]
    assert res == [("i2", None), ("i2", 11), ("grade", None), ("grade", "big")]
    with pytest.raises(ex.BinNotFound) as e:                                  # UPDATE_ONLY: 없는 bin 이면 17
        client.operate(k, [eop.expression_write("newbin", exp.IntBin("i").compile(), aerospike.EXP_WRITE_UPDATE_ONLY)])
    assert e.value.code == 17
    with pytest.raises(ex.OpNotApplicable):                                   # 없는 bin 을 참조하면 Unknown → 26
        client.operate(k, [eop.expression_read("x", exp.Add(exp.IntBin("nope"), 1).compile())])
    assert client.operate(k, [eop.expression_read("x", exp.Add(exp.IntBin("nope"), 1).compile(), aerospike.EXP_READ_EVAL_NO_FAIL)])[2] == {"x": None}
    res = client.operate_ordered(k, [eop.expression_write("f3", exp.Add(exp.IntBin("nope"), 1).compile(), aerospike.EXP_WRITE_EVAL_NO_FAIL), op.read("f3")])[2]
    assert res == [("f3", None), ("f3", None)]                                  # 아무것도 안 쓴다
    with pytest.raises(ex.OpNotApplicable):                                   # nil 결과를 쓰려면 ALLOW_DELETE 가 필요하다
        client.operate(k, [eop.expression_write("f", exp.Val(None).compile())])
    res = client.operate_ordered(k, [eop.expression_write("f", exp.Val(None).compile(), aerospike.EXP_WRITE_ALLOW_DELETE), op.read("f")])[2]
    assert res == [("f", None), ("f", None)] and "f" not in client.get(k)[2]


def test_cdt_string_numeric_expressions(client, setname):
    k = _rec(client, setname("05"))
    res = client.operate(k, [
        eop.expression_read("lsz", exp.ListSize(None, exp.ListBin("l")).compile()),
        eop.expression_read("l0", exp.ListGetByIndex(None, aerospike.LIST_RETURN_VALUE, exp.ResultType.INTEGER, 0, exp.ListBin("l")).compile()),
        eop.expression_read("lcnt", exp.ListGetByValueRange(None, aerospike.LIST_RETURN_COUNT, 2, 10, exp.ListBin("l")).compile()),
        eop.expression_read("ma", exp.MapGetByKey(None, aerospike.MAP_RETURN_VALUE, exp.ResultType.INTEGER, "a", exp.MapBin("m")).compile()),
        eop.expression_read("meq", exp.Eq(exp.MapBin("m"), {"a": 1}).compile()),        # 8.2: 맵 동등 비교
        eop.expression_read("mne", exp.Eq(exp.MapBin("m"), {"a": 2}).compile()),
        eop.expression_read("cat", exp.Concat(None, ["-", "x"], "s").compile()),       # 8.2 문자열 표현식 (policy, values, bin)
        eop.expression_read("bl", exp.ByteLength(exp.StrBin("s")).compile()),
        eop.expression_read("fl", exp.Floor(exp.Mul(exp.FloatBin("f"), 3.0)).compile()),
        eop.expression_read("pw", exp.Pow(2.0, 10.0).compile()),
        eop.expression_read("toi", exp.ToInt(exp.FloatBin("f")).compile()),
        eop.expression_read("mix", exp.Add(exp.ToFloat(exp.IntBin("i")), exp.FloatBin("f")).compile()),
    ])[2]
    assert res == {"lsz": 3, "l0": 1, "lcnt": 2, "ma": 1, "meq": True, "mne": False, "cat": "hello-x", "bl": 5,
                   "fl": 4.0, "pw": 1024.0, "toi": 1, "mix": 6.5}
    with pytest.raises(ex.InvalidRequest):                                    # int + float 는 타입 오류(4): ToFloat/ToInt 로 맞춘다
        client.operate(k, [eop.expression_read("x", exp.Add(exp.IntBin("i"), exp.FloatBin("f")).compile())])


def test_regex_icu_vs_legacy_posix(client, setname):
    """8.2/19.3 의 RegexCompare(pattern, bin, flags) 는 ICU 정규식. 레거시 CmpRegex(options, pattern, bin) 는 POSIX 라 기본(REGEX_NONE) 이 BRE 여서 '+' 가 글자다."""
    k = _rec(client, setname("05"))

    def legacy(options, pat):
        return client.operate(k, [eop.expression_read("r", exp.CmpRegex(options, pat, exp.StrBin("s")).compile())])[2]["r"]

    def icu(pat, flags=exp.RegexFlags.DEFAULT):
        return client.operate(k, [eop.expression_read("r", exp.RegexCompare(pat, "s", flags).compile())])[2]["r"]

    assert icu("l{2}") and icu("^hel+o$") and icu("^HEL+O$", exp.RegexFlags.CASE_INSENSITIVE) and not icu("^HEL+O$")
    assert legacy(aerospike.REGEX_NONE, "^hello$") and legacy(aerospike.REGEX_NONE, "hel.*")
    assert not legacy(aerospike.REGEX_NONE, "^hel+o$") and legacy(aerospike.REGEX_EXTENDED, "^hel+o$")   # BRE 에서 + 는 리터럴


def test_structured_error_details_with_expression_trace(client, setname):
    """8.2: error_detail_verbosity 3 이면 어느 표현식 노드에서 왜 실패했는지 exp_trace 가 메시지에 붙는다."""
    k = _rec(client, setname("05"))
    with pytest.raises(ex.OpNotApplicable) as e:
        client.operate(k, [eop.expression_read("x", exp.Add(exp.IntBin("nope"), 1).compile())], policy={"error_detail_verbosity": 3})
    assert "expression references an absent bin or key" in e.value.msg
    assert 'exp_trace={phase="eval" op="bin" depth=2 path=["add","bin"] snippet="bin_int(\\"nope\\")" outcome="absent"}' in e.value.msg


def test_path_expressions_select_and_modify(client, setname):
    """19.0/8.1 경로 표현식: ctx 에 all_children(+filter) 를 넣어 '리스트 안 모든 맵의 v' 같은 경로를 한 번에 읽거나(select_by_path) 고친다(modify_by_path).
    필터 안에서는 LoopVar*(EXP_LOOPVAR_VALUE) 가 현재 원소다."""
    k = (NS, setname("05"), "path")
    client.put(k, {"lm": [{"id": 1, "v": 10}, {"id": 2, "v": 20}], "m": {"a": {"v": 1}, "b": {"v": 5}}})
    v_gt = lambda n: exp.GT(exp.MapGetByKey(None, aerospike.MAP_RETURN_VALUE, exp.ResultType.INTEGER, "v", exp.LoopVarMap(aerospike.EXP_LOOPVAR_VALUE)), n).compile()
    assert client.operate(k, [op.select_by_path("lm", [cdt_ctx.cdt_ctx_all_children(), cdt_ctx.cdt_ctx_map_key("v")], aerospike.EXP_PATH_SELECT_VALUE)])[2] == {"lm": [10, 20]}
    assert client.operate(k, [op.select_by_path("lm", [cdt_ctx.cdt_ctx_all_children_with_filter(v_gt(15)), cdt_ctx.cdt_ctx_map_key("id")], aerospike.EXP_PATH_SELECT_VALUE)])[2] == {"lm": [2]}
    assert client.operate(k, [op.select_by_path("m", [cdt_ctx.cdt_ctx_all_children_with_filter(v_gt(2))], aerospike.EXP_PATH_SELECT_MAP_KEY)])[2] == {"m": ["b"]}
    assert client.operate(k, [op.select_by_path("m", [cdt_ctx.cdt_ctx_all_children_with_filter(v_gt(2))], aerospike.EXP_PATH_SELECT_MATCHING_TREE)])[2] == {"m": {"b": {"v": 5}}}
    res = client.operate_ordered(k, [op.modify_by_path("lm", [cdt_ctx.cdt_ctx_all_children(), cdt_ctx.cdt_ctx_map_key("v")],
                                                       exp.Add(exp.LoopVarInt(aerospike.EXP_LOOPVAR_VALUE), 1).compile(), aerospike.EXP_PATH_MODIFY_DEFAULT), op.read("lm")])[2]
    assert res == [("lm", [{"id": 1, "v": 11}, {"id": 2, "v": 21}])]          # modify 는 결과가 없고 read 만 남는다
    # 표현식 버전 SelectByPath(ctx, value_type, flags, bin) 도 같은 결과
    assert client.operate(k, [eop.expression_read("sel", exp.SelectByPath([cdt_ctx.cdt_ctx_all_children(), cdt_ctx.cdt_ctx_map_key("v")], exp.ResultType.LIST,
                                                                           aerospike.EXP_PATH_SELECT_VALUE, exp.ListBin("lm")).compile())])[2] == {"sel": [11, 21]}
