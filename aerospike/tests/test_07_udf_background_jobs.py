"""notes/07-udf-background-jobs.md 의 증거: udf_put/list/get/remove, record UDF(apply) 의 create/update/remove·메타·인자 타입·오류 100,
샌드박스(os/io 없음), stream UDF 집계(map/filter/reduce, where 와 조합), 백그라운드 query_apply/execute_background + job_info, batch_apply, truncate 의 LUT."""
import time
from pathlib import Path

import aerospike
import pytest
from aerospike import exception as ex
from aerospike import predicates as p
from aerospike_helpers.batch import records as br
from aerospike_helpers.operations import operations as op

from conftest import NS, info, ns_stats, set_stats, wait_for

UDF_DIR = Path(__file__).resolve().parent.parent / "udf"


@pytest.fixture(scope="module")
def udfs(client):
    for f in ("learn.lua", "agg.lua"):
        assert client.udf_put(str(UDF_DIR / f)) == 0
    wait_for(lambda: {"learn.lua", "agg.lua"} <= {u["name"] for u in client.udf_list()}, what="udf registered")
    yield
    for f in ("learn.lua", "agg.lua"):
        client.udf_remove(f)
    wait_for(lambda: not ({"learn.lua", "agg.lua"} & {u["name"] for u in client.udf_list()}), what="udf removed")


def _wait_job(client, job_id):
    def done():
        ji = client.job_info(job_id, aerospike.JOB_QUERY)
        return ji if ji["status"] == aerospike.JOB_STATUS_COMPLETED else None
    return wait_for(done, timeout=30, what="background job")


def test_udf_registry(client, udfs):
    """모듈은 .lua 파일 통째로 서버에 등록되고(모든 노드의 /opt/aerospike/usr/udf/lua) hash 로 식별한다."""
    mods = {u["name"]: u for u in client.udf_list()}
    assert mods["learn.lua"]["type"] == 0 and len(mods["learn.lua"]["hash"]) == 40                  # type 0 = LUA, hash 는 sha1 hex
    assert client.udf_get("learn.lua").startswith("-- 학습용 record UDF")                               # 원문 그대로 내려받을 수 있다
    assert "filename=learn.lua" in info(client, "udf-list")
    # Python 20 은 record UDF 와 stream UDF 외에 다른 종류가 없고, 실행 자체는 서비스 설정 disable-udf-execution 으로 끌 수 있다
    assert "disable-udf-execution=false" in info(client, "get-config:context=service")


def test_record_udf_apply(client, setname, udfs):
    s = setname("07")
    k = (NS, s, "u1")
    # 없는 레코드에 apply 하면 빈 rec 가 넘어오고 aerospike:create 로 만든다. 리턴값이 그대로 돌아온다
    assert client.apply(k, "learn", "add", ["cnt", 5]) == 5
    assert client.apply(k, "learn", "add", ["cnt", 2]) == 7
    assert client.get(k)[2] == {"cnt": 7} and client.get(k)[1]["gen"] == 2
    # 메타데이터: record.gen/ttl/setname/digest(Bytes userdata 20B)/key(SEND 로 저장된 키만)/numbins
    m = client.apply(k, "learn", "meta", [])
    assert m == {"gen": 2, "ttl": 0, "set": s, "digest_type": "userdata", "digest_len": 20, "bins": 1}     # ttl 0 = never 가 아니라 "없음"으로 보인다, key 없음
    client.put(k, {"cnt": 7}, policy={"key": aerospike.POLICY_KEY_SEND})
    assert client.apply(k, "learn", "meta", [])["key"] == "u1"
    # 없는 레코드에 읽기만 하는 UDF 를 걸면 오류가 아니라 gen 0 의 빈 레코드가 보인다
    assert client.apply((NS, s, "nope"), "learn", "meta", [])["gen"] == 0 and client.exists((NS, s, "nope"))[1] is None
    # 인자 타입: int → number, str → string, list/map → userdata
    assert client.apply(k, "learn", "types", [1, "s", [1, {"a": 1}]]) == ["number", "string", "userdata", "1", "s"]
    # TTL 변경, 조건부 삭제
    assert client.apply(k, "learn", "set_ttl", [300]) == 0 and client.get(k)[1]["ttl"] == 300     # record.ttl 은 update 전 값(0) 을 돌려준다
    assert client.apply(k, "learn", "delete_if", ["cnt", 1]) is False
    assert client.apply(k, "learn", "delete_if", ["cnt", 7]) is True and client.exists(k)[1] is None
    # 오류: Lua error() 든 없는 함수든 없는 모듈이든 전부 UDFError(100) 이고 메시지로 구분한다
    with pytest.raises(ex.UDFError) as e:
        client.apply(k, "learn", "fail", [])
    assert e.value.code == 100 and "boom from lua" in e.value.msg and "learn.lua:" in e.value.msg
    with pytest.raises(ex.UDFError, match="function not found"):
        client.apply(k, "learn", "nofunc", [])
    with pytest.raises(ex.UDFError, match="Execution Error 1"):
        client.apply(k, "nomod", "x", [])
    # 샌드박스: os/io/loadstring 은 없고(nil) debug 만 남아 있다. 다른 레코드를 읽는 aerospike.get 도 없다
    assert client.apply(k, "learn", "sandbox", []) == {"os": "nil", "io": "nil", "loadstring": "nil", "debug": "function"} or \
        client.apply(k, "learn", "sandbox", [])["os"] == "nil"
    assert client.apply(k, "learn", "read_other", []) == "nil"
    st = ns_stats(client)
    assert int(st["client_udf_complete"]) > 0 and int(st["client_udf_error"]) >= 3


def test_stream_udf_aggregation(client, setname, sindex, udfs):
    """stream UDF: 각 노드가 자기 파티션의 레코드 스트림에 map/filter/reduce 를 적용하고 클라이언트가 노드별 결과를 reduce 로 합친다."""
    s = setname("07")
    for i in range(20):
        client.put((NS, s, i), {"age": 20 + i, "city": f"c{i % 3}"})

    def agg(fn, pred=None):
        q = client.query(NS, s)
        if pred:
            q.where(pred)
        q.apply("agg", fn)
        return q.results()

    assert agg("count") == [20]
    assert agg("sum_age") == [sum(range(20, 40))]
    assert agg("count_adults") == [10]                                       # filter(age >= 30)
    assert agg("count_by_city") == [{"c0": 7, "c1": 7, "c2": 6}]                # map.merge 로 노드별 맵 합치기
    sindex(s, "age", aerospike.INDEX_INTEGER, "age")
    assert agg("count", p.between("age", 30, 39)) == [10]                        # 인덱스로 좁힌 뒤 집계
    assert int(ns_stats(client)["si_query_aggr_complete"]) >= 1 and int(ns_stats(client)["pi_query_aggr_complete"]) >= 4


def test_background_udf_and_ops(client, setname, sindex, udfs):
    """백그라운드 잡: 서버가 레코드를 돌며 UDF/쓰기 연산을 적용하고 클라이언트엔 job id 만 돌아온다. job_info 로 진행률을 본다."""
    s = setname("07")
    for i in range(20):
        client.put((NS, s, i), {"age": 20 + i})
    sindex(s, "age", aerospike.INDEX_INTEGER, "age")
    jid = client.query_apply(NS, s, p.between("age", 20, 29), "learn", "add", ["cnt", 100])
    assert isinstance(jid, int)
    ji = _wait_job(client, jid)
    assert ji == {"status": aerospike.JOB_STATUS_COMPLETED, "progress_pct": 100, "records_read": 10}
    assert sum(1 for r in client.query(NS, s).results() if r[2].get("cnt") == 100) == 10
    # UDF 없이 add_ops 쓰기 연산만으로도 된다 (execute_background). 포그라운드 쿼리에는 쓰기 연산을 못 붙인다
    q = client.query(NS, s)
    q.where(p.between("age", 30, 39))
    q.add_ops([op.increment("age", 1000)])
    ji = _wait_job(client, q.execute_background())
    assert ji["records_read"] == 10 and sum(1 for r in client.query(NS, s).results() if r[2]["age"] > 1000) == 10
    # 완료된 잡은 query-show 에 남는다 (query-max-done 100). jobs: 는 8.x 에 없다
    show = info(client, f"query-show:trid={jid}")
    assert "status=done(ok)" in show and "job-type=background-udf" in show and "recs-succeeded=10" in show
    assert "si_query_udf_bg_complete" in ns_stats(client) and int(ns_stats(client)["si_query_ops_bg_complete"]) >= 1
    with pytest.raises(ex.InvalidRequest):
        info(client, "jobs:module=query")
    # 전체 셋 대상은 scan_apply(= where 없는 query_apply)
    ji = _wait_job(client, client.scan_apply(NS, s, "learn", "add", ["seen", 1]))
    assert ji["records_read"] == 20
    # batch_apply: 여러 키에 record UDF 를 한 번에 (결과는 SUCCESS bin 에)
    res = client.batch_apply([(NS, s, i) for i in range(3)], "learn", "add", ["cnt", 1])
    assert [r.record[2] for r in res.batch_records] == [{"SUCCESS": 101}, {"SUCCESS": 101}, {"SUCCESS": 101}]


def test_truncate_is_lut_based(client, setname):
    """truncate(ns, set, nanos): 그 시각 이전에 마지막으로 갱신된 레코드만 지운다(비동기). 미래 시각은 거부."""
    s = setname("07")
    client.put((NS, s, "late"), {"a": 1})
    time.sleep(0.05)
    cut = time.time_ns()
    time.sleep(0.05)
    client.put((NS, s, "later"), {"a": 1})
    assert client.truncate(NS, s, cut) == 0
    wait_for(lambda: client.exists((NS, s, "late"))[1] is None, what="truncated")
    assert client.exists((NS, s, "later"))[1] is not None
    assert int(set_stats(client, NS, s)["truncate_lut"]) > 0                                    # 셋에 기준 시각이 남아 그보다 오래된 쓰기(복제 지연 등) 도 거른다
    with pytest.raises(ex.InvalidRequest, match="would truncate in the future"):
        client.truncate(NS, s, time.time_ns() + 10**12)
    client.put((NS, s, "late"), {"a": 2})                                                         # 새 쓰기는 LUT 가 더 크므로 살아 있다
    assert client.get((NS, s, "late"))[2] == {"a": 2}
