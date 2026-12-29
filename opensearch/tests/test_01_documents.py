"""notes/01-documents.md 의 증거: index/get/update/delete, _id 자동 생성, 버전/seq_no 낙관적 동시성, update 의 doc/script/upsert, refresh 와 가시성, tombstone, _mget."""
import time

import pytest
from opensearchpy import ConflictError, NotFoundError, RequestError

from conftest import wait_for


@pytest.fixture(scope="module")
def idx(osc):
    name = "learn-docs-" + __import__("uuid").uuid4().hex[:8]
    osc.indices.create(index=name, body={"settings": {"number_of_replicas": 0, "refresh_interval": "1s"}})
    yield name
    osc.indices.delete(index=name, ignore_unavailable=True)


def test_index_creates_then_overwrites(osc, idx):
    r1 = osc.index(index=idx, id="a", body={"n": 1}, refresh=True)
    assert r1["result"] == "created" and r1["_version"] == 1 and (r1["_seq_no"], r1["_primary_term"]) == (0, 1)
    r2 = osc.index(index=idx, id="a", body={"n": 2}, refresh=True)   # PUT 은 통째로 덮어쓴다 (merge 아님)
    assert r2["result"] == "updated" and r2["_version"] == 2 and r2["_seq_no"] == 1
    assert osc.get(index=idx, id="a")["_source"] == {"n": 2}


def test_auto_id_and_op_type_create(osc, idx):
    r = osc.index(index=idx, body={"auto": True})           # id 없이 POST → 서버가 20자 base64 id 를 만든다
    assert r["result"] == "created" and len(r["_id"]) == 20
    assert osc.get(index=idx, id=r["_id"])["_source"] == {"auto": True}

    assert osc.create(index=idx, id="c", body={"x": 1})["result"] == "created"   # create = 없을 때만
    with pytest.raises(ConflictError) as e:
        osc.create(index=idx, id="c", body={"x": 2})
    assert e.value.status_code == 409 and e.value.error == "version_conflict_engine_exception"
    with pytest.raises(ConflictError):
        osc.index(index=idx, id="c", body={"x": 2}, op_type="create")           # index(op_type=create) 도 같다


def test_get_is_realtime_search_is_not(osc, idx):
    """get 은 translog 를 보므로 refresh 전에도 최신 값. search 는 refresh 된 세그먼트만 본다."""
    osc.index(index=idx, id="rt", body={"v": 1}, refresh=True)
    osc.index(index=idx, id="rt", body={"v": 2})                              # refresh 없음
    assert osc.get(index=idx, id="rt")["_source"] == {"v": 2}                   # realtime=true 기본
    assert osc.get(index=idx, id="rt", realtime=False)["_source"] == {"v": 1}   # realtime=false 면 refresh 전 값
    hit = osc.search(index=idx, body={"query": {"term": {"_id": "rt"}}})["hits"]["hits"][0]
    assert hit["_source"] == {"v": 1}
    # refresh_interval=1s 라 곧 보인다 (wait_for 는 그 refresh 를 기다리는 것)
    wait_for(lambda: osc.search(index=idx, body={"query": {"term": {"_id": "rt"}}})["hits"]["hits"][0]["_source"] == {"v": 2},
             timeout=5, what="refresh 뒤 검색 가시성")


def test_refresh_options(osc, idx):
    """refresh=true 는 즉시(비용 큼), wait_for 는 다음 주기 refresh 를 기다림, false(기본) 는 안 기다림."""
    t = time.monotonic()
    osc.index(index=idx, id="wf", body={"k": 1}, refresh="wait_for")
    elapsed = time.monotonic() - t
    assert osc.search(index=idx, body={"query": {"term": {"_id": "wf"}}})["hits"]["total"]["value"] == 1
    assert elapsed < 1.5          # refresh_interval 1s 안에서 돌아온다
    r = osc.index(index=idx, id="wf2", body={"k": 1}, refresh=False)
    assert r["forced_refresh"] is False if "forced_refresh" in r else True
    assert osc.index(index=idx, id="wf3", body={"k": 1}, refresh=True)["forced_refresh"] is True


def test_partial_update_doc_noop_and_script(osc, idx):
    osc.index(index=idx, id="u", body={"title": "t", "views": 1, "tags": ["a"]}, refresh=True)
    r = osc.update(index=idx, id="u", body={"doc": {"views": 2}})               # 부분 병합: 다른 필드 유지
    assert r["result"] == "updated" and r["_version"] == 2
    assert osc.get(index=idx, id="u")["_source"] == {"title": "t", "views": 2, "tags": ["a"]}

    r = osc.update(index=idx, id="u", body={"doc": {"views": 2}})               # 같은 값 → noop, 버전 그대로
    assert r["result"] == "noop" and r["_version"] == 2
    r = osc.update(index=idx, id="u", body={"doc": {"views": 2}, "detect_noop": False})
    assert r["result"] == "updated" and r["_version"] == 3

    r = osc.update(index=idx, id="u", body={"script": {"source": "ctx._source.views += params.by; ctx._source.tags.add(params.tag)",
                                                       "params": {"by": 10, "tag": "b"}}})
    assert r["_version"] == 4
    assert osc.get(index=idx, id="u")["_source"] == {"title": "t", "views": 12, "tags": ["a", "b"]}

    r = osc.update(index=idx, id="u", body={"script": "if (ctx._source.views > 5) { ctx.op = 'delete' }"})   # 스크립트가 삭제를 결정
    assert r["result"] == "deleted"
    assert not osc.exists(index=idx, id="u")


def test_update_missing_needs_upsert(osc, idx):
    with pytest.raises(NotFoundError) as e:
        osc.update(index=idx, id="nope", body={"doc": {"a": 1}})
    assert e.value.error == "document_missing_exception"
    r = osc.update(index=idx, id="nope", body={"doc": {"a": 1}, "doc_as_upsert": True})
    assert r["result"] == "created"
    # 스크립트 + upsert: 없으면 upsert 문서가 들어가고 스크립트는 안 돈다 (scripted_upsert 가 아니면)
    r = osc.update(index=idx, id="cnt", body={"script": "ctx._source.n += 1", "upsert": {"n": 100}})
    assert r["result"] == "created" and osc.get(index=idx, id="cnt")["_source"] == {"n": 100}
    osc.update(index=idx, id="cnt", body={"script": "ctx._source.n += 1", "upsert": {"n": 100}})
    assert osc.get(index=idx, id="cnt")["_source"] == {"n": 101}


def test_optimistic_concurrency_with_seq_no(osc, idx):
    """_version 은 조건에 못 쓰고(내부 버전은 external 전용), if_seq_no + if_primary_term 으로 CAS 한다."""
    r = osc.index(index=idx, id="cas", body={"n": 0})
    seq, term = r["_seq_no"], r["_primary_term"]
    ok = osc.index(index=idx, id="cas", body={"n": 1}, if_seq_no=seq, if_primary_term=term)
    assert ok["result"] == "updated"
    with pytest.raises(ConflictError) as e:                              # 옛 seq_no 로 다시 쓰면 409
        osc.index(index=idx, id="cas", body={"n": 2}, if_seq_no=seq, if_primary_term=term)
    assert e.value.status_code == 409
    assert "current document has seqNo" in e.value.info["error"]["reason"]
    assert osc.get(index=idx, id="cas")["_source"] == {"n": 1}
    with pytest.raises(ConflictError):
        osc.update(index=idx, id="cas", body={"doc": {"n": 3}}, if_seq_no=seq, if_primary_term=term)
    # update 는 retry_on_conflict 로 재시도할 수 있다 (자기 안에서 get→수정→index 를 다시)
    assert osc.update(index=idx, id="cas", body={"doc": {"n": 3}}, retry_on_conflict=3)["result"] == "updated"


def test_external_versioning(osc, idx):
    """외부 시스템의 버전을 쓰려면 version_type=external: 주는 버전이 현재보다 커야만 쓴다."""
    assert osc.index(index=idx, id="ext", body={"s": "a"}, version=10, version_type="external")["_version"] == 10
    with pytest.raises(ConflictError):
        osc.index(index=idx, id="ext", body={"s": "b"}, version=10, version_type="external")   # 같거나 작으면 거부
    assert osc.index(index=idx, id="ext", body={"s": "c"}, version=12, version_type="external")["_version"] == 12
    with pytest.raises(RequestError) as e:                                 # 내부 버전에는 version= 조건을 못 건다
        osc.index(index=idx, id="ext", body={"s": "d"}, version=12)
    assert e.value.error == "action_request_validation_exception"


def test_delete_is_tombstone_version_continues(osc, idx):
    """삭제는 세그먼트에 삭제 표시(tombstone) 를 남긴다. 같은 id 를 다시 만들면 버전이 1 로 돌아가지 않고 이어진다 (index.gc_deletes 60s 동안)."""
    osc.index(index=idx, id="tomb", body={"a": 1})
    osc.index(index=idx, id="tomb", body={"a": 2})
    r = osc.delete(index=idx, id="tomb")
    assert r["result"] == "deleted" and r["_version"] == 3
    with pytest.raises(NotFoundError) as e:
        osc.delete(index=idx, id="tomb")                                   # 두 번 지우면 404 (result: not_found)
    assert e.value.info["result"] == "not_found" and e.value.info["_version"] == 4   # 그런데도 버전/seq_no 는 올라간다 (삭제 연산도 기록)
    r = osc.index(index=idx, id="tomb", body={"a": 3})
    assert r["result"] == "created" and r["_version"] == 5


def test_mget_and_missing(osc, idx):
    osc.index(index=idx, id="m1", body={"x": 1})
    osc.index(index=idx, id="m2", body={"x": 2})
    docs = osc.mget(index=idx, body={"ids": ["m1", "missing", "m2"]})["docs"]
    assert [d["found"] for d in docs] == [True, False, True]            # 없는 건 오류가 아니라 found: false
    assert docs[0]["_source"] == {"x": 1} and "_source" not in docs[1]
    assert osc.get(index=idx, id="m2", _source_includes="x")["_source"] == {"x": 2}
    assert osc.get(index=idx, id="m2", _source=False).get("_source") is None
