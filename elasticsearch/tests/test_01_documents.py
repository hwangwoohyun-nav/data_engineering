"""notes/01-documents.md 의 증거: 문서 CRUD, _version/_seq_no/_primary_term 와 낙관적 동시성, update 의 종류, refresh 와 가시성."""
import re

import pytest
from elasticsearch import ConflictError, ConnectionTimeout, NotFoundError


@pytest.fixture
def idx(index):
    # replica 0 (단일 노드), refresh 는 테스트가 직접 제어한다
    return index(prefix="doc", settings={"number_of_replicas": 0, "refresh_interval": "-1"})


def test_auto_id_and_result_codes(es, idx):
    r = es.index(index=idx, document={"title": "a"})
    assert r["result"] == "created" and r["_version"] == 1
    assert re.fullmatch(r"[A-Za-z0-9_-]{20}", r["_id"])     # 자동 id: 20자 URL-safe base64

    r2 = es.index(index=idx, id="k1", document={"title": "v1"})
    r3 = es.index(index=idx, id="k1", document={"title": "v2"})   # 같은 id 로 index = 통째로 교체
    assert (r2["result"], r2["_version"]) == ("created", 1)
    assert (r3["result"], r3["_version"]) == ("updated", 2)
    assert es.get(index=idx, id="k1")["_source"] == {"title": "v2"}

    with pytest.raises(ConflictError) as e:
        es.create(index=idx, id="k1", document={"title": "v3"})   # create 는 있으면 실패 (PUT .../_create/k1)
    assert e.value.meta.status == 409
    assert e.value.body["error"]["type"] == "version_conflict_engine_exception"


def test_seq_no_primary_term_optimistic_concurrency(es, idx):
    r = es.index(index=idx, id="k", document={"n": 0})
    seq, term = r["_seq_no"], r["_primary_term"]
    assert term == 1                                             # primary 가 바뀐 적 없으면 1

    ok = es.index(index=idx, id="k", document={"n": 1}, if_seq_no=seq, if_primary_term=term)
    assert ok["_seq_no"] == seq + 1                              # 샤드 단위 일련번호가 1 증가

    with pytest.raises(ConflictError):                           # 낡은 seq_no 로 쓰면 409
        es.index(index=idx, id="k", document={"n": 2}, if_seq_no=seq, if_primary_term=term)
    assert es.get(index=idx, id="k")["_source"] == {"n": 1}

    # 삭제도 seq_no 를 소비한다 (샤드의 모든 쓰기 연산이 한 줄로 번호 매겨짐)
    d = es.delete(index=idx, id="k")
    assert d["_seq_no"] == seq + 2


def test_external_version(es, idx):
    """내 시스템의 버전 번호를 그대로 쓰는 version_type=external: 더 큰 값만 받는다."""
    r = es.index(index=idx, id="e", document={"v": "a"}, version=5, version_type="external")
    assert r["_version"] == 5
    with pytest.raises(ConflictError):
        es.index(index=idx, id="e", document={"v": "b"}, version=3, version_type="external")
    with pytest.raises(ConflictError):                           # 같은 값도 거부 (external_gte 는 허용)
        es.index(index=idx, id="e", document={"v": "b"}, version=5, version_type="external")
    assert es.index(index=idx, id="e", document={"v": "c"}, version=9, version_type="external")["_version"] == 9


def test_update_partial_noop_script_upsert(es, idx):
    es.index(index=idx, id="u", document={"title": "t", "views": 1, "tags": ["x"]})

    r = es.update(index=idx, id="u", doc={"views": 2})             # 부분 갱신: 나머지 필드 유지
    assert r["result"] == "updated" and r["_version"] == 2
    assert es.get(index=idx, id="u")["_source"] == {"title": "t", "views": 2, "tags": ["x"]}

    r = es.update(index=idx, id="u", doc={"views": 2})             # 같은 값이면 noop, version 그대로
    assert r["result"] == "noop" and r["_version"] == 2

    r = es.update(index=idx, id="u", script={"source": "ctx._source.views += params.by", "params": {"by": 10}})
    assert r["_version"] == 3
    assert es.get(index=idx, id="u")["_source"]["views"] == 12

    with pytest.raises(NotFoundError):
        es.update(index=idx, id="missing", doc={"views": 1})
    r = es.update(index=idx, id="missing", doc={"views": 1}, doc_as_upsert=True)
    assert r["result"] == "created"
    r = es.update(index=idx, id="missing2", script={"source": "ctx._source.views += 1"}, upsert={"views": 100})
    assert r["result"] == "created" and es.get(index=idx, id="missing2")["_source"] == {"views": 100}   # upsert 땐 script 안 돎


def test_delete_and_version_continues(es, idx):
    es.index(index=idx, id="d", document={"a": 1})
    assert es.delete(index=idx, id="d")["result"] == "deleted"
    with pytest.raises(NotFoundError) as e:
        es.delete(index=idx, id="d")
    assert e.value.body["result"] == "not_found"
    assert e.value.body["_version"] == 3     # not_found 인 delete 도 version 을 올린다 (tombstone 갱신)
    assert not es.exists(index=idx, id="d")

    r = es.index(index=idx, id="d", document={"a": 2})
    assert r["result"] == "created"
    assert r["_version"] == 4        # 삭제 tombstone 이 version 을 기억한다 (index.gc_deletes 기본 60s 동안). 1 로 돌아가지 않는다


def test_refresh_controls_search_visibility(es, idx):
    es.index(index=idx, id="1", document={"a": 1})
    count = lambda: es.count(index=idx)["count"]
    assert count() == 0                                          # refresh_interval=-1: 자동 refresh 없음
    assert es.get(index=idx, id="1")["_source"] == {"a": 1}      # get 은 realtime (translog 조회)
    with pytest.raises(NotFoundError):                            # realtime 끄면 검색과 같은 시점 → 404
        es.get(index=idx, id="1", realtime=False)

    es.index(index=idx, id="2", document={"a": 2}, refresh=True)   # 즉시 refresh (비용 큼)
    assert count() == 2                                            # 1 도 같이 보인다 (refresh 는 샤드 단위)

    # wait_for 는 "다음 refresh 까지 기다림". refresh_interval=-1 이면 다음 refresh 가 없어 영원히 기다린다 (강제 refresh 아님!)
    with pytest.raises(ConnectionTimeout):
        es.options(request_timeout=2).index(index=idx, id="3", document={"a": 3}, refresh="wait_for")
    assert es.get(index=idx, id="3")["found"]                    # 색인은 이미 끝났고 응답만 막혀 있던 것
    es.indices.refresh(index=idx)                                 # 명시 refresh 가 기다리던 요청도 풀어 준다
    assert count() == 3


def test_wait_for_returns_with_periodic_refresh(es, index):
    """refresh_interval 이 있으면 wait_for 는 그 주기 안에 돌아온다 (1s 설정 → 1초 안팎)."""
    import time
    idx = index(prefix="wf", settings={"number_of_replicas": 0, "refresh_interval": "1s"})
    t = time.monotonic()
    es.index(index=idx, id="1", document={"a": 1}, refresh="wait_for")
    assert time.monotonic() - t < 2.5
    assert es.count(index=idx)["count"] == 1


def test_by_query_sees_only_refreshed_docs(es, idx):
    es.index(index=idx, id="1", document={"a": 1})
    r = es.delete_by_query(index=idx, query={"match_all": {}})
    assert r["deleted"] == 0                                     # 검색이 못 보니 못 지운다
    es.indices.refresh(index=idx)
    r = es.update_by_query(index=idx, script={"source": "ctx._source.a = 9"}, refresh=True)
    assert r["updated"] == 1
    assert es.get(index=idx, id="1")["_source"]["a"] == 9
    assert es.delete_by_query(index=idx, query={"match_all": {}})["deleted"] == 1


def test_delete_by_query_conflicts_on_concurrent_change(es, idx):
    """_by_query 는 스냅샷(seq_no)을 잡고 돌다가 그 사이 바뀐 문서는 version_conflict 로 건너뛴다 (conflicts=proceed)."""
    es.index(index=idx, id="1", document={"a": 1}, refresh=True)
    # by_query 가 보는 스냅샷(refresh 된 상태) 뒤에 문서를 바꾸면 seq_no 가 달라 충돌
    es.index(index=idx, id="1", document={"a": 2})               # refresh 안 함: 검색엔 옛 버전, 실제는 새 버전
    r = es.delete_by_query(index=idx, query={"match_all": {}}, conflicts="proceed")
    assert r["version_conflicts"] == 1 and r["deleted"] == 0
    assert es.get(index=idx, id="1")["_source"] == {"a": 2}
