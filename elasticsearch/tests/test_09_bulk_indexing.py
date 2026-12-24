"""notes/09-bulk-indexing.md 의 증거: helpers.bulk/streaming/parallel, 부분 실패, _op_type, refresh 와 세그먼트, 삭제 마킹, forcemerge, translog/flush."""
import pytest
from elasticsearch import helpers
from elasticsearch.helpers import BulkIndexError


@pytest.fixture
def idx(index):
    return index(prefix="bulk", settings={"number_of_replicas": 0, "refresh_interval": "-1"},
                 mappings={"properties": {"n": {"type": "integer"}, "s": {"type": "keyword"}}})


def segments(es, idx):
    es.indices.refresh(index=idx)
    segs = es.indices.segments(index=idx)["indices"][idx]["shards"]["0"][0]["segments"]
    return {k: (v["num_docs"], v["deleted_docs"]) for k, v in segs.items()}


def test_bulk_partial_failure_raises_but_others_are_indexed(es, idx):
    actions = [{"_index": idx, "_id": str(i), "_source": {"n": i}} for i in range(5)]
    actions[2]["_source"] = {"n": "not-a-number"}                               # 한 건만 매핑 위반
    with pytest.raises(BulkIndexError) as e:
        helpers.bulk(es, actions)
    assert len(e.value.errors) == 1
    err = e.value.errors[0]["index"]
    assert err["_id"] == "2" and err["status"] == 400 and err["error"]["type"] == "document_parsing_exception"
    es.indices.refresh(index=idx)
    assert es.count(index=idx)["count"] == 4                                    # 나머지 4건은 들어갔다 (bulk 는 트랜잭션이 아니다)

    ok, errors = helpers.bulk(es, actions, raise_on_error=False, stats_only=False)
    assert ok == 4 and len(errors) == 1                                         # (성공 수, 실패 목록)


def test_op_types_and_item_level_status(es, idx):
    helpers.bulk(es, [{"_index": idx, "_id": "a", "_source": {"n": 1}}], refresh=True)
    actions = [
        {"_op_type": "create", "_index": idx, "_id": "a", "_source": {"n": 9}},            # 있으면 실패
        {"_op_type": "create", "_index": idx, "_id": "b", "_source": {"n": 2}},
        {"_op_type": "update", "_index": idx, "_id": "a", "doc": {"s": "upd"}},
        {"_op_type": "update", "_index": idx, "_id": "zzz", "doc": {"s": "x"}, "doc_as_upsert": True},
        {"_op_type": "delete", "_index": idx, "_id": "nope"},                               # 없는 문서 삭제: 404 지만 bulk 전체는 계속
        {"_op_type": "index", "_index": idx, "_id": "a", "_source": {"n": 3, "s": "re"}},
    ]
    results = list(helpers.streaming_bulk(es, actions, raise_on_error=False, refresh=True))
    status = [(ok, next(iter(item.values()))["status"]) for ok, item in results]
    assert status == [(False, 409), (True, 201), (True, 200), (True, 201), (False, 404), (True, 200)]
    assert results[0][1]["create"]["error"]["type"] == "version_conflict_engine_exception"
    assert es.get(index=idx, id="a")["_source"] == {"n": 3, "s": "re"} and es.get(index=idx, id="zzz")["_source"] == {"s": "x"}

    # 저수준 es.bulk: 응답에 errors 플래그와 항목별 결과. 액션 줄과 소스 줄이 번갈아 온다 (NDJSON)
    r = es.bulk(operations=[{"index": {"_index": idx, "_id": "c"}}, {"n": 5}, {"delete": {"_index": idx, "_id": "c"}}], refresh=True)
    assert r["errors"] is False and [i.popitem()[1]["result"] for i in r["items"]] == ["created", "deleted"]


def test_parallel_bulk_and_chunking(es, idx):
    actions = ({"_index": idx, "_id": str(i), "_source": {"n": i, "s": f"s{i % 7}"}} for i in range(5_000))
    results = list(helpers.parallel_bulk(es, actions, thread_count=4, chunk_size=500))
    assert len(results) == 5_000 and all(ok for ok, _ in results)
    es.indices.refresh(index=idx)
    assert es.count(index=idx)["count"] == 5_000


def test_refresh_creates_segments(es, idx):
    for i in range(3):
        helpers.bulk(es, [{"_index": idx, "_id": f"{i}-{j}", "_source": {"n": j}} for j in range(10)])
    assert es.count(index=idx)["count"] == 0                     # refresh 전: 검색 불가
    assert len(segments(es, idx)) == 1                           # refresh 한 번 → 세그먼트 하나 (3번의 bulk 가 한 버퍼에)

    for i in range(3):
        helpers.bulk(es, [{"_index": idx, "_id": f"r{i}-{j}", "_source": {"n": j}} for j in range(10)], refresh=True)
    assert len(segments(es, idx)) == 4                           # bulk 마다 refresh → 세그먼트 3개 추가 (작은 세그먼트 양산)
    assert sum(n for n, _ in segments(es, idx).values()) == 60


def test_segments_are_immutable_delete_marks_until_forcemerge(es, idx):
    helpers.bulk(es, [{"_index": idx, "_id": str(j), "_source": {"n": j}} for j in range(10)], refresh=True)
    helpers.bulk(es, [{"_index": idx, "_id": str(j), "_source": {"n": j}} for j in range(10, 20)], refresh=True)
    assert sorted(segments(es, idx).values()) == [(10, 0), (10, 0)]
    es.delete(index=idx, id="3")
    es.index(index=idx, id="4", document={"n": 400})               # 갱신 = 옛 문서 삭제 마킹 + 새 문서 (새 세그먼트에)
    es.indices.refresh(index=idx)
    segs = segments(es, idx)
    assert sorted(segs.values()) == [(1, 1), (8, 2), (10, 0)]       # 첫 세그먼트는 그대로 두고 2건만 "지워짐" 표시. 새 세그먼트엔 새 4 + delete 의 tombstone 문서(soft delete, 복구 이력용) 하나
    stats = es.indices.stats(index=idx, metric="docs")["indices"][idx]["primaries"]["docs"]
    assert (stats["count"], stats["deleted"]) == (19, 3)            # deleted 3 = 옛 3, 옛 4, tombstone
    assert es.count(index=idx)["count"] == 19                       # 검색엔 안 보인다

    es.indices.forcemerge(index=idx, max_num_segments=1)
    assert list(segments(es, idx).values()) == [(19, 3)]            # 세그먼트는 하나로 합쳐지지만 soft-delete 된 문서는 이력 보존(retention lease)을 위해 남는다
    es.indices.forcemerge(index=idx, only_expunge_deletes=True)
    assert list(segments(es, idx).values()) == [(19, 3)]            # only_expunge_deletes 도 마찬가지 (retention_lease.period=0s 로 만들어도 같았다)


def test_refresh_vs_flush_translog(es, idx):
    tl = lambda: es.indices.stats(index=idx, metric="translog")["indices"][idx]["primaries"]["translog"]
    assert tl()["uncommitted_operations"] == 0
    helpers.bulk(es, [{"_index": idx, "_id": str(j), "_source": {"n": j}} for j in range(10)])
    assert tl()["uncommitted_operations"] == 10                      # translog 에 기록됨 (장애 시 재생용)
    es.indices.refresh(index=idx)
    assert tl()["uncommitted_operations"] == 10                      # refresh 는 검색 가능하게 할 뿐 커밋(fsync)이 아니다
    assert es.count(index=idx)["count"] == 10
    es.indices.flush(index=idx)
    assert tl()["uncommitted_operations"] == 0                       # flush = Lucene commit + translog 정리
    assert es.count(index=idx)["count"] == 10
