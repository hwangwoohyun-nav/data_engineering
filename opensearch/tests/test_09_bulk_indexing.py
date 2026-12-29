"""notes/09-bulk-indexing.md 의 증거: bulk API 의 항목별 결과, helpers.bulk/streaming_bulk/parallel_bulk 와 부분 실패, _op_type, refresh_interval=-1 적재, translog/refresh/flush/세그먼트/forcemerge, concurrent segment search 설정."""
import uuid

import pytest
from opensearchpy.helpers import BulkIndexError, bulk, parallel_bulk, streaming_bulk


def segs(osc, name):
    return osc.cat.segments(index=name, format="json", h="segment,docs.count,docs.deleted,committed,searchable")


def translog(osc, name):
    return osc.indices.stats(index=name, metric="translog")["indices"][name]["total"]["translog"]


def test_bulk_api_item_results(osc, index):
    """bulk 는 HTTP 200 이어도 항목마다 성공/실패가 다르다. errors: true 면 items 를 훑어야 한다."""
    name = index(prefix="bulk", settings={"number_of_replicas": 0}, mappings={"properties": {"v": {"type": "integer"}}})
    actions = [{"index": {"_index": name, "_id": "1"}}, {"v": 1},
               {"index": {"_index": name, "_id": "2"}}, {"v": "bad"},              # 매핑 오류 → 이 항목만 실패
               {"create": {"_index": name, "_id": "1"}}, {"v": 9},                 # 이미 있음 → 409
               {"update": {"_index": name, "_id": "1"}}, {"doc": {"w": 2}},
               {"delete": {"_index": name, "_id": "zzz"}}]                          # 없는 문서 → 404 (오류 아님)
    r = osc.bulk(body=actions, refresh=True)
    assert r["errors"] is True
    results = [(next(iter(i)), i[next(iter(i))]["status"], i[next(iter(i))].get("error", {}).get("type")) for i in r["items"]]
    assert results == [("index", 201, None), ("index", 400, "mapper_parsing_exception"), ("create", 409, "version_conflict_engine_exception"),
                       ("update", 200, None), ("delete", 404, None)]
    assert osc.get(index=name, id="1")["_source"] == {"v": 1, "w": 2}
    assert not osc.exists(index=name, id="2")


def test_helpers_bulk_partial_failure(osc, index):
    name = index(prefix="hb", settings={"number_of_replicas": 0}, mappings={"properties": {"v": {"type": "integer"}}})
    docs = [{"_index": name, "_id": str(i), "v": i} for i in range(10)] + [{"_index": name, "_id": "bad", "v": "x"}]
    with pytest.raises(BulkIndexError) as e:                                        # 기본 raise_on_error=True: 끝까지 보낸 뒤 실패 목록으로 예외
        bulk(osc, docs, refresh=True)
    assert len(e.value.errors) == 1 and e.value.errors[0]["index"]["error"]["type"] == "mapper_parsing_exception"
    assert osc.count(index=name)["count"] == 10                                      # 나머지는 들어갔다
    ok, errors = bulk(osc, [{"_index": name, "_id": "11", "v": 11}, {"_index": name, "_id": "bad2", "v": "x"}], raise_on_error=False, refresh=True)
    assert ok == 1 and len(errors) == 1
    ok, failed = bulk(osc, [{"_index": name, "_id": "12", "v": 12}], stats_only=True, refresh=True)
    assert (ok, failed) == (1, 0)
    # _op_type: index(기본)/create/update/delete, _source 대신 doc/upsert
    actions = [{"_op_type": "create", "_index": name, "_id": "12", "v": 0},                       # 이미 있음 → 409
               {"_op_type": "update", "_index": name, "_id": "12", "doc": {"w": 1}},
               {"_op_type": "update", "_index": name, "_id": "new", "doc": {"w": 1}, "doc_as_upsert": True},
               {"_op_type": "delete", "_index": name, "_id": "0"}]
    ok, errors = bulk(osc, actions, raise_on_error=False, refresh=True)
    assert ok == 3 and errors[0]["create"]["status"] == 409
    assert osc.get(index=name, id="12")["_source"] == {"v": 12, "w": 1} and osc.exists(index=name, id="new") and not osc.exists(index=name, id="0")


def test_streaming_and_parallel_bulk(osc, index):
    name = index(prefix="sb", settings={"number_of_replicas": 0})
    # streaming_bulk 은 항목마다 (ok, item) 을 yield 하므로 진행 상황/실패를 바로 처리할 수 있다. chunk_size 로 요청 크기 조절
    results = list(streaming_bulk(osc, ({"_index": name, "_id": str(i), "v": i} for i in range(1000)), chunk_size=300, raise_on_error=False))
    assert len(results) == 1000 and all(ok for ok, _ in results)
    assert results[0][1]["index"]["result"] == "created"
    # parallel_bulk 은 스레드 풀로 chunk 를 동시에 보낸다 (제너레이터라 소비해야 돈다)
    results = list(parallel_bulk(osc, ({"_index": name, "_id": f"p{i}", "v": i} for i in range(1000)), thread_count=4, chunk_size=250))
    assert len(results) == 1000 and all(ok for ok, _ in results)
    osc.indices.refresh(index=name)
    assert osc.count(index=name)["count"] == 2000


def test_translog_refresh_flush_segments(osc, index):
    """쓰기 경로: translog(append, fsync) + 메모리 버퍼 → refresh 로 세그먼트(검색 가능, 미커밋) → flush 로 Lucene commit(디스크 영속) + translog 비움."""
    name = index(prefix="tl", settings={"number_of_replicas": 0, "number_of_shards": 1, "refresh_interval": "-1"})   # 대량 적재: 주기 refresh 끔
    bulk(osc, ({"_index": name, "_id": str(i), "v": i} for i in range(100)))
    assert osc.count(index=name)["count"] == 0                                        # refresh 전엔 검색 불가 (count 도 검색)
    assert osc.get(index=name, id="7")["found"]                                       # get 은 translog 에서 읽는다
    assert translog(osc, name)["uncommitted_operations"] == 100
    assert [s for s in segs(osc, name) if s["searchable"] == "true"] == []
    osc.indices.refresh(index=name)
    s = segs(osc, name)
    assert len(s) == 1 and s[0]["docs.count"] == "100" and s[0]["searchable"] == "true" and s[0]["committed"] == "false"   # 검색은 되지만 아직 commit 아님
    assert osc.count(index=name)["count"] == 100
    assert translog(osc, name)["uncommitted_operations"] == 100                       # refresh 는 translog 를 비우지 않는다

    osc.delete(index=name, id="0")
    osc.index(index=name, id="100", body={"v": 100})
    osc.indices.refresh(index=name)
    s = {x["segment"]: x for x in segs(osc, name)}
    assert len(s) == 2                                                                 # 세그먼트는 불변: 새 쓰기는 새 세그먼트
    assert s["_0"]["docs.deleted"] == "1" and s["_0"]["docs.count"] == "99"             # 삭제는 옛 세그먼트에 표시만
    osc.indices.flush(index=name)
    assert all(x["committed"] == "true" for x in segs(osc, name))
    assert translog(osc, name)["uncommitted_operations"] == 0                         # flush = commit + translog 정리

    osc.indices.forcemerge(index=name, max_num_segments=1)
    osc.indices.refresh(index=name)                                                   # 머지 결과는 refresh 뒤 보인다
    s = segs(osc, name)
    assert len(s) == 1 and s[0]["docs.count"] == "100"
    assert s[0]["docs.deleted"] == "2"                                                 # soft_deletes: 지운 원본 + 삭제 tombstone 문서가 복구 이력으로 12h(retention lease) 보존 → 머지해도 안 사라진다
    stats = osc.indices.stats(index=name, metric="refresh,flush,merge")["indices"][name]["total"]
    assert stats["refresh"]["total"] >= 3 and stats["flush"]["total"] >= 1 and stats["merges"]["total"] >= 1
    osc.indices.put_settings(index=name, body={"index.refresh_interval": "1s"})       # 적재 끝나면 되돌린다


def test_concurrent_segment_search_setting(osc, index):
    """OpenSearch 2.12+: 샤드 안의 세그먼트들을 여러 스레드로 나눠 검색하는 옵션. 클러스터 기본 mode=auto(집계 등 무거운 요청만), 인덱스 단위로 all/none 지정 가능."""
    name = index(prefix="css", settings={"number_of_replicas": 0})
    css = osc.cluster.get_settings(include_defaults=True)["defaults"]["search"]["concurrent_segment_search"]
    assert css["mode"] == "auto" and css["partition_strategy"] == "balanced"
    assert osc.indices.get_settings(index=name, include_defaults=True)[name]["defaults"]["index"]["search"]["concurrent_segment_search"]["mode"] == "none"
    osc.indices.put_settings(index=name, body={"index.search.concurrent_segment_search.mode": "all"})
    assert osc.indices.get_settings(index=name)[name]["settings"]["index"]["search"]["concurrent_segment_search"]["mode"] == "all"
    bulk(osc, ({"_index": name, "_id": str(i), "v": i} for i in range(100)), refresh=True)
    r = osc.search(index=name, body={"query": {"match_all": {}}, "aggs": {"m": {"max": {"field": "v"}}}, "profile": True})
    assert r["aggregations"]["m"]["value"] == 99
    assert "searches" in r["profile"]["shards"][0]                                     # 결과는 같고 profile 로 실행 방식을 본다
