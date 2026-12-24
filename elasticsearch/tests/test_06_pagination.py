"""notes/06-pagination.md 의 증거: from/size 와 max_result_window, track_total_hits 상한, 정렬과 tiebreaker, search_after + PIT, scroll, helpers.scan."""
import pytest
from elasticsearch import BadRequestError, helpers

N = 12_000


@pytest.fixture(scope="module")
def idx(es):
    name = "learn-page06"
    es.indices.delete(index=name, ignore_unavailable=True)
    es.indices.create(index=name, settings={"number_of_replicas": 0, "number_of_shards": 2, "refresh_interval": "-1"},
                      mappings={"properties": {"n": {"type": "integer"}, "g": {"type": "keyword"}}})
    helpers.bulk(es, ({"_index": name, "_id": str(i), "_source": {"n": i, "g": f"g{i % 10}"}} for i in range(N)))
    es.indices.refresh(index=name)
    yield name
    es.indices.delete(index=name)


def test_from_size_window_limit(es, idx):
    page = es.search(index=idx, query={"match_all": {}}, sort=[{"n": "asc"}], from_=9_990, size=10)["hits"]["hits"]
    assert [h["_source"]["n"] for h in page] == list(range(9_990, 10_000))
    with pytest.raises(BadRequestError) as e:
        es.search(index=idx, query={"match_all": {}}, sort=[{"n": "asc"}], from_=10_000, size=1)
    assert "Result window is too large" in str(e.value) and "index.max_result_window" in str(e.value)
    es.indices.put_settings(index=idx, settings={"index.max_result_window": 20_000})     # 동적 설정. 하지만 비용(from+size 를 샤드마다 모아 정렬)은 그대로
    assert es.search(index=idx, query={"match_all": {}}, sort=[{"n": "asc"}], from_=N - 1, size=1)["hits"]["hits"][0]["_source"]["n"] == N - 1
    es.indices.put_settings(index=idx, settings={"index.max_result_window": None})


def test_track_total_hits_caps_at_10000(es, idx):
    t = es.search(index=idx, query={"match_all": {}}, size=0)["hits"]["total"]
    assert t == {"value": 10_000, "relation": "gte"}                       # 정확히 세는 걸 10000 에서 멈춘다
    t = es.search(index=idx, query={"match_all": {}}, size=0, track_total_hits=True)["hits"]["total"]
    assert t == {"value": N, "relation": "eq"}
    t = es.search(index=idx, query={"match_all": {}}, size=0, track_total_hits=100)["hits"]["total"]
    assert t == {"value": 100, "relation": "gte"}
    assert es.count(index=idx)["count"] == N                               # count API 는 항상 정확


def test_sort_on_id_is_disallowed_use_doc_or_tiebreaker(es, idx):
    with pytest.raises(BadRequestError) as e:
        es.search(index=idx, size=1, sort=[{"_id": "asc"}])
    assert "Fielddata access on the _id field is disallowed" in str(e.value)
    r = es.search(index=idx, size=3, sort=["_doc"])                       # 색인 순서(세그먼트 내부 순서): 가장 싼 정렬
    assert [h["_score"] for h in r["hits"]["hits"]] == [None] * 3           # 정렬하면 점수 계산 안 함
    assert sorted(h["sort"][0] for h in r["hits"]["hits"]) == [0, 0, 1]  # _doc 은 샤드 안의 번호: 2 샤드라 0 이 둘 (샤드 간 순서는 정의 안 됨)
    # g 로만 정렬하면 동점이라 페이지 경계가 불안정하다. 둘째 키(n)를 둬야 결정적
    r = es.search(index=idx, size=2, sort=[{"g": "asc"}, {"n": "desc"}])
    assert [h["_source"] for h in r["hits"]["hits"]] == [{"n": 11_990, "g": "g0"}, {"n": 11_980, "g": "g0"}]
    assert r["hits"]["hits"][0]["sort"] == ["g0", 11_990]                   # 이 sort 값이 search_after 의 커서


def test_search_after_with_pit_walks_all_docs_once(es, idx):
    pit = es.open_point_in_time(index=idx, keep_alive="1m")["id"]
    try:
        # PIT 를 연 뒤에 들어온 문서는 안 보인다 (일관된 스냅샷)
        es.index(index=idx, id="late", document={"n": -1, "g": "late"}, refresh=True)
        seen, cursor, pages = [], None, 0
        while True:
            r = es.search(pit={"id": pit, "keep_alive": "1m"}, size=1_000, sort=[{"n": "asc"}],   # index= 는 쓰지 않는다 (PIT 가 안다)
                          search_after=cursor, track_total_hits=False)
            hits = r["hits"]["hits"]
            if not hits:
                break
            pages += 1
            seen += [h["_id"] for h in hits]
            cursor = hits[-1]["sort"]
            pit = r["pit_id"]                                              # pit_id 는 응답마다 바뀔 수 있어 갱신
        assert pages == 12 and len(seen) == N and len(set(seen)) == N and "late" not in seen
        assert len(cursor) == 2 and isinstance(cursor[1], int)              # PIT 는 _shard_doc tiebreaker 를 자동으로 붙인다
    finally:
        es.close_point_in_time(id=pit)
        es.delete(index=idx, id="late", refresh=True)
    with pytest.raises(Exception):                                         # 닫힌 PIT 는 못 쓴다
        es.search(pit={"id": pit}, size=1)


def test_search_after_without_pit_sees_live_changes(es, idx):
    first = es.search(index=idx, size=5, sort=[{"n": "asc"}])["hits"]["hits"]
    es.index(index=idx, id="live", document={"n": 2, "g": "live"}, refresh=True)   # 첫 페이지 뒤쪽에 끼어드는 문서
    try:
        second = es.search(index=idx, size=5, sort=[{"n": "asc"}], search_after=first[-1]["sort"])["hits"]["hits"]
        assert [h["_source"]["n"] for h in second] == [5, 6, 7, 8, 9]        # n=2 는 이미 지나간 커서 앞이라 영영 못 본다 (PIT 없는 search_after 의 한계)
        again = es.search(index=idx, size=5, sort=[{"n": "asc"}])["hits"]["hits"]
        assert [h["_id"] for h in again][:4] == ["0", "1", "2", "live"] or [h["_id"] for h in again][:4] == ["0", "1", "live", "2"]
    finally:
        es.delete(index=idx, id="live", refresh=True)


def test_scroll_and_helpers_scan(es, idx):
    r = es.search(index=idx, scroll="1m", size=5_000, query={"match_all": {}}, sort=["_doc"])
    sid, got = r["_scroll_id"], len(r["hits"]["hits"])
    try:
        while True:
            r = es.scroll(scroll_id=sid, scroll="1m")
            sid = r["_scroll_id"]
            if not r["hits"]["hits"]:
                break
            got += len(r["hits"]["hits"])
        assert got == N
    finally:
        es.clear_scroll(scroll_id=sid)
    assert sum(1 for _ in helpers.scan(es, index=idx, query={"query": {"term": {"g": "g3"}}}, size=2_000)) == N // 10   # scan = scroll 래퍼
    assert es.nodes.stats(metric="indices", index_metric="search")["nodes"].popitem()[1]["indices"]["search"]["scroll_current"] == 0   # 정리됨


def test_size_zero_and_source_false_are_cheap_shapes(es, idx):
    r = es.search(index=idx, size=0, query={"term": {"g": "g1"}}, track_total_hits=True)
    assert r["hits"]["hits"] == [] and r["hits"]["total"]["value"] == N // 10
    r = es.search(index=idx, size=2, source=False, sort=[{"n": "asc"}])
    assert all("_source" not in h for h in r["hits"]["hits"])
