"""notes/06-pagination.md 의 증거: from/size 와 max_result_window, 정렬/tiebreaker/_doc, search_after + PIT(OpenSearch 의 point_in_time API), scroll, track_total_hits, helpers.scan."""
import uuid

import pytest
from opensearchpy import NotFoundError, RequestError
from opensearchpy.helpers import bulk, scan

N = 10500


@pytest.fixture(scope="module")
def idx(osc):
    name = "learn-page-" + uuid.uuid4().hex[:8]
    osc.indices.create(index=name, body={"settings": {"number_of_replicas": 0, "number_of_shards": 2},
                                         "mappings": {"properties": {"v": {"type": "integer"}, "g": {"type": "keyword"}}}})
    bulk(osc, ({"_index": name, "_id": str(i), "v": i, "g": f"g{i % 3}"} for i in range(N)), refresh=True)
    yield name
    osc.indices.delete(index=name, ignore_unavailable=True)


def page(osc, idx, **body):
    body = {("from" if k == "from_" else k): v for k, v in body.items()}        # 파이썬 키워드 from 회피
    return [h["_id"] for h in osc.search(index=idx, body={"query": {"match_all": {}}, **body})["hits"]["hits"]]


def test_from_size_and_max_result_window(osc, idx):
    assert page(osc, idx, sort=[{"v": "asc"}], size=3) == ["0", "1", "2"]
    assert page(osc, idx, sort=[{"v": "asc"}], from_=9995, size=5) == ["9995", "9996", "9997", "9998", "9999"]   # 10000 번째까지는 됨
    with pytest.raises(RequestError) as e:
        page(osc, idx, sort=[{"v": "asc"}], from_=9996, size=5)                   # from + size > 10000
    assert "Result window is too large, from + size must be less than or equal to: [10000]" in e.value.info["error"]["root_cause"][0]["reason"]
    # 인덱스 설정으로 바꿀 수는 있지만 깊은 페이지는 샤드마다 from+size 개를 모아 정렬하므로 비용이 커진다
    osc.indices.put_settings(index=idx, body={"index.max_result_window": 20000})
    assert page(osc, idx, sort=[{"v": "asc"}], from_=10000, size=1) == ["10000"]
    osc.indices.put_settings(index=idx, body={"index.max_result_window": None})


def test_sort_and_tiebreaker(osc, idx):
    # 동점 키(g) 만으로 정렬하면 페이지 사이 순서가 보장되지 않는다. tiebreaker(유일 키) 를 붙인다
    assert page(osc, idx, sort=[{"g": "asc"}, {"v": "desc"}], size=2) == ["10497", "10494"]      # g0 중 v 큰 순
    r = osc.search(index=idx, body={"size": 1, "sort": [{"g": "asc"}, {"v": "desc"}]})["hits"]["hits"][0]
    assert r["sort"] == ["g0", 10497] and r["_score"] is None                                      # 정렬하면 점수 계산 안 함
    assert page(osc, idx, sort=["_doc"], size=2)                                                   # _doc: 색인 순서(가장 싼 정렬, 순위 무의미)
    r = osc.search(index=idx, body={"size": 1, "sort": [{"v": {"order": "desc", "missing": "_first"}}], "query": {"bool": {"must_not": {"exists": {"field": "v"}}}}})
    assert r["hits"]["hits"] == []                                                                  # 모든 문서에 v 가 있음
    with pytest.raises(RequestError):
        page(osc, idx, sort=[{"nope": "asc"}])                                                      # 없는 필드 정렬은 400 (unmapped_type 으로 허용 가능)
    assert page(osc, idx, sort=[{"nope": {"order": "asc", "unmapped_type": "long"}}], size=1)


def test_search_after_with_pit(osc, idx):
    """깊은 페이지네이션 정석: PIT(검색 시점 고정) + sort(유일 tiebreaker 포함) + search_after(마지막 sort 값). from 을 쓰지 않으므로 창 제한이 없다."""
    pit = osc.create_pit(index=idx, keep_alive="1m")
    pid = pit["pit_id"]
    try:
        assert set(pit) == {"pit_id", "_shards", "creation_time"} and pit["_shards"]["total"] == 2
        assert any(p["pit_id"] == pid for p in osc.get_all_pits()["pits"])
        segs = osc.http.get("/_cat/pit_segments/_all?format=json")
        assert {s["index"] for s in segs} >= {idx}                                   # PIT 가 잡고 있는 세그먼트
        body = {"size": 3, "sort": [{"v": "asc"}], "pit": {"id": pid, "keep_alive": "1m"}}   # index= 를 주지 않는다 (PIT 가 인덱스를 안다)
        r = osc.search(body=body)
        assert r["pit_id"] == pid and [h["_id"] for h in r["hits"]["hits"]] == ["0", "1", "2"]
        last = r["hits"]["hits"][-1]["sort"]
        assert last == [2]                                                           # OpenSearch 는 _shard_doc 같은 암묵적 tiebreaker 를 붙이지 않는다 → 직접 유일 키를 넣는다
        # 페이지 사이에 데이터가 바뀌어도 PIT 안에서는 안 보인다
        osc.delete(index=idx, id="3", refresh=True)
        osc.index(index=idx, id="new", body={"v": 3, "g": "g0"}, refresh=True)
        r = osc.search(body={**body, "search_after": last})
        assert [h["_id"] for h in r["hits"]["hits"]] == ["3", "4", "5"]              # 지운 3 이 아직 보이고 new 는 안 보인다
        r2 = osc.search(index=idx, body={"size": 3, "sort": [{"v": "asc"}], "search_after": last})   # PIT 없이 같은 질의: 최신 상태
        assert [h["_id"] for h in r2["hits"]["hits"]] == ["new", "4", "5"]
        # 끝까지 돌기
        seen, after = 0, None
        while True:
            r = osc.search(body={**body, "size": 1000, **({"search_after": after} if after else {})})
            hits = r["hits"]["hits"]
            if not hits:
                break
            seen += len(hits)
            after = hits[-1]["sort"]
        assert seen == N
    finally:
        osc.index(index=idx, id="3", body={"v": 3, "g": "g0"})
        osc.delete(index=idx, id="new", refresh=True)
        assert osc.delete_pit(body={"pit_id": [pid]})["pits"][0]["successful"] is True
    with pytest.raises(NotFoundError):                                               # 지운 PIT 는 404
        osc.search(body={"size": 1, "pit": {"id": pid}})
    with pytest.raises(RequestError) as e:
        osc.search(index=idx, body={"size": 1, "search_after": [5]})
    assert "Sort must contain at least one field" in e.value.info["error"]["root_cause"][0]["reason"]


def test_scroll_is_legacy_cursor(osc, idx):
    """scroll 은 서버가 커서 상태를 들고 있는 옛 방식. 전체 덤프엔 아직 쓰이지만(helpers.scan), 사용자 페이지네이션엔 PIT + search_after 를 권한다."""
    r = osc.search(index=idx, body={"size": 5000, "query": {"match_all": {}}, "sort": ["_doc"]}, scroll="1m")
    sid, got = r["_scroll_id"], len(r["hits"]["hits"])
    while True:
        r = osc.scroll(scroll_id=sid, scroll="1m")
        if not r["hits"]["hits"]:
            break
        got += len(r["hits"]["hits"])
        sid = r["_scroll_id"]
    assert got == N
    assert osc.clear_scroll(scroll_id=sid) == {"succeeded": True, "num_freed": 2}       # 샤드마다 검색 컨텍스트 하나
    assert sum(1 for _ in scan(osc, index=idx, query={"query": {"term": {"g": "g1"}}}, size=2000)) == N // 3   # helpers.scan = scroll 래퍼 (정렬 _doc, 끝나면 clear)


def test_track_total_hits_cap(osc, idx):
    """total 은 기본 10000 까지만 정확히 센다 (relation gte). 정확한 수가 필요하면 track_total_hits=true, 필요 없으면 false 로 비용 절약."""
    t = osc.search(index=idx, body={"size": 0})["hits"]["total"]
    assert t == {"value": 10000, "relation": "gte"}
    assert osc.search(index=idx, body={"size": 0, "track_total_hits": True})["hits"]["total"] == {"value": N, "relation": "eq"}
    assert osc.search(index=idx, body={"size": 0, "track_total_hits": 100})["hits"]["total"] == {"value": 100, "relation": "gte"}
    assert "total" not in osc.search(index=idx, body={"size": 0, "track_total_hits": False})["hits"]
    assert osc.count(index=idx, body={"query": {"term": {"g": "g2"}}})["count"] == N // 3                     # 수만 필요하면 _count
