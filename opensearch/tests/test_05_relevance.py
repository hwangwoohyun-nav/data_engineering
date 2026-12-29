"""notes/05-relevance.md 의 증거: BM25(tf/idf/길이) 와 explain, boost, multi_match 모드, function_score/script_score, dfs_query_then_fetch, search pipeline(request/response 프로세서, 기본 파이프라인)."""
import uuid

import pytest
from opensearchpy import RequestError


@pytest.fixture(scope="module")
def idx(osc):
    name = "learn-rel-" + uuid.uuid4().hex[:8]
    osc.indices.create(index=name, body={"settings": {"number_of_replicas": 0, "number_of_shards": 1}, "mappings": {"properties": {
        "title": {"type": "text"}, "body": {"type": "text"}, "likes": {"type": "integer"}, "cat": {"type": "keyword"}}}})
    docs = [("1", "fox", "the quick brown fox jumps", 10, "a"),
            ("2", "fox fox", "fox", 1, "b"),
            ("3", "dog", "a fox is not a dog but a fox is a fox and this is a long document about the fox", 100, "a"),
            ("4", "cat", "nothing here", 50, "b")]
    for i, t, b, l, c in docs:
        osc.index(index=name, id=i, body={"title": t, "body": b, "likes": l, "cat": c})
    osc.indices.refresh(index=name)
    yield name
    osc.indices.delete(index=name, ignore_unavailable=True)


def order(osc, idx, query, **kw):
    return [h["_id"] for h in osc.search(index=idx, body={"query": query, **kw})["hits"]["hits"]]


def test_bm25_tf_idf_length(osc, idx):
    """같은 idf 면 tf 가 높고 문서가 짧을수록 높다. tf 는 포화(freq/(freq+k1*...)) 되므로 4번 나온 긴 문서(3) 가 1번 나온 짧은 문서(2) 를 못 이긴다."""
    r = osc.search(index=idx, body={"query": {"match": {"body": "fox"}}, "explain": True})
    assert [h["_id"] for h in r["hits"]["hits"]] == ["2", "3", "1"]
    by_id = {h["_id"]: h for h in r["hits"]["hits"]}
    expl = by_id["2"]["_explanation"]
    assert expl["description"].startswith("weight(body:fox in")
    idf, tf = expl["details"][0]["details"] if expl["details"][0]["description"].startswith("score") else expl["details"]
    assert idf["description"].startswith("idf, computed as log(1 + (N - n + 0.5) / (n + 0.5))")
    assert tf["description"].startswith("tf, computed as freq / (freq + k1 * (1 - b + b * dl / avgdl))")
    assert {d["description"]: d["value"] for d in idf["details"]} == {"n, number of documents containing term": 3, "N, total number of documents with field": 4}
    tfs = {i: [d for d in by_id[i]["_explanation"]["details"][0]["details"] if d["description"].startswith("tf")][0]["details"] for i in ["1", "2", "3"]}
    freq = lambda i: {d["description"].split(",")[0]: d["value"] for d in tfs[i]}
    assert freq("2")["freq"] == 1 and freq("3")["freq"] == 4 and freq("3")["dl"] > freq("2")["dl"]   # dl = 필드 길이(토큰 수, 근사)
    assert by_id["2"]["_score"] > by_id["3"]["_score"]                                                 # 길이 정규화가 tf 4 를 이긴다
    # explain API 로 한 문서만
    e = osc.explain(index=idx, id="4", body={"query": {"match": {"body": "fox"}}})
    assert e["matched"] is False
    # idf: 희귀한 단어가 더 높다 ('quick' 1/4 vs 'fox' 3/4)
    q = osc.search(index=idx, body={"query": {"match": {"body": "quick"}}})["hits"]["hits"][0]["_score"]
    assert q > by_id["2"]["_score"]


def test_field_boost_and_multi_match_types(osc, idx):
    # best_fields(기본): 가장 잘 맞는 필드 점수 (+ tie_breaker 로 나머지 일부), most_fields: 필드 점수 합, cross_fields: 필드를 합쳐 한 필드처럼
    assert order(osc, idx, {"multi_match": {"query": "fox", "fields": ["title", "body"]}}) == ["2", "1", "3"]
    assert order(osc, idx, {"multi_match": {"query": "fox", "fields": ["title", "body^5"]}}) == ["2", "3", "1"]       # body 가중치 ↑ → body 점수(3 > 1) 가 결정
    assert order(osc, idx, {"multi_match": {"query": "dog", "fields": ["title", "body"], "type": "most_fields"}}) == ["3"]
    # cross_fields + and: 각 단어가 어느 필드에든 있으면 됨. best_fields + and 는 한 필드 안에 둘 다 있어야
    assert order(osc, idx, {"multi_match": {"query": "dog quick", "fields": ["title", "body"], "operator": "and"}}) == []
    assert order(osc, idx, {"multi_match": {"query": "dog jumps", "fields": ["title", "body"], "operator": "and", "type": "cross_fields"}}) == []
    assert order(osc, idx, {"multi_match": {"query": "dog fox", "fields": ["title", "body"], "operator": "and", "type": "cross_fields"}}) == ["3"]   # title:dog + body:fox
    # bool should 로 점수 가산 + boost
    q = {"bool": {"must": {"match": {"body": "fox"}}, "should": {"term": {"cat": {"value": "a", "boost": 10}}}}}
    assert order(osc, idx, q) == ["3", "1", "2"]


def test_function_score_and_script_score(osc, idx):
    base = order(osc, idx, {"match": {"body": "fox"}})
    assert base == ["2", "3", "1"]
    # likes 로 점수 조정: field_value_factor (log1p(likes)) 를 곱한다 → 100 likes 의 3 이 1등
    fs = {"function_score": {"query": {"match": {"body": "fox"}},
                             "field_value_factor": {"field": "likes", "modifier": "log1p", "factor": 1}, "boost_mode": "multiply"}}
    assert order(osc, idx, fs) == ["3", "1", "2"]
    # replace 모드 + script_score: 텍스트 점수를 무시하고 likes 만으로
    ss = {"script_score": {"query": {"match": {"body": "fox"}}, "script": {"source": "doc['likes'].value * params.w", "params": {"w": 2}}}}
    r = osc.search(index=idx, body={"query": ss})["hits"]["hits"]
    assert [(h["_id"], h["_score"]) for h in r] == [("3", 200.0), ("1", 20.0), ("2", 2.0)]
    # functions 여러 개 + filter 별 weight, score_mode
    fs2 = {"function_score": {"query": {"match_all": {}}, "boost_mode": "replace", "score_mode": "sum",
                              "functions": [{"filter": {"term": {"cat": "a"}}, "weight": 3}, {"filter": {"range": {"likes": {"gte": 50}}}, "weight": 1}]}}
    r = osc.search(index=idx, body={"query": fs2})["hits"]["hits"]
    assert {h["_id"]: h["_score"] for h in r} == {"3": 4.0, "1": 3.0, "4": 1.0, "2": 1.0}   # 2 는 어느 함수도 안 맞아 0 이 아니라 쿼리 점수(1.0) 유지
    with pytest.raises(RequestError):                                             # 스크립트 오류는 400
        osc.search(index=idx, body={"query": {"script_score": {"query": {"match_all": {}}, "script": "doc['nope'].value"}}})


def test_dfs_query_then_fetch_for_multi_shard_idf(osc, index):
    """샤드가 여러 개면 idf 가 샤드마다 달라 같은 문서 점수가 샤드 배치에 따라 다르다. dfs_query_then_fetch 는 전역 통계를 먼저 모은다."""
    name = index(prefix="dfs", settings={"number_of_replicas": 0, "number_of_shards": 3})
    for i in range(12):
        osc.index(index=name, id=str(i), body={"t": "fox" if i < 10 else "fox unique"})
    osc.indices.refresh(index=name)
    local = osc.search(index=name, body={"query": {"match": {"t": "fox"}}, "size": 12})["hits"]["hits"]
    glob = osc.search(index=name, body={"query": {"match": {"t": "fox"}}, "size": 12}, search_type="dfs_query_then_fetch")["hits"]["hits"]
    same_len = [h for h in local if len(h["_source"]["t"]) == 3]
    assert len({round(h["_score"], 6) for h in same_len}) > 1                       # 같은 내용인데 점수가 다르다 (샤드별 idf)
    same_len_g = [h for h in glob if len(h["_source"]["t"]) == 3]
    assert len({round(h["_score"], 6) for h in same_len_g}) == 1                    # 전역 idf 로 같아진다
    assert len(osc.indices.get_settings(index=name)[name]["settings"]["index"]["number_of_shards"]) == 1


def test_search_pipeline_processors(osc, idx):
    """search pipeline: 요청 프로세서(filter_query 등) 와 응답 프로세서(rename_field, truncate_hits 등) 를 서버에 이름 붙여 두고 search_pipeline= 로 적용한다."""
    pid = "learn-pipe-" + uuid.uuid4().hex[:6]
    body = {"description": "cat=a 만, title → name",
            "request_processors": [{"filter_query": {"query": {"term": {"cat": "a"}}}}],
            "response_processors": [{"rename_field": {"field": "title", "target_field": "name"}}]}
    assert osc.http.put(f"/_search/pipeline/{pid}", body=body) == {"acknowledged": True}
    try:
        assert osc.http.get(f"/_search/pipeline/{pid}")[pid]["request_processors"] == body["request_processors"]
        hits = osc.search(index=idx, body={"query": {"match": {"body": "fox"}}}, params={"search_pipeline": pid})["hits"]["hits"]
        assert [h["_id"] for h in hits] == ["3", "1"]                              # 2 는 cat=b 라 필터됨 (쿼리는 bool must+filter 로 합쳐진다)
        assert hits[0]["_source"]["name"] == "dog" and "title" not in hits[0]["_source"]
        # 인덱스 기본 파이프라인: 클라이언트가 몰라도 적용. _none 으로 끈다
        osc.indices.put_settings(index=idx, body={"index.search.default_pipeline": pid})
        assert order(osc, idx, {"match": {"body": "fox"}}) == ["3", "1"]
        hits = osc.search(index=idx, body={"query": {"match": {"body": "fox"}}}, params={"search_pipeline": "_none"})["hits"]["hits"]
        assert [h["_id"] for h in hits] == ["2", "3", "1"]
        osc.indices.put_settings(index=idx, body={"index.search.default_pipeline": None})
        # 요청에 인라인 정의
        r = osc.search(index=idx, body={"query": {"match": {"body": "fox"}}, "search_pipeline": {"response_processors": [{"truncate_hits": {"target_size": 1}}]}})
        assert [h["_id"] for h in r["hits"]["hits"]] == ["2"] and r["hits"]["total"]["value"] == 3   # total 은 그대로, hits 만 잘림
    finally:
        osc.indices.put_settings(index=idx, body={"index.search.default_pipeline": None})
        osc.http.delete(f"/_search/pipeline/{pid}")
    # 지운 파이프라인을 기본으로 가리키면 검색 자체가 400
    osc.indices.put_settings(index=idx, body={"index.search.default_pipeline": pid})
    try:
        with pytest.raises(RequestError) as e:
            osc.search(index=idx, body={"query": {"match_all": {}}})
        assert "is not defined" in e.value.info["error"]["reason"]
    finally:
        osc.indices.put_settings(index=idx, body={"index.search.default_pipeline": None})
