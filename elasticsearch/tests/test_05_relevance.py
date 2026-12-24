"""notes/05-relevance.md 의 증거: BM25 의 tf/idf/길이 정규화, explain, boost, multi_match 유형, function_score, 샤드별 idf 와 dfs_query_then_fetch."""
import math

import pytest


def scores(es, idx, **kw):
    return [(h["_id"], h["_score"]) for h in es.search(index=idx, **kw)["hits"]["hits"]]


@pytest.fixture(scope="module")
def idx(es):
    name = "learn-rel05"
    es.indices.delete(index=name, ignore_unavailable=True)
    es.indices.create(index=name, settings={"number_of_replicas": 0, "number_of_shards": 1}, mappings={"properties": {
        "title": {"type": "text"}, "body": {"type": "text"}, "likes": {"type": "integer"}}})
    docs = {
        "short1": {"title": "fox", "likes": 1},
        "long2": {"title": "fox fox and then a very long story about a farm with many other animals", "likes": 100},
        "mid1": {"title": "a fox story", "likes": 10},
        "rare": {"title": "fox and platypus", "likes": 0},
        "nofox": {"title": "platypus platypus", "likes": 0},
    }
    for i, d in docs.items():
        es.index(index=name, id=i, document=d)
    es.indices.refresh(index=name)
    yield name
    es.indices.delete(index=name)


def test_bm25_length_normalization_and_tf_saturation(es, idx):
    s = dict(scores(es, idx, query={"match": {"title": "fox"}}))
    assert s["short1"] > s["mid1"] > s["long2"]          # 같은 단어라도 짧은 문서가 위. tf 2 인 긴 문서가 꼴찌
    ex = es.explain(index=idx, id="long2", query={"match": {"title": "fox"}})["explanation"]
    assert ex["value"] == pytest.approx(s["long2"])
    assert ex["description"].startswith("weight(title:fox")
    parts = {d["description"].split(",")[0]: d for d in ex["details"][0]["details"]}
    assert set(parts) >= {"idf", "tf"}
    assert parts["tf"]["details"][0]["description"].startswith("freq, occurrences of term within document")
    assert parts["tf"]["details"][0]["value"] == 2.0
    # BM25 idf = ln(1 + (N - n + 0.5) / (n + 0.5)), N=5 문서, n=4 문서에 fox
    assert parts["idf"]["value"] == pytest.approx(math.log(1 + (5 - 4 + 0.5) / (4 + 0.5)))


def test_boost_scales_score_linearly(es, idx):
    base = dict(scores(es, idx, query={"match": {"title": "fox"}}))
    boosted = dict(scores(es, idx, query={"match": {"title": {"query": "fox", "boost": 2}}}))
    for k in base:
        assert boosted[k] == pytest.approx(base[k] * 2)


def test_idf_rare_term_weighs_more(es, idx):
    """fox 는 4/5 문서에, platypus 는 2/5 문서에 있다 → platypus 쪽 가중치가 크다."""
    ex = es.explain(index=idx, id="rare", query={"match": {"title": "fox platypus"}})["explanation"]
    per_term = {d["description"].split("(")[1].split(" ")[0]: d["value"] for d in ex["details"]}   # "weight(title:fox in 3)..." → "title:fox"
    assert per_term["title:platypus"] > per_term["title:fox"]
    assert ex["value"] == pytest.approx(sum(per_term.values()))          # OR 매치의 점수 = 각 term 점수의 합


def test_multi_match_types(es, index):
    idx = index(prefix="mm", settings={"number_of_replicas": 0, "number_of_shards": 1}, mappings={"properties": {
        "title": {"type": "text"}, "body": {"type": "text"}, "first": {"type": "text"}, "last": {"type": "text"}}})
    es.index(index=idx, id="both", document={"title": "fox", "body": "fox"})
    es.index(index=idx, id="title_only", document={"title": "fox", "body": "bear"})
    es.index(index=idx, id="body_only", document={"title": "bear", "body": "fox"})     # idf 는 필드별: 두 필드의 fox 문서 수를 2/3 로 맞춘다
    es.index(index=idx, id="p1", document={"first": "john", "last": "smith"})
    es.index(index=idx, id="p2", document={"first": "john smith", "last": "doe"})
    es.indices.refresh(index=idx)

    mm = lambda **kw: dict(scores(es, idx, query={"multi_match": {"query": "fox", "fields": ["title", "body"], **kw}}))
    best = mm(type="best_fields")                                  # 기본값: 가장 잘 맞는 필드 점수 하나만
    assert best["both"] == pytest.approx(best["title_only"]) == pytest.approx(best["body_only"])   # 필드 점수가 같으니 동점
    tie = mm(type="best_fields", tie_breaker=0.3)
    assert tie["both"] > tie["title_only"]                          # 나머지 필드 점수 × 0.3 가산
    most = mm(type="most_fields")                                   # 모든 필드 점수의 합
    assert most["both"] == pytest.approx(best["both"] * 2) and most["both"] > most["title_only"]
    boosted = mm(type="most_fields", fields=["title^3", "body"])
    assert boosted["title_only"] == pytest.approx(best["title_only"] * 3)

    cross = lambda t: sorted(h["_id"] for h in es.search(index=idx, query={"multi_match": {
        "query": "john smith", "fields": ["first", "last"], "type": t, "operator": "and"}})["hits"]["hits"])
    assert cross("best_fields") == ["p2"]          # and 는 "한 필드 안에 두 단어 다" → first 에 john smith 있는 p2 만
    assert cross("cross_fields") == ["p1", "p2"]   # 필드를 합쳐 한 필드처럼: john 은 first, smith 는 last 여도 됨


def test_function_score_changes_ranking(es, idx):
    plain = [i for i, _ in scores(es, idx, query={"match": {"title": "fox"}})]
    assert plain[0] == "short1"
    fs = scores(es, idx, query={"function_score": {
        "query": {"match": {"title": "fox"}},
        "field_value_factor": {"field": "likes", "modifier": "log1p", "missing": 0},
        "boost_mode": "multiply"}})
    assert fs[0][0] == "long2"                                        # likes 100 이 BM25 열세를 뒤집는다
    assert fs[-1][1] == 0.0 and fs[-1][0] == "rare"                   # likes 0 → log1p(0)=0 → 점수 0 (여전히 결과엔 남는다)

    # 필터로 특정 문서에 가중치, score_mode/boost_mode 조합
    r = dict(scores(es, idx, query={"function_score": {
        "query": {"match": {"title": "fox"}},
        "functions": [{"filter": {"ids": {"values": ["rare"]}}, "weight": 10}],
        "boost_mode": "replace"}}))
    assert r["rare"] == 10.0 and r["short1"] == 1.0                   # replace: 함수값만, 함수 미적용 문서는 1

    seeded = scores(es, idx, query={"function_score": {"query": {"match_all": {}}, "random_score": {"seed": 42, "field": "_seq_no"}}})
    assert seeded == scores(es, idx, query={"function_score": {"query": {"match_all": {}}, "random_score": {"seed": 42, "field": "_seq_no"}}})   # 시드 고정 → 재현


def test_script_score(es, idx):
    r = dict(scores(es, idx, query={"script_score": {
        "query": {"match_all": {}},
        "script": {"source": "doc['likes'].value * params.w + _score", "params": {"w": 0.5}}}}))
    assert r["long2"] == pytest.approx(100 * 0.5 + 1.0) and r["short1"] == pytest.approx(1.5)


def test_shard_local_idf_vs_dfs(es, index):
    """idf 는 샤드마다 따로 계산된다. 같은 문서가 다른 샤드에 있으면 점수가 다르고, dfs_query_then_fetch 는 전역 통계로 맞춘다."""
    idx = index(prefix="dfs", settings={"number_of_replicas": 0, "number_of_shards": 3}, mappings={"properties": {"t": {"type": "text"}}})
    # 서로 다른 샤드에 떨어지는 routing 값 두 개를 고른다
    shard_of = lambda r: es.search_shards(index=idx, routing=r)["shards"][0][0]["shard"]
    ra = "r0"
    rb = next(r for r in (f"r{i}" for i in range(1, 50)) if shard_of(r) != shard_of(ra))
    es.index(index=idx, id="a", document={"t": "fox"}, routing=ra)
    es.index(index=idx, id="b", document={"t": "fox"}, routing=rb)
    for i in range(5):                                                   # a 의 샤드에만 fox 문서를 더 넣어 그 샤드에서 fox 를 흔하게 만든다
        es.index(index=idx, document={"t": "fox farm"}, routing=ra)
    es.indices.refresh(index=idx)

    local = dict(scores(es, idx, query={"match": {"t": "fox"}}))
    assert local["b"] > local["a"]                                       # b 의 샤드에선 fox 가 희귀 → 더 높은 점수
    glob = dict(scores(es, idx, query={"match": {"t": "fox"}}, search_type="dfs_query_then_fetch"))
    assert glob["a"] == pytest.approx(glob["b"])
