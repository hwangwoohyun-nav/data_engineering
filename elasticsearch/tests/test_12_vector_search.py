"""notes/12-vector-search.md 의 증거: dense_vector 매핑, knn 검색 점수, 근사(HNSW) vs 정확(script_score) 탐색과 recall, 필터, RRF 하이브리드."""
import math
import random

import pytest
from elasticsearch import AuthorizationException, BadRequestError, helpers

DIMS = 8


def unit(v):
    n = math.sqrt(sum(x * x for x in v))
    return [x / n for x in v]


def cos(a, b):
    return sum(x * y for x, y in zip(a, b))


@pytest.fixture(scope="module")
def idx(es):
    name = "learn-vec12"
    es.indices.delete(index=name, ignore_unavailable=True)
    es.indices.create(index=name, settings={"number_of_replicas": 0, "number_of_shards": 1}, mappings={"properties": {
        "v": {"type": "dense_vector", "dims": DIMS}, "text": {"type": "text"}, "cat": {"type": "keyword"}}})
    rnd = random.Random(42)
    words = ["apple", "banana", "cherry", "server", "disk", "network"]
    docs = []
    for i in range(2_000):
        docs.append({"_index": name, "_id": str(i), "_source": {
            "v": unit([rnd.gauss(0, 1) for _ in range(DIMS)]), "cat": f"c{i % 4}", "text": " ".join(rnd.sample(words, 2))}})
    helpers.bulk(es, docs, refresh=True)
    es.indices.forcemerge(index=name, max_num_segments=1)
    es.indices.refresh(index=name)
    yield name
    es.indices.delete(index=name)


def test_dense_vector_mapping_defaults_and_validation(es, idx, index):
    m = es.indices.get_mapping(index=idx)[idx]["mappings"]["properties"]["v"]
    assert m["type"] == "dense_vector" and m["dims"] == DIMS and m["index"] is True and m["similarity"] == "cosine"
    assert m["index_options"]["type"] == "int8_hnsw"                       # 기본: 양자화(int8) HNSW 그래프
    with pytest.raises(BadRequestError) as e:
        es.index(index=idx, document={"v": [0.1, 0.2]})
    assert "has a different number of dimensions [2] than defined in the mapping [8]" in str(e.value)
    flat = index(prefix="flat", settings={"number_of_replicas": 0}, mappings={"properties": {
        "v": {"type": "dense_vector", "dims": 2, "index": True, "similarity": "l2_norm", "index_options": {"type": "flat"}},
        "b": {"type": "dense_vector", "dims": 2, "element_type": "byte"}}})
    es.index(index=flat, document={"v": [1, 0], "b": [127, -128]}, refresh=True)
    r = es.search(index=flat, knn={"field": "v", "query_vector": [0, 0], "k": 1, "num_candidates": 1})["hits"]["hits"][0]
    assert r["_score"] == pytest.approx(1 / (1 + 1.0))                     # l2_norm 점수 = 1 / (1 + 거리²)


def test_knn_score_equals_exact_cosine(es, idx):
    q = unit([1, 0, 0, 0, 0, 0, 0, 0])
    knn = es.search(index=idx, knn={"field": "v", "query_vector": q, "k": 5, "num_candidates": 500}, source=["v"])["hits"]["hits"]
    for h in knn:
        assert h["_score"] == pytest.approx((1 + cos(q, h["_source"]["v"])) / 2, abs=1e-2)   # cosine 점수 = (1+cos)/2. int8 양자화라 약간의 오차
    exact = es.search(index=idx, size=5, query={"script_score": {"query": {"match_all": {}},
                      "script": {"source": "cosineSimilarity(params.q, 'v') + 1.0", "params": {"q": q}}}})["hits"]["hits"]
    assert [h["_id"] for h in knn] == [h["_id"] for h in exact]           # 후보를 넉넉히 주면 정확 탐색과 같다
    assert exact[0]["_score"] == pytest.approx(1 + cos(q, knn[0]["_source"]["v"]), abs=1e-6)


def test_hnsw_is_approximate_recall_depends_on_num_candidates(es, idx):
    rnd = random.Random(7)
    recalls = {10: [], 300: []}
    for _ in range(20):
        q = unit([rnd.gauss(0, 1) for _ in range(DIMS)])
        truth = {h["_id"] for h in es.search(index=idx, size=10, source=False, query={"script_score": {"query": {"match_all": {}},
                 "script": {"source": "cosineSimilarity(params.q, 'v') + 1.0", "params": {"q": q}}}})["hits"]["hits"]}
        for nc in recalls:
            got = {h["_id"] for h in es.search(index=idx, knn={"field": "v", "query_vector": q, "k": 10, "num_candidates": nc}, source=False)["hits"]["hits"]}
            recalls[nc].append(len(got & truth) / 10)
    avg = {nc: sum(v) / len(v) for nc, v in recalls.items()}
    assert avg[300] >= avg[10]                                             # 후보가 많을수록 정확 (비용도 증가)
    assert avg[300] >= 0.95
    assert avg[10] < 1.0                                                    # num_candidates=k 면 놓치는 이웃이 생긴다


def test_knn_filter_is_pre_filter(es, idx):
    q = unit([0, 1, 0, 0, 0, 0, 0, 0])
    hits = es.search(index=idx, knn={"field": "v", "query_vector": q, "k": 10, "num_candidates": 50, "filter": {"term": {"cat": "c1"}}}, source=["cat"])["hits"]["hits"]
    assert len(hits) == 10 and {h["_source"]["cat"] for h in hits} == {"c1"}   # 필터를 통과한 문서 중에서 k 개 (post-filter 였다면 10개 미만)
    # similarity 문턱: 그보다 못한 이웃은 버린다
    hits = es.search(index=idx, knn={"field": "v", "query_vector": q, "k": 10, "num_candidates": 50, "similarity": 0.99}, source=False)["hits"]["hits"]
    assert len(hits) < 10


def test_hybrid_rrf_retriever_needs_license_so_fuse_client_side(es, idx):
    q = unit([0, 0, 1, 0, 0, 0, 0, 0])
    assert es.license.get()["license"]["type"] == "basic"
    with pytest.raises(AuthorizationException) as e:                      # rrf retriever 는 basic 라이선스에서 403
        es.search(index=idx, size=5, retriever={"rrf": {"retrievers": [
            {"standard": {"query": {"match": {"text": "apple"}}}},
            {"knn": {"field": "v", "query_vector": q, "k": 20, "num_candidates": 100}}]}})
    assert "current license is non-compliant for [Reciprocal Rank Fusion (RRF)]" in str(e.value)

    # 대신 두 검색을 따로 하고 클라이언트에서 RRF: score = Σ 1/(k + rank), k=60
    bm25 = [h["_id"] for h in es.search(index=idx, size=20, source=False, query={"match": {"text": "apple"}})["hits"]["hits"]]
    knn = [h["_id"] for h in es.search(index=idx, source=False, knn={"field": "v", "query_vector": q, "k": 20, "num_candidates": 100})["hits"]["hits"]]
    rrf = {}
    for lst in (bm25, knn):
        for rank, _id in enumerate(lst, 1):
            rrf[_id] = rrf.get(_id, 0) + 1 / (60 + rank)
    fused = sorted(rrf, key=lambda i: (-rrf[i], i))
    both = set(bm25) & set(knn)
    assert len(fused) == len(set(bm25) | set(knn))
    assert rrf[fused[0]] >= 1 / 61 and all(rrf[i] > rrf[fused[-1]] for i in both)   # 양쪽에 다 나온 문서는 한쪽 꼴찌보다 항상 위

    # knn + query 를 한 요청에 넣으면 (retriever 없이) 점수를 단순 합산한다 (boost 로 비율 조절). 이것도 basic 에서 된다
    r = es.search(index=idx, size=5, source=False, query={"match": {"text": {"query": "apple", "boost": 0.2}}},
                  knn={"field": "v", "query_vector": q, "k": 20, "num_candidates": 100, "boost": 1.0})["hits"]["hits"]
    assert len(r) == 5
