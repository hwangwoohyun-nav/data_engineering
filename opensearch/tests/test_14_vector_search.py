"""notes/14-vector-search.md 의 증거: knn_vector 매핑(lucene/faiss, space_type), knn 쿼리 vs 정확 script_score, 필터, radial, 하이브리드(normalization-processor min_max/arithmetic_mean, RRF), ML Commons 로컬 모델 + text_embedding 파이프라인 + neural 쿼리."""
import math
import random
import time
import uuid

import pytest
from opensearchpy import RequestError
from opensearchpy.helpers import bulk

from conftest import wait_for

DIM = 4
MODEL_NAME = "huggingface/sentence-transformers/all-MiniLM-L6-v2"


def cosine(a, b):
    return sum(x * y for x, y in zip(a, b)) / (math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b)))


@pytest.fixture(scope="module")
def vectors(osc):
    name = "learn-knn-" + uuid.uuid4().hex[:8]
    osc.indices.create(index=name, body={"settings": {"number_of_replicas": 0, "index.knn": True}, "mappings": {"properties": {
        "v": {"type": "knn_vector", "dimension": DIM, "method": {"name": "hnsw", "engine": "lucene", "space_type": "cosinesimil", "parameters": {"ef_construction": 64, "m": 16}}},
        "vf": {"type": "knn_vector", "dimension": DIM, "method": {"name": "hnsw", "engine": "faiss", "space_type": "l2"}},
        "vd": {"type": "knn_vector", "dimension": DIM},
        "cat": {"type": "keyword"}, "title": {"type": "text"}}}})
    rnd = random.Random(0)
    docs = [{"_id": str(i), "v": [rnd.random() for _ in range(DIM)], "vf": [rnd.random() for _ in range(DIM)], "vd": [rnd.random() for _ in range(DIM)],
             "cat": "ab"[i % 2], "title": "apple pie" if i % 3 == 0 else "banana bread"} for i in range(200)]
    bulk(osc, ({"_index": name, **d} for d in docs), refresh=True)
    yield name, {d["_id"]: d for d in docs}
    osc.indices.delete(index=name, ignore_unavailable=True)


def test_knn_mapping_and_query(osc, vectors):
    name, docs = vectors
    props = osc.indices.get_mapping(index=name)[name]["mappings"]["properties"]
    assert props["vd"] == {"type": "knn_vector", "dimension": DIM}                                   # method 생략: 기본(faiss hnsw l2) 은 매핑에 안 보인다
    assert props["v"]["method"]["engine"] == "lucene" and props["v"]["method"]["space_type"] == "cosinesimil"
    q = [0.5, 0.5, 0.5, 0.5]
    hits = osc.search(index=name, body={"size": 3, "query": {"knn": {"v": {"vector": q, "k": 3}}}})["hits"]["hits"]
    # 근사(HNSW) 결과를 전수 코사인으로 검증: 200 건 작은 그래프라 정확 상위 3 과 같다. lucene cosinesimil 점수는 (1 + cos) / 2
    exact = sorted(docs, key=lambda i: -cosine(docs[i]["v"], q))[:3]
    assert [h["_id"] for h in hits] == exact
    assert hits[0]["_score"] == pytest.approx((1 + cosine(docs[exact[0]]["v"], q)) / 2, abs=1e-4)
    # script_score + knn_score (정확 탐색) 는 같은 순서/점수
    ex = osc.search(index=name, body={"size": 3, "query": {"script_score": {"query": {"match_all": {}}, "script": {"source": "knn_score", "lang": "knn", "params": {"field": "v", "query_value": q, "space_type": "cosinesimil"}}}}})["hits"]["hits"]
    assert [(h["_id"], round(h["_score"], 4)) for h in ex] == [(h["_id"], round(h["_score"], 4)) for h in hits]
    # faiss l2: 점수 1 / (1 + 거리²)
    hf = osc.search(index=name, body={"size": 1, "query": {"knn": {"vf": {"vector": q, "k": 1}}}})["hits"]["hits"][0]
    d2 = sum((x - y) ** 2 for x, y in zip(docs[hf["_id"]]["vf"], q))
    assert hf["_score"] == pytest.approx(1 / (1 + d2), abs=1e-4)
    with pytest.raises(RequestError):                                                                   # 차원 불일치
        osc.search(index=name, body={"query": {"knn": {"v": {"vector": [0.1, 0.2], "k": 1}}}})


def test_knn_filter_and_radial(osc, vectors):
    """filter 는 효율적 필터(그래프 탐색 중 적용): k 개가 모두 조건을 만족한다. post_filter 였다면 k 개 중 일부만 남는다. radial(min_score) 은 k 없이 임계값으로."""
    name, docs = vectors
    q = [0.5, 0.5, 0.5, 0.5]
    hits = osc.search(index=name, body={"size": 5, "query": {"knn": {"v": {"vector": q, "k": 5, "filter": {"term": {"cat": "a"}}}}}})["hits"]["hits"]
    assert len(hits) == 5 and all(h["_source"]["cat"] == "a" for h in hits)
    exact_a = sorted((i for i in docs if docs[i]["cat"] == "a"), key=lambda i: -cosine(docs[i]["v"], q))[:5]
    assert [h["_id"] for h in hits] == exact_a
    post = osc.search(index=name, body={"size": 5, "query": {"knn": {"v": {"vector": q, "k": 5}}}, "post_filter": {"term": {"cat": "a"}}})["hits"]["hits"]
    assert 0 < len(post) < 5                                                                           # 5 개를 먼저 뽑고 거르니 모자란다
    radial = osc.search(index=name, body={"size": 100, "query": {"knn": {"v": {"vector": q, "min_score": 0.99}}}})["hits"]["hits"]
    assert radial and all(h["_score"] >= 0.99 for h in radial)
    assert len(radial) == sum(1 for i in docs if (1 + cosine(docs[i]["v"], q)) / 2 >= 0.99)
    stats = osc.http.get("/_plugins/_knn/stats")
    assert stats["circuit_breaker_triggered"] is False and list(stats["nodes"].values())[0]["graph_memory_usage"] >= 0


@pytest.fixture
def hybrid_pipeline(osc):
    made = []

    def make(body):
        pid = "learn-hyb-" + uuid.uuid4().hex[:8]
        osc.http.put(f"/_search/pipeline/{pid}", body=body)
        made.append(pid)
        return pid
    yield make
    for pid in made:
        osc.http.delete(f"/_search/pipeline/{pid}")


def test_hybrid_search(osc, vectors, hybrid_pipeline):
    """hybrid 쿼리는 하위 쿼리를 따로 실행해 점수를 정규화(min_max)·결합(arithmetic_mean, 가중치) 한다. 검색 파이프라인(phase_results_processors) 없이는 실행 불가."""
    name, docs = vectors
    q = [0.5, 0.5, 0.5, 0.5]
    hybrid = {"hybrid": {"queries": [{"match": {"title": "apple"}}, {"knn": {"v": {"vector": q, "k": 5}}}]}}
    raw = osc.search(index=name, body={"size": 3, "query": hybrid})["hits"]["hits"]                      # 파이프라인 없이는 오류가 아니라 깨진 결과(구분자 점수, 같은 _id 반복)
    assert any(h["_score"] < 0 for h in raw) and len({h["_id"] for h in raw}) < len(raw)
    pid = hybrid_pipeline({"phase_results_processors": [{"normalization-processor": {"normalization": {"technique": "min_max"}, "combination": {"technique": "arithmetic_mean", "parameters": {"weights": [0.5, 0.5]}}}}]})
    hits = osc.search(index=name, body={"size": 3, "query": hybrid}, params={"search_pipeline": pid})["hits"]["hits"]
    # 'apple' 문서는 BM25 점수가 전부 같아 min_max 로 1.0, knn 쪽은 없음(0) → 0.5·1 + 0.5·0 = 0.5. knn 상위 5 중 apple 이 아닌 것은 0.5·0 + 0.5·s
    top = max(h["_score"] for h in hits)
    assert top == pytest.approx(0.5, abs=1e-6) or top > 0.5                                          # 둘 다에 걸린 문서가 있으면 0.5 초과
    # 가중치를 knn 쪽으로 몰면 knn 1위가 1위
    pid2 = hybrid_pipeline({"phase_results_processors": [{"normalization-processor": {"normalization": {"technique": "min_max"}, "combination": {"technique": "arithmetic_mean", "parameters": {"weights": [0.0, 1.0]}}}}]})
    hits2 = osc.search(index=name, body={"size": 1, "query": hybrid}, params={"search_pipeline": pid2})["hits"]["hits"]
    knn_top = osc.search(index=name, body={"size": 1, "query": {"knn": {"v": {"vector": q, "k": 5}}}})["hits"]["hits"][0]["_id"]
    assert hits2[0]["_id"] == knn_top and hits2[0]["_score"] == pytest.approx(1.0)
    # RRF: 1/(60 + rank) 합
    rrf = hybrid_pipeline({"phase_results_processors": [{"score-ranker-processor": {"combination": {"technique": "rrf"}}}]})
    hits3 = osc.search(index=name, body={"size": 3, "query": hybrid}, params={"search_pipeline": rrf})["hits"]["hits"]
    assert all(0 < h["_score"] < 2 / 61 + 1e-9 for h in hits3) and hits3[0]["_score"] >= hits3[-1]["_score"]


@pytest.fixture(scope="module")
def model(osc):
    """ML Commons 에 사전 학습 모델(384 차원) 을 등록·배포한다. 단일 노드라 only_run_on_ml_node 를 끄고 JVM 힙 임계를 올린다. 끝나면 undeploy(등록은 재사용)."""
    before = {k: v for k, v in osc.cluster.get_settings()["persistent"].items() if k.startswith("plugins.ml_commons")}
    osc.cluster.put_settings(body={"persistent": {"plugins.ml_commons.only_run_on_ml_node": False, "plugins.ml_commons.model_access_control_enabled": False,
                                                  "plugins.ml_commons.jvm_heap_memory_threshold": 100, "plugins.ml_commons.native_memory_threshold": 99}})
    found = osc.http.post("/_plugins/_ml/models/_search", body={"query": {"bool": {"must": {"term": {"name.keyword": MODEL_NAME}}, "must_not": {"exists": {"field": "chunk_number"}}}}})["hits"]["hits"]
    if found:
        mid = found[0]["_id"]
    else:
        task = osc.http.post("/_plugins/_ml/models/_register", body={"name": MODEL_NAME, "version": "1.0.2", "model_format": "TORCH_SCRIPT"})["task_id"]
        t = wait_for(lambda: (lambda t: t if t["state"] in ("COMPLETED", "FAILED") else None)(osc.http.get(f"/_plugins/_ml/tasks/{task}")), timeout=300, interval=3, what="모델 등록(다운로드)")
        assert t["state"] == "COMPLETED", t
        mid = t["model_id"]
    if osc.http.get(f"/_plugins/_ml/models/{mid}")["model_state"] != "DEPLOYED":
        task = osc.http.post(f"/_plugins/_ml/models/{mid}/_deploy")["task_id"]
        t = wait_for(lambda: (lambda t: t if t["state"] in ("COMPLETED", "FAILED") else None)(osc.http.get(f"/_plugins/_ml/tasks/{task}")), timeout=180, interval=2, what="모델 배포")
        assert t["state"] == "COMPLETED", t
    yield mid
    osc.http.post(f"/_plugins/_ml/models/{mid}/_undeploy")
    osc.cluster.put_settings(body={"persistent": {k: before.get(k) for k in ("plugins.ml_commons.only_run_on_ml_node", "plugins.ml_commons.model_access_control_enabled",
                                                                               "plugins.ml_commons.jvm_heap_memory_threshold", "plugins.ml_commons.native_memory_threshold")}})


def test_neural_search_with_local_model(osc, model):
    """text_embedding ingest processor 가 색인 때 벡터를 만들고, neural 쿼리가 질의 문장을 같은 모델로 임베딩해 knn 검색한다. 하이브리드로 BM25 와 결합."""
    mid = model
    info = osc.http.get(f"/_plugins/_ml/models/{mid}")
    assert info["model_state"] == "DEPLOYED" and info["model_config"]["embedding_dimension"] == 384 and info["algorithm"] == "TEXT_EMBEDDING"
    emb = osc.http.post(f"/_plugins/_ml/_predict/text_embedding/{mid}", body={"text_docs": ["hello world"], "return_number": True, "target_response": ["sentence_embedding"]})
    assert emb["inference_results"][0]["output"][0]["shape"] == [384]
    u = uuid.uuid4().hex[:8]
    name, pid, hp = f"learn-neural-{u}", f"learn-emb-{u}", f"learn-hyb-{u}"
    osc.ingest.put_pipeline(id=pid, body={"processors": [{"text_embedding": {"model_id": mid, "field_map": {"title": "title_vec"}}}]})
    osc.indices.create(index=name, body={"settings": {"number_of_replicas": 0, "index.knn": True, "default_pipeline": pid}, "mappings": {"properties": {
        "title": {"type": "text"}, "title_vec": {"type": "knn_vector", "dimension": 384, "method": {"name": "hnsw", "engine": "lucene", "space_type": "cosinesimil"}}}}})
    try:
        titles = ["How to bake sourdough bread at home", "Python asyncio tutorial for beginners", "Best hiking trails in the Alps",
                  "Kubernetes pod scheduling explained", "Chocolate cake recipe with ganache", "Trail running shoes review"]
        for i, t in enumerate(titles):
            osc.index(index=name, id=str(i), body={"title": t})
        osc.indices.refresh(index=name)
        assert len(osc.get(index=name, id="0")["_source"]["title_vec"]) == 384                             # 파이프라인이 벡터를 붙였다
        neural = lambda text, k=3: [h["_source"]["title"] for h in osc.search(index=name, body={"size": k, "_source": ["title"], "query": {"neural": {"title_vec": {"query_text": text, "model_id": mid, "k": k}}}})["hits"]["hits"]]
        assert neural("dessert recipe")[0] == "Chocolate cake recipe with ganache"                         # 'dessert' 라는 단어는 없다: 의미 검색
        assert neural("mountain walking", 1) == ["Best hiking trails in the Alps"]
        assert neural("container orchestration", 1) == ["Kubernetes pod scheduling explained"]
        assert osc.search(index=name, body={"query": {"match": {"title": "mountain walking"}}})["hits"]["total"]["value"] == 0   # BM25 는 단어가 없으면 0 건
        osc.http.put(f"/_search/pipeline/{hp}", body={"phase_results_processors": [{"normalization-processor": {"normalization": {"technique": "min_max"}, "combination": {"technique": "arithmetic_mean", "parameters": {"weights": [0.3, 0.7]}}}}]})
        hits = osc.search(index=name, body={"size": 2, "_source": ["title"], "query": {"hybrid": {"queries": [{"match": {"title": "recipe"}}, {"neural": {"title_vec": {"query_text": "dessert recipe", "model_id": mid, "k": 5}}}]}}},
                          params={"search_pipeline": hp})["hits"]["hits"]
        assert hits[0]["_source"]["title"] == "Chocolate cake recipe with ganache" and hits[0]["_score"] == pytest.approx(1.0)   # 둘 다 1위 → 정규화 뒤 1.0
        # neural_query_enricher 로 기본 모델을 두면 쿼리에 model_id 를 안 써도 된다
        osc.http.put(f"/_search/pipeline/{hp}-def", body={"request_processors": [{"neural_query_enricher": {"default_model_id": mid}}]})
        r = osc.search(index=name, body={"size": 1, "_source": ["title"], "query": {"neural": {"title_vec": {"query_text": "mountain walking", "k": 1}}}}, params={"search_pipeline": f"{hp}-def"})
        assert r["hits"]["hits"][0]["_source"]["title"] == "Best hiking trails in the Alps"
    finally:
        for p in (hp, f"{hp}-def"):
            try:
                osc.http.delete(f"/_search/pipeline/{p}")
            except Exception:
                pass
        osc.ingest.delete_pipeline(id=pid)
        osc.indices.delete(index=name)
