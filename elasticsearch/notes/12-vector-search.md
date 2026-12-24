# 12. 벡터 검색: dense_vector, kNN, 하이브리드

**한 줄 요약**: `dense_vector` 필드는 기본으로 **HNSW 그래프(int8 양자화)** 로 색인되고 `knn` 검색은 그 그래프를 타는 **근사 최근접 탐색** 이다. 그래서 `num_candidates` 가 작으면 진짜 이웃을 놓친다(recall < 1). 정확한 답은 `script_score` 의 `cosineSimilarity` 로 전수 비교하면 나온다. BM25 와 kNN 을 합치는 RRF retriever 는 basic 라이선스에서 막혀 있어 클라이언트에서 합쳤다.

## 핵심 개념

- **매핑**: `{"type": "dense_vector", "dims": N}` 만 주면 `index: true`, `similarity: cosine`, `index_options.type: int8_hnsw`(float 을 int8 로 양자화한 HNSW, 메모리 1/4). 차원이 다른 벡터는 400 `has a different number of dimensions`. `index_options.type: flat` 은 그래프 없이 전수 비교(작은 데이터/정확성), `element_type: byte` 는 -128~127 정수 벡터. 유사도 `l2_norm` 점수는 `1/(1+거리²)`, `cosine` 은 `(1+cos)/2`, `dot_product` 는 정규화된 벡터 전제.
- **knn 검색**: `search(knn={"field", "query_vector", "k", "num_candidates"})`. 샤드마다 `num_candidates` 개 후보를 그래프에서 모아 상위 `k` 를 돌려준다. `num_candidates` 를 `k` 와 같게 주면 2,000 개 랜덤 벡터에서도 평균 recall 이 1 미만이었고, 300 이면 ≥ 0.95. 후보가 늘면 정확해지지만 느려진다. `similarity` 문턱으로 "그보다 못한 이웃" 은 버린다.
- **정확 탐색**: `script_score` + `cosineSimilarity(params.q, 'v') + 1.0`(음수 점수 방지). 모든 문서를 보므로 느리지만 recall 1. knn 결과가 맞는지 검증하는 기준.
- **필터**: `knn.filter` 는 **pre-filter** — 필터를 통과한 문서 중에서 k 개를 찾으므로 항상 k 개가 나온다. 쿼리 `bool.filter` 와 knn 을 따로 두면 post-filter 가 되어 k 개보다 적게 남는다.
- **하이브리드**: `retriever: {"rrf": {"retrievers": [standard, knn]}}` 가 공식 방법이지만 **basic 라이선스에선 403** `current license is non-compliant for [Reciprocal Rank Fusion (RRF)]`. 대안 (1) 두 검색을 따로 하고 클라이언트에서 `score = Σ 1/(60 + rank)` 로 합친다, (2) 한 요청에 `query` + `knn` 을 같이 주면 점수를 **합산** 한다(`boost` 로 비율). RRF 는 점수 스케일이 다른 두 결과를 순위만으로 섞어 BM25 와 벡터를 공정하게 합치는 식이다.
- 임베딩 생성은 ES 밖(모델)에서 한다. ES 안에서 하려면 `semantic_text` + inference endpoint(ELSER/E5, ML 노드 필요) 를 쓴다. 이 실습은 랜덤 단위 벡터로 "검색 엔진 쪽" 동작만 본다.

## 실습 순서

1. 8차원 랜덤 단위 벡터 2,000개 + 텍스트/카테고리, forcemerge 로 세그먼트 1개.
2. 매핑 기본값, 차원 불일치 400, `flat` + `l2_norm`, `byte`.
3. knn 점수 = `(1+cos)/2` (int8 양자화 오차 1e-2 이내), 후보 500 이면 정확 탐색과 같은 순서.
4. 쿼리 20개로 recall(num_candidates 10 vs 300) 비교.
5. `knn.filter` 로 k 개 전부 `cat=c1`, `similarity` 문턱.
6. `rrf` 403 확인 → 클라이언트 RRF → `query`+`knn` 합산.

## 헷갈렸던 점 / 함정

- `cosineSimilarity` 는 [-1, 1] 이라 `script_score` 가 음수를 거부한다 → `+ 1.0`.
- int8 양자화라 knn 점수가 정확한 cos 와 1e-3 수준으로 다르다. 순위 비교는 괜찮지만 점수 자체를 상수와 비교하지 않는다.
- `k` ≤ `num_candidates` ≤ 10,000. `num_candidates` 는 샤드별이므로 샤드가 많으면 코디네이터가 모으는 후보도 늘어난다.
- 벡터 필드는 `_source` 에 그대로 저장돼 응답이 커진다. `source=False` 나 `excludes`.

## 오해 → 실제

- **오해**: `rrf` retriever 는 기본(basic) 라이선스에서 쓸 수 있다.
  **실제**: 403 `security_exception: current license is non-compliant for [Reciprocal Rank Fusion (RRF)]`. 공식 문서의 하이브리드 예제는 유료 구독 기능이다. 클라이언트 RRF 또는 `query`+`knn` 점수 합산으로 대신한다. `test_hybrid_rrf_retriever_needs_license_so_fuse_client_side`.
- **오해**: 차원 불일치 오류 문구는 "has more dimensions than defined in the mapping" 이다. **실제**: "has a different number of dimensions [2] than defined in the mapping [8]". `test_dense_vector_mapping_defaults_and_validation`.

## 스스로 답해볼 질문

- kNN 결과가 brute-force 와 다를 수 있는 이유는? → HNSW 근사 + 후보 수 제한 + int8 양자화 (`test_hnsw_is_approximate_recall_depends_on_num_candidates`).
- 필터를 걸면 결과가 k 개보다 적어지나? → `knn.filter` 는 pre-filter 라 k 개 (`test_knn_filter_is_pre_filter`).
- BM25 와 벡터를 어떻게 섞나? → RRF(유료) 또는 클라이언트 RRF / 점수 합산 (`test_hybrid_rrf_retriever_needs_license_so_fuse_client_side`).

## 대응 테스트

- [tests/test_12_vector_search.py](../tests/test_12_vector_search.py)

## 참고

- dense_vector 타입 (index_options, similarity, 양자화): https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/dense-vector
- kNN search (num_candidates, filter, similarity): https://www.elastic.co/docs/solutions/search/vector/knn
- script_score 의 벡터 함수: https://www.elastic.co/docs/reference/scripting-languages/painless/painless-functions-score-context
- Retrievers / RRF: https://www.elastic.co/docs/reference/elasticsearch/rest-apis/retrievers
- 구독별 기능 (RRF 는 Platinum): https://www.elastic.co/subscriptions
