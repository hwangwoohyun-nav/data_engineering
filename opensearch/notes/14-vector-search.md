# 14. 벡터 검색: k-NN 플러그인, 하이브리드 검색, neural search

**한 줄 요약**: `knn_vector` 필드(엔진 lucene/faiss, `space_type`) 에 벡터를 넣고 `knn` 쿼리(HNSW 근사, `k`/`min_score`/`filter`) 로 찾는다. `hybrid` 쿼리는 BM25 와 벡터 점수를 검색 파이프라인(`normalization-processor` min_max + arithmetic_mean 가중, 또는 RRF) 로 정규화·결합하며 파이프라인 없이 돌리면 오류 대신 깨진 결과가 온다. ML Commons 에 로컬 임베딩 모델을 등록·배포하면 `text_embedding` ingest processor 와 `neural` 쿼리로 서버 안에서 임베딩까지 끝낼 수 있다(Elasticsearch 의 유료 ELSER/inference 에 해당하는 부분이 무료 플러그인).

## 핵심 개념

- **매핑**: `index.knn: true` 설정 + `knn_vector {dimension, method: {name: hnsw, engine: lucene|faiss, space_type: cosinesimil|l2|innerproduct, parameters: {m, ef_construction}}}`. method 를 생략하면 매핑에 안 보이고 기본(faiss hnsw l2) 을 쓴다. 차원이 다른 벡터로 질의하면 400.
- **점수**: lucene cosinesimil 은 `(1 + cos) / 2`, faiss l2 는 `1 / (1 + 거리²)`. 근사(HNSW) 결과를 테스트는 전수 코사인과 비교했다(200 건 작은 그래프라 정확 상위와 같다). 정확 탐색이 필요하면 `script_score` + `knn_score`(lang `knn`) 로 같은 점수가 나온다(작은 인덱스/강한 필터 뒤에 유용).
- **필터**: `knn.filter` 는 그래프 탐색 중 적용되는 효율적 필터라 k 개 전부 조건을 만족한다. `post_filter` 는 k 개를 먼저 뽑고 거르니 결과가 모자란다. **radial**: `k` 대신 `min_score`(또는 `max_distance`) 로 임계값 검색.
- **hybrid**: `{"hybrid": {"queries": [match, knn]}}` + `?search_pipeline=` 에 `phase_results_processors: normalization-processor {normalization: min_max|l2, combination: arithmetic_mean|geometric_mean|harmonic_mean, weights}`. 각 하위 쿼리 결과를 따로 받아(샤드 단계) 정규화 뒤 결합. 한쪽에만 걸린 문서는 그쪽 점수만 반영(다른 쪽 0). `score-ranker-processor {combination: rrf}` 는 순위 기반 `Σ 1/(60 + rank)`. 가중치 `[0, 1]` 로 몰면 knn 1 위가 1.0.
- **ML Commons 로컬 모델**: `POST _plugins/_ml/models/_register {name: huggingface/sentence-transformers/all-MiniLM-L6-v2, version: 1.0.2, model_format: TORCH_SCRIPT}` → 태스크(다운로드 ~20초, 청크 문서로 `.plugins-ml-model` 에 저장) → `_deploy` → `_predict/text_embedding/<id>` 로 384 차원. 단일 노드는 `plugins.ml_commons.only_run_on_ml_node: false` 가 필요하고, 배포 중 JVM 힙이 `jvm_heap_memory_threshold`(기본 85%) 를 넘으면 `Memory Circuit Breaker is open` 으로 실패한다(1GB 힙 실습에선 100 으로). 끝나면 `_undeploy`(등록은 남겨 재사용).
- **neural search**: ingest 파이프라인 `text_embedding {model_id, field_map: {title: title_vec}}` 을 인덱스 `default_pipeline` 으로 두면 색인 때 벡터가 붙는다. `neural {title_vec: {query_text, model_id, k}}` 가 질의 문장을 같은 모델로 임베딩해 knn 검색. "dessert recipe" 로 'Chocolate cake recipe' 가, "mountain walking" 으로 'hiking trails' 가 1 위(BM25 는 단어가 없어 0 건). `neural_query_enricher` request processor 에 `default_model_id` 를 두면 쿼리에 model_id 를 생략할 수 있다. hybrid 에 neural 을 넣으면 의미 + 키워드 결합.
- Elasticsearch 와 비교: ES 는 `dense_vector` + `knn` 검색 옵션(top-level `knn`), RRF 는 유료 기능이었고 서버 측 임베딩(inference API/ELSER) 도 라이선스. OpenSearch 는 전부 Apache 2.0 플러그인(k-NN, neural-search, ml-commons).

## 헷갈렸던 점 / 함정

- 모델 `_search` 는 청크 문서(`chunk_number`) 도 같이 돌려준다. 모델 본문은 `must_not exists chunk_number` 로 거른다.
- `_plugins/_knn/stats` 의 `graph_memory_usage` 로 그래프가 off-heap 에 얼마나 올라왔는지 본다(`circuit_breaker_triggered`).
- knn 쿼리는 `size` 와 `k` 가 별개다. `k` 는 샤드마다 가져올 이웃 수, 최종 개수는 `size`.

## 오해 → 실제

- **오해**: lucene cosinesimil 점수는 `1 / (1 + (1 - cos))` 일 것이다 (faiss l2 처럼 거리 역수).
  **실제**: `(1 + cos) / 2`. `test_knn_mapping_and_query`.
- **오해**: 검색 파이프라인 없이 `hybrid` 쿼리를 보내면 400 이 날 것이다.
  **실제**: 200 으로 돌아오되 음수 구분자 점수와 같은 `_id` 가 반복되는 깨진 결과다. `test_hybrid_search`.
- **오해**: 1GB 힙 노드에서도 작은(90MB) 모델 배포는 될 것이다.
  **실제**: 기본 JVM 힙 임계 85% 에 걸려 `DEPLOY_FAILED`. 임계를 올리거나 힙을 키워야 한다. `model` 픽스처.

## 스스로 답해볼 질문

- 필터가 강할 때 knn 결과가 적게 오는 이유는? → post_filter 를 썼기 때문. `knn.filter` 는 k 개를 채운다 (`test_knn_filter_and_radial`).
- BM25 와 벡터 점수를 그냥 더하면 안 되는 이유는? → 척도가 다르다. min_max 정규화나 RRF 로 맞춘다 (`test_hybrid_search`).

## 대응 테스트

- [tests/test_14_vector_search.py](../tests/test_14_vector_search.py)

## 참고

- k-NN 플러그인: https://docs.opensearch.org/latest/vector-search/ , 근사 k-NN: https://docs.opensearch.org/latest/vector-search/vector-search-techniques/approximate-knn/
- 공간 타입과 점수: https://docs.opensearch.org/latest/field-types/supported-field-types/knn-spaces/
- 필터/radial: https://docs.opensearch.org/latest/vector-search/filter-search-knn/index/ , https://docs.opensearch.org/latest/vector-search/specialized-operations/radial-search-knn/
- 하이브리드: https://docs.opensearch.org/latest/vector-search/ai-search/hybrid-search/index/ , normalization-processor: https://docs.opensearch.org/latest/search-plugins/search-pipelines/normalization-processor/
- neural search / 사전 학습 모델: https://docs.opensearch.org/latest/vector-search/ai-search/semantic-search/ , https://docs.opensearch.org/latest/ml-commons-plugin/pretrained-models/
- ML Commons 설정: https://docs.opensearch.org/latest/ml-commons-plugin/cluster-settings/
