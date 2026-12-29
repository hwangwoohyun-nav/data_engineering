# 05. relevance: BM25, explain, boost, function_score, search pipeline

**한 줄 요약**: `_score` 는 BM25 = idf(희귀할수록 ↑) × 포화된 tf(같은 단어가 더 나와도 체감) × 길이 정규화(짧을수록 ↑) 이며 `explain` 으로 식을 그대로 볼 수 있다. 순위를 바꾸는 손잡이는 필드 boost, `multi_match` 의 type, `function_score`/`script_score`(인기도 같은 신호 결합) 이고, OpenSearch 는 여기에 **search pipeline**(서버 쪽 요청/응답 프로세서) 을 더해 클라이언트 모르게 필터·후처리를 끼워 넣을 수 있다.

## 핵심 개념

- **BM25**: `weight = idf × tf`. `idf = log(1 + (N - n + 0.5)/(n + 0.5))`(N 문서 수, n 단어 포함 문서 수), `tf = freq / (freq + k1 × (1 - b + b × dl/avgdl))`(k1 1.2, b 0.75; `dl` 은 필드 길이로 norm 에 근사 저장). 4번 나온 긴 문서(tf 0.625) 가 1번 나온 짧은 문서(0.714) 를 못 이긴다 → "많이 나오면 항상 높다" 는 틀리다. `explain: true`(검색) / `explain(index, id)`(문서 하나, `matched`) 로 분해식을 본다.
- **boost / multi_match**: `fields: ["title", "body^5"]` 로 필드 가중치. `type`: `best_fields`(기본, 제일 잘 맞는 필드 점수; `operator: and` 는 **한 필드 안에** 모든 단어) / `most_fields`(필드 점수 합, 같은 텍스트를 여러 분석기로 색인했을 때) / `cross_fields`(필드를 합쳐 한 필드처럼: `title:dog + body:fox` 가 and 로 맞는다). `bool.should` + `boost` 로 "맞으면 가산".
- **function_score**: 텍스트 점수에 신호를 결합. `field_value_factor`(`log1p(likes)` 등), `weight` + `filter` 로 조건별 가중, `random_score`, `gauss` 등 decay. `boost_mode`(쿼리 점수와 결합: multiply/replace/sum …), `score_mode`(함수들끼리: sum/multiply/max …). 어느 함수도 안 맞는 문서는 0 이 아니라 쿼리 점수 그대로다. `script_score` 는 Painless 로 자유 계산(`doc['likes'].value * params.w`), 없는 필드를 참조하면 400.
- **샤드와 idf**: 점수는 샤드 단위로 계산되므로 샤드가 여러 개면 같은 내용의 문서 점수가 샤드 배치에 따라 다르다(문서가 적을수록 심함). `search_type=dfs_query_then_fetch` 가 전역 통계를 먼저 모아 같게 만든다(왕복 추가). 샤드 1개면 문제 없다.
- **search pipeline** (OpenSearch 2.9+): `PUT /_search/pipeline/<id>` 에 `request_processors`(`filter_query`: 쿼리에 필터를 AND 로 끼움, `script`, `oversample` …) 와 `response_processors`(`rename_field`, `truncate_hits`, `sort`, `collapse`, 14장의 `normalization-processor` …), `phase_results_processors` 를 정의한다. 적용은 쿼리 파라미터 `search_pipeline=<id>`, 인덱스 설정 `index.search.default_pipeline`(클라이언트가 몰라도 적용, `search_pipeline=_none` 으로 해제), 또는 요청 본문 `search_pipeline: {...}` 인라인. 테넌트 격리/기본 필터/응답 형식 맞추기를 서버 쪽에 둘 수 있다. 지운 파이프라인을 기본으로 가리키면 검색이 400 `Pipeline ... is not defined`.

## 헷갈렸던 점 / 함정

- `truncate_hits` 는 `hits.hits` 만 자르고 `hits.total` 은 그대로다 (`size` 와 다름).
- `filter_query` 프로세서가 끼운 필터는 응답에 보이지 않는다. 결과가 이상하면 `index.search.default_pipeline` 부터 확인한다.
- `explain` 응답의 트리 구조는 쿼리 모양에 따라 깊이가 다르다 (`score(freq=...)` 층이 있기도 없기도). 테스트는 description 접두어로 찾는다.

## 오해 → 실제

- **오해**: `function_score` 에서 어느 함수도 안 맞는 문서는 점수 0 일 것이다 (`score_mode: sum`).
  **실제**: 쿼리 점수(1.0, match_all) 가 그대로 남는다. 함수가 하나도 없으면 결합 자체를 건너뛴다. `test_function_score_and_script_score`.

## 스스로 답해볼 질문

- 같은 단어가 2번 나온 문서가 항상 더 높나? 짧은 문서는? → tf 포화와 길이 정규화 때문에 아니다 (`test_bm25_tf_idf_length`).
- 검색 결과 후처리를 서버에 둘 수 있나? → search pipeline (`test_search_pipeline_processors`).
- 같은 문서인데 점수가 실행마다/샤드마다 다르면? → 샤드별 idf, `dfs_query_then_fetch` (`test_dfs_query_then_fetch_for_multi_shard_idf`).

## 대응 테스트

- [tests/test_05_relevance.py](../tests/test_05_relevance.py)

## 참고

- Explain API: https://docs.opensearch.org/latest/api-reference/explain/
- multi_match: https://docs.opensearch.org/latest/query-dsl/full-text/multi-match/
- function_score: https://docs.opensearch.org/latest/query-dsl/compound/function-score/
- script_score: https://docs.opensearch.org/latest/query-dsl/specialized/script-score/
- Search pipelines: https://docs.opensearch.org/latest/search-plugins/search-pipelines/index/ , 프로세서 목록: https://docs.opensearch.org/latest/search-plugins/search-pipelines/search-processors/
- search_type (dfs_query_then_fetch): https://docs.opensearch.org/latest/api-reference/search/#query-parameters
