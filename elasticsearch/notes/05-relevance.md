# 05. relevance: BM25, explain, boost, multi_match

**한 줄 요약**: `_score` 는 BM25 다: term 마다 **idf(희귀할수록 큼) × tf(많을수록 크지만 포화) × 길이 정규화(짧은 문서 유리)** 를 구해 더한다. 통계(idf)는 **필드별·샤드별** 로 계산되므로, 필드가 다르면 같은 단어라도 가중치가 다르고 샤드가 다르면 같은 문서라도 점수가 다르다.

## 핵심 개념

- **BM25 공식** (`explain=True` 의 details 에 그대로 나온다):
  - `idf = ln(1 + (N - n + 0.5) / (n + 0.5))`, N = 샤드의 문서 수, n = 그 term 을 가진 문서 수.
  - `tf = freq / (freq + k1 × (1 - b + b × dl / avgdl))`, k1=1.2, b=0.75. freq 가 늘어도 1 에 수렴(포화)하고, dl(필드 길이) 이 평균보다 길면 깎인다.
  - 문서 점수 = 매치된 term 들의 `boost × idf × tf` 합 (OR 매치는 합).
- 그래서 "fox" 한 번인 1단어 문서가 "fox" 두 번인 15단어 문서보다 높다. tf 2 의 이득보다 길이 패널티가 크다.
- **`explain`**: `es.explain(index, id, query)` 또는 검색에 `explain=True`. `weight(title:fox in 3) [PerFieldSimilarity], result of:` 아래 `boost`, `idf`, `tf` 가 값과 함께 트리로 나온다. 순위가 이상할 때 첫 번째 도구.
- **boost** 는 점수에 선형으로 곱해진다 (`boost: 2` → 정확히 2배). 필드 boost 는 `fields: ["title^3", "body"]`.
- **multi_match 유형**: `best_fields`(기본, 필드별 점수 중 최댓값. `tie_breaker` 로 나머지를 일부 가산) / `most_fields`(합. 같은 내용을 여러 분석기로 색인한 필드들을 모을 때) / `cross_fields`(필드들을 하나로 보고 term 단위로 매치. `operator: and` 가 "john 은 first 에, smith 는 last 에" 를 허용. 이름/주소처럼 한 개념이 여러 필드에 흩어질 때). `best_fields` + `and` 는 한 필드 안에 두 단어가 다 있어야 한다.
- **function_score**: BM25 점수에 신호를 섞는다. `field_value_factor`(인기도 등, `modifier: log1p`, `missing`) / `weight` + `filter` / `random_score(seed)` / `script_score`. `boost_mode` 가 쿼리 점수와 함수값의 결합(`multiply` 기본, `replace`, `sum`...), 여러 함수는 `score_mode` 로 합친다. 함수값이 0 이면 점수 0 이지만 결과에서 빠지진 않는다 (`min_score` 로 거른다).
- **`script_score` 쿼리**: painless 로 `_score` 와 `doc['field']` 를 조합. 벡터 유사도(12장)도 여기서.
- **샤드별 idf**: 각 샤드가 자기 문서 통계로 idf 를 계산해 점수를 매긴 뒤 코디네이터가 합친다(`query_then_fetch`). 같은 문서가 다른 샤드에 있으면 점수가 다를 수 있다. `search_type=dfs_query_then_fetch` 는 먼저 전역 통계를 모아(한 번 더 왕복) 점수를 맞춘다. 문서가 많으면 샤드별 통계가 비슷해져 보통 필요 없다.

## 실습 순서

1. 길이/tf 가 다른 fox 문서들로 순위와 `explain` 의 idf/tf 값 확인, idf 를 손으로 계산해 비교.
2. `boost: 2` 가 정확히 2배인지.
3. fox(4/5 문서) 와 platypus(2/5) 의 term 별 가중치, 합이 문서 점수.
4. `multi_match` best/most/cross 와 tie_breaker, 필드 boost.
5. `function_score` 로 likes 가 BM25 를 뒤집는 것, `replace`, 시드 random.
6. 3 샤드 인덱스에 routing 으로 같은 문서를 다른 샤드에 두고 점수 차이 → dfs 로 같아지는 것.

## 헷갈렸던 점 / 함정

- idf 의 N, n 은 **필드 단위** 다. title 에는 흔한 단어가 body 에서는 희귀하면 body 매치가 더 높은 점수를 받는다. multi_match 결과를 비교할 땐 필드별 통계를 염두에 둔다.
- `explain` 의 `weight(title:fox in 3)` 의 숫자는 세그먼트 내부 문서 번호이지 `_id` 가 아니다.
- `random_score` 는 `seed` 와 `field`(`_seq_no` 등 문서당 고정값) 를 함께 줘야 재현된다.
- `function_score` 는 오래된 API 지만 여전히 동작한다. 새 코드는 `script_score` 쿼리나 `rank_feature`/`distance_feature` 로도 같은 일을 한다.

## 오해 → 실제

- **오해**: `multi_match best_fields` 에서 title 과 body 둘 다 "fox" 인 문서와 title 만 "fox" 인 문서는 동점이다 (title 점수가 같으니까).
  **실제**: 처음 데이터에선 body 에 fox 가 더 희귀해 body:fox 의 idf(0.69) 가 title:fox(0.18) 보다 커서 "둘 다" 문서가 body 점수로 이겼다. idf 는 필드별이다. body 에만 fox 인 문서를 하나 더 넣어 두 필드의 문서 빈도를 맞추자 동점이 됐다. `test_multi_match_types`.

## 스스로 답해볼 질문

- 같은 단어가 2번 나온 문서가 항상 더 높나? → 아니다. 길이 정규화가 tf 포화보다 세다 (`test_bm25_length_normalization_and_tf_saturation`).
- 인기도를 순위에 반영하려면? → `function_score` 의 `field_value_factor` 또는 `script_score` (`test_function_score_changes_ranking`, `test_script_score`).
- 같은 문서인데 점수가 다르다면? → 샤드별 idf. `dfs_query_then_fetch` 또는 샤드 수 1 (`test_shard_local_idf_vs_dfs`).

## 대응 테스트

- [tests/test_05_relevance.py](../tests/test_05_relevance.py)

## 참고

- 유사도 모듈 (BM25 k1, b): https://www.elastic.co/docs/reference/elasticsearch/index-settings/similarity
- Explain API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-explain
- multi_match 쿼리 유형: https://www.elastic.co/docs/reference/query-languages/query-dsl/query-dsl-multi-match-query
- function_score 쿼리: https://www.elastic.co/docs/reference/query-languages/query-dsl/query-dsl-function-score-query
- script_score 쿼리: https://www.elastic.co/docs/reference/query-languages/query-dsl/query-dsl-script-score-query
- search_type (dfs_query_then_fetch): https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-search#operation-search-search_type
- BM25 설명 (Elastic 블로그 "Practical BM25"): https://www.elastic.co/blog/practical-bm25-part-2-the-bm25-algorithm-and-its-variables
