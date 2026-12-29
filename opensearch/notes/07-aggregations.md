# 07. 집계(aggregations)

**한 줄 요약**: 집계는 `size: 0` 검색의 `aggs` 로 doc values 위에서 돈다. metric(avg/stats/percentiles/cardinality) 과 bucket(terms/histogram/date_histogram/range/filters/composite) 을 중첩해 "버킷마다 metric" 을 만들고 pipeline(cumulative_sum/max_bucket/bucket_sort) 으로 버킷 결과를 다시 계산한다. text 필드는 doc values 가 없어 집계가 안 되고, `terms`/`cardinality`/`percentiles` 는 분산 근사라는 점을 알고 써야 한다.

## 핵심 개념

- **metric**: `avg/min/max/sum/value_count/stats/extended_stats`(분산·표준편차·bounds). `percentiles` 는 TDigest 근사, `cardinality` 는 HyperLogLog++ 근사(`precision_threshold` 기본 3000 아래에선 거의 정확: 951 유니크를 2% 안에서). 정확한 distinct count 가 필요하면 `composite` 로 버킷을 세거나 외부에서 센다.
- **bucket**: `terms`(상위 N, `size`, `order` 를 하위 metric 으로 가능, 배열 필드는 문서가 여러 버킷에 들어가 `doc_count` 합이 문서 수를 넘는다), `multi_terms`(복합 키, `key_as_string` `a|t1`), `histogram`(`interval`, 값이 없는 구간은 `min_doc_count: 0` 으로 채우되 데이터 범위 밖은 안 만든다), `date_histogram`(`calendar_interval: week` 는 월요일 시작, `format`), `range`(`to` 미포함, `key` 이름), `filters`(임의 쿼리별 버킷, `other_bucket_key`), `missing`, `global`(query 를 무시하고 전체 대비 비교), `composite`.
- **중첩과 정렬**: `aggs` 안에 `aggs`. `terms.order: {"avg": "desc"}` 로 하위 metric 기준 정렬, `top_hits` 로 버킷 대표 문서. `query` 로 범위를 좁힌 뒤 집계하고, `global` 로 전체 대비를 같은 요청에서 본다.
- **pipeline**: 부모 안 sibling 을 보는 `cumulative_sum`/`derivative`/`moving_fn`(`buckets_path: "s"`), 형제 집계를 보는 `max_bucket`/`avg_bucket`(`"d>s"`), 버킷을 하위 metric 으로 자르는 `bucket_sort`(terms 의 `order` 와 비슷하지만 다른 pipeline 뒤에 적용 가능).
- **composite**: 버킷이 수만 개일 때 `terms size` 를 키우는 대신 `sources` 조합 키를 정렬된 순서로 `size` 개씩 `after_key` 로 페이지네이션한다. 유일하게 "모든 버킷을 정확히 다 훑는" 방법.
- **text 집계 불가**: `Text fields are not optimised for operations that require per-document field data`. keyword(또는 동적 매핑의 `.keyword`) 로 집계한다. fielddata 를 켜는 건 힙을 먹으므로 피한다.
- **terms 는 근사**: 샤드마다 상위 `shard_size`(기본 `size × 1.5 + 10`) 개만 coordinating 노드로 보내 합친다. 샤드별 상위권이 다르면 어떤 키는 일부 샤드 값이 빠져 `doc_count` 가 모자라고, 그 최대 오차가 `doc_count_error_upper_bound` 다. `shard_size` 를 키우면 정확해진다(1 로 줄이면 틀린 답이 나오는 걸 테스트로 확인). `sum_other_doc_count` 는 size 밖으로 밀린 문서 수.

## 헷갈렸던 점 / 함정

- `histogram` 은 데이터 최소~최대 범위 안의 빈 구간만 `min_doc_count: 0` 으로 채운다. 끝 구간(100) 이 없으면 안 나온다 → `extended_bounds` 로 강제.
- `date_histogram` 의 `calendar_interval: week` 버킷 키는 그 주 월요일이라 1월 1일 데이터가 `2025-12-29` 버킷에 들어간다.
- `range` 의 `to` 는 미포함, `from` 은 포함. 기본 키 문자열은 `*-50.0` 처럼 소수점이 붙는다.

## 오해 → 실제

- **오해**: `histogram(interval 25, min_doc_count 0)` 은 0~100 을 5 버킷(0,25,50,75,100) 으로 채울 것이다.
  **실제**: 최대값이 100 미만이라 100 버킷은 없다(4개). 빈 버킷은 데이터 범위 안에서만. `test_histogram_date_histogram_range_filters`.

## 스스로 답해볼 질문

- text 필드로 terms 집계하면 왜 오류인가? → doc values 가 없어서 (`test_terms_bucket_and_text_not_allowed`).
- terms 의 doc_count 는 항상 정확한가? → 아니다. `shard_size` 가 작으면 틀리고 `doc_count_error_upper_bound` 가 그 한계 (`test_terms_is_approximate_across_shards`).

## 대응 테스트

- [tests/test_07_aggregations.py](../tests/test_07_aggregations.py)

## 참고

- 집계 개요: https://docs.opensearch.org/latest/aggregations/
- metric 집계: https://docs.opensearch.org/latest/aggregations/metric/index/ (cardinality: https://docs.opensearch.org/latest/aggregations/metric/cardinality/)
- bucket 집계: https://docs.opensearch.org/latest/aggregations/bucket/index/ (terms 의 shard_size/오차: https://docs.opensearch.org/latest/aggregations/bucket/terms/ , composite: https://docs.opensearch.org/latest/aggregations/bucket/composite/ , multi_terms: https://docs.opensearch.org/latest/aggregations/bucket/multi-terms/)
- pipeline 집계: https://docs.opensearch.org/latest/aggregations/pipeline/index/
