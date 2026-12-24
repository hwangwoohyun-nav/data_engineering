# 07. 집계(aggregations)

**한 줄 요약**: 집계는 검색 결과(쿼리 범위) 위에서 **bucket(문서를 묶기) → metric(묶음마다 계산) → pipeline(버킷 결과를 다시 계산)** 을 중첩하는 트리다. 각 샤드가 자기 몫을 계산해 올리고 코디네이터가 합치므로, `terms` 처럼 "상위 N개" 를 고르는 집계는 **근사** 이고 `cardinality`/`percentiles` 도 근사 알고리즘이다.

## 핵심 개념

- **metric**: `avg/sum/min/max/stats/value_count` 는 정확. `cardinality` 는 HyperLogLog++ (precision_threshold 3000 아래에서는 사실상 정확), `percentiles` 는 TDigest 근사. 필드가 없으면 `value: null`, `missing` 파라미터로 대체값.
- **bucket**: `terms`(기본 `size: 10`, doc_count desc, 동점은 key asc. `missing` 으로 값 없는 문서 버킷, `min_doc_count`, `order` 로 하위 metric 기준 정렬) / `histogram`(`interval`, `min_doc_count: 0` + `extended_bounds` 로 빈 구간 채움) / `date_histogram`(`calendar_interval: month` 등, key 는 epoch millis + `key_as_string`) / `range`(`to` 미포함) / `filters`(이름 붙은 조건별 개수) / `filter`, `global`, `missing`, `composite`.
- **하위 집계**: bucket 안에 `aggs` 를 또 둔다. `top_hits` 로 버킷 대표 문서. `terms` 의 `order: {"avg_price": "desc"}` 처럼 하위 metric 으로 정렬할 수 있다.
- **pipeline**: 부모 버킷들을 입력으로 받는다. `cumulative_sum`, `derivative`, `bucket_sort`(버킷 수준 정렬/페이징), `bucket_selector`(HAVING), 형제 `max_bucket`/`avg_bucket` (`buckets_path: "months>s"`). **형제 pipeline 은 선언 순서대로 실행된다**: `cumulative_sum` 을 `bucket_selector` 앞에 두면 제거될 버킷까지 누적된 값이 남는다.
- **composite**: 여러 source(terms/histogram/date_histogram) 의 조합 버킷을 키 순으로 `size` 개씩 돌려주고 `after_key` 로 다음 페이지. `terms` 의 size 를 키우는 대신 전체 버킷을 안정적으로 순회하는 유일한 방법.
- **범위**: 집계는 `query` 가 거른 문서 위에서 돈다. `global` 은 쿼리를 무시하고 인덱스 전체, `filter` 집계는 쿼리 범위 안에서 한 번 더 거른다. `size=0` 으로 hits 를 안 받는다.
- **text 필드는 집계 불가** (02장). `.keyword` 멀티필드.
- **terms 의 샤드 근사**: 각 샤드가 상위 `shard_size`(기본 `size × 1.5 + 10`) 개만 올린다. 여러 샤드에 고르게 퍼진 term 은 어느 샤드에서도 상위에 못 들어 과소집계되거나 아예 빠진다. 응답의 `doc_count_error_upper_bound`(전체: 샤드마다 마지막으로 올린 term 의 doc_count 합), `show_term_doc_count_error: true` 로 버킷별 오차(그 term 을 안 올린 샤드들의 마지막 doc_count 합), `sum_other_doc_count`(버킷에 안 들어간 문서 수). `shard_size` 를 키우면 정확해진다. 샤드가 가진 term 을 다 올렸으면 그 샤드의 기여는 0 이고, 단일 샤드면 항상 0.

## 실습 순서

1. 100 문서(cat 5종 + 10% 없음, price 0..99, day 1~3월)에서 metric 들, `cardinality` 100, `value_count` 90.
2. `terms` 기본 정렬, `missing`, `size` 와 `sum_other_doc_count`, `min_doc_count`.
3. `histogram`/`date_histogram`/`range`/`filters` 의 키와 경계.
4. `terms` + `avg` + `top_hits`, metric 기준 정렬.
5. `cumulative_sum` 과 `bucket_selector` 의 선언 순서 두 가지, `max_bucket`, `bucket_sort` 페이징.
6. `composite` 로 12개 버킷을 3개씩 순회.
7. `global`/`filter` 범위.
8. 3 샤드에 routing 으로 term 을 치우치게 넣고 `shard_size: 1` 에서 틀린 1위와 오차 값 → `shard_size: 2` 로 교정.

## 헷갈렸던 점 / 함정

- `range` 의 `to` 는 미포함, `histogram` 의 key 는 구간 시작값. `date_histogram` 의 `calendar_interval`(월/년처럼 길이가 변하는 단위) 과 `fixed_interval`(`30d`) 은 다른 파라미터다.
- `terms` 에서 `size` 를 키우는 건 메모리/네트워크 비용이 버킷 수에 비례한다. 전부 필요하면 `composite`.
- `cardinality` 결과를 "정확한 유니크 수" 로 보고하면 안 된다. 수백만 단위에선 수 % 오차.
- `bucket_sort` 의 `from/size` 는 버킷 페이징이지만 상위 terms 집계가 이미 `size` 만큼만 만든 버킷 안에서 자른다 → terms `size` 를 넉넉히.

## 오해 → 실제

- **오해**: `bucket_selector` 는 "HAVING" 이니 같은 레벨의 다른 pipeline(`cumulative_sum`) 보다 먼저 적용돼 누적합은 남은 버킷만 더한다.
  **실제**: 형제 pipeline 은 선언 순서대로다. `cumulative_sum` 을 먼저 쓰면 1월(780) 이 제거되기 전에 누적돼 2월 누적이 3160, selector 를 먼저 쓰면 2380 이다. `test_pipeline_aggregations`.
- **오해**: `doc_count_error_upper_bound` 는 1위 term x 의 오차 8 (x 를 안 올린 두 샤드의 마지막 값 4+4) 이다.
  **실제**: 최상위 값은 18 = 세 샤드가 마지막으로 올린 term 의 doc_count 합(10+4+4), 즉 "어떤 term 이든 가질 수 있는 최악 오차". 버킷별 8 은 `show_term_doc_count_error: true` 를 줘야 나온다. `test_terms_is_approximate_across_shards`.
- **오해**: cat 별 평균 순서는 e, d, c, b, a 다. **실제**: a(5,15,…,95 평균 50) 가 c(49.5) 보다 크다 → e, d, a, c, b. 데이터 산수 실수. `test_sub_aggregation_and_order_by_metric`.

## 스스로 답해볼 질문

- text 필드로 terms 집계하면 왜 오류인가? → doc_values 가 없다. `.keyword` (02장 `test_text_field_cannot_aggregate_without_fielddata`).
- terms 상위 10개가 틀릴 수 있는 이유는? → 샤드별 상위만 올리기 때문. `doc_count_error_upper_bound` 와 `shard_size` (`test_terms_is_approximate_across_shards`).
- 버킷이 수만 개면? → `composite` + `after_key` (`test_composite_pages_all_buckets`).

## 대응 테스트

- [tests/test_07_aggregations.py](../tests/test_07_aggregations.py)

## 참고

- 집계 개요: https://www.elastic.co/docs/explore-analyze/query-filter/aggregations
- terms 집계 (shard_size, doc_count_error_upper_bound): https://www.elastic.co/docs/reference/aggregations/search-aggregations-bucket-terms-aggregation
- cardinality (HyperLogLog++, precision_threshold): https://www.elastic.co/docs/reference/aggregations/search-aggregations-metrics-cardinality-aggregation
- percentiles (TDigest): https://www.elastic.co/docs/reference/aggregations/search-aggregations-metrics-percentile-aggregation
- date_histogram: https://www.elastic.co/docs/reference/aggregations/search-aggregations-bucket-datehistogram-aggregation
- composite: https://www.elastic.co/docs/reference/aggregations/search-aggregations-bucket-composite-aggregation
- pipeline 집계 (buckets_path, bucket_selector, bucket_sort): https://www.elastic.co/docs/reference/aggregations/pipeline
