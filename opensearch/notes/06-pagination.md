# 06. 페이지네이션, 정렬, PIT, 대량 읽기

**한 줄 요약**: `from/size` 는 샤드마다 `from+size` 개를 모아 정렬하므로 `max_result_window`(10000) 까지만 허용된다. 깊은 페이지는 **PIT(point in time) + sort(유일 tiebreaker) + search_after** 로 가고, 전체 덤프는 scroll(`helpers.scan`) 을 쓴다. OpenSearch 의 PIT 는 ES 와 다른 전용 API(`_search/point_in_time`, `_cat/pit_segments`) 이고 암묵적 tiebreaker 를 붙이지 않는다.

## 핵심 개념

- **from/size**: `from + size <= index.max_result_window`(기본 10000). 초과하면 400 `Result window is too large`. 설정을 올릴 수는 있지만 coordinating 노드가 샤드 수 × (from+size) 개를 메모리에서 정렬하므로 비용이 선형으로 는다.
- **정렬**: `sort: [{"g": "asc"}, {"v": "desc"}]`. 정렬하면 `_score` 는 `null`(계산 안 함). 동점이 있는 키만으로 정렬하면 페이지 사이 순서가 보장되지 않으므로 유일 키를 tiebreaker 로 붙인다. `_doc` 은 색인 순서(가장 싸고 순위 의미 없음, 덤프용). `missing: _first/_last`, 없는 필드는 `unmapped_type` 을 주지 않으면 400.
- **PIT**: `create_pit(index, keep_alive)` → `pit_id`. 검색은 `index` 없이 body 의 `pit: {id, keep_alive}` 로 하고 응답에 `pit_id` 가 돌아온다. PIT 는 그 시점의 세그먼트를 잡아 둔다(`_cat/pit_segments/_all`) → **페이지 사이에 문서가 지워지거나 추가돼도 결과가 흔들리지 않는다**(지운 3 이 보이고 새 문서는 안 보임). `get_all_pits()`, `delete_pit(body={"pit_id": [...]})`, `delete_all_pits()`. 지운 PIT 로 검색하면 404. 세그먼트를 잡고 있으므로 머지된 옛 세그먼트가 디스크에 남는다 → `keep_alive` 짧게, 끝나면 삭제.
- **search_after**: 마지막 hit 의 `sort` 값을 다음 요청에 넘긴다. `sort` 가 없으면 400 `Sort must contain at least one field`. PIT 없이도 되지만 그땐 최신 상태를 본다(새 문서가 끼어든다). OpenSearch 는 ES 와 달리 PIT 에 `_shard_doc` tiebreaker 를 자동으로 넣지 않으므로 `sort` 값이 `[2]` 처럼 내가 준 키뿐이다 → 유일 키를 직접 넣는다.
- **scroll**: `search(scroll="1m")` → `_scroll_id` → `scroll()` 반복 → `clear_scroll`(샤드마다 컨텍스트 하나, `num_freed` 2). 서버가 커서 상태를 들고 있어 동시 사용자 페이지네이션엔 부적합하고 재색인/덤프용. `helpers.scan` 은 `_doc` 정렬 scroll 래퍼로 끝나면 clear 까지 한다.
- **track_total_hits**: 기본 10000 까지만 정확(`{"value": 10000, "relation": "gte"}`). `true` 면 정확히(`eq`), 숫자면 그 상한까지, `false` 면 `total` 자체가 없다(비용 절약). 수만 필요하면 `_count`.

## 헷갈렸던 점 / 함정

- `from` 은 파이썬 키워드라 `search(from_=...)` 는 되지만 body 에 `from_` 를 넣으면 400 `Unknown key [from_]`. body 에는 `"from"`.
- PIT 검색에 `index=` 를 같이 주면 안 된다 (PIT 가 인덱스를 안다).
- ES 의 `_pit`/`_shard_doc` 과 API 이름·동작이 다르다. opensearch-py 메서드 이름은 `create_pit/get_all_pits/delete_pit/delete_all_pits`.

## 오해 → 실제

- **오해**: `clear_scroll` 의 `num_freed` 는 scroll 하나당 1 일 것이다.
  **실제**: 샤드마다 검색 컨텍스트가 있어 2 샤드면 2. `test_scroll_is_legacy_cursor`.

## 스스로 답해볼 질문

- 10001번째 결과를 어떻게 가져오나? → `search_after`(+PIT) 또는 `max_result_window` 상향 (`test_search_after_with_pit`, `test_from_size_and_max_result_window`).
- PIT 가 살아 있는 동안 삭제된 문서는 보이나? → 보인다. 새로 들어온 문서는 안 보인다 (`test_search_after_with_pit`).

## 대응 테스트

- [tests/test_06_pagination.py](../tests/test_06_pagination.py)

## 참고

- 페이지네이션 개요(from/size, scroll, search_after, PIT): https://docs.opensearch.org/latest/search-plugins/searching-data/paginate/
- Point in Time: https://docs.opensearch.org/latest/search-plugins/searching-data/point-in-time/ , API: https://docs.opensearch.org/latest/search-plugins/searching-data/point-in-time-api/
- 정렬: https://docs.opensearch.org/latest/search-plugins/searching-data/sort/
- Scroll API: https://docs.opensearch.org/latest/api-reference/scroll/
- track_total_hits: https://docs.opensearch.org/latest/api-reference/search/#request-body
