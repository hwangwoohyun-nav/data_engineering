# 06. 페이지네이션, 정렬, 대량 읽기

**한 줄 요약**: `from/size` 는 샤드마다 `from+size` 개를 모아 코디네이터가 다시 정렬하므로 깊어질수록 비싸고 10000 에서 막힌다. 깊은 페이지는 **`search_after` + PIT(point in time)** 로 "마지막 정렬값 다음부터" 를 일관된 스냅샷 위에서 읽고, 전체 덤프는 `helpers.scan`(scroll) 으로 한다.

## 핵심 개념

- **`from`/`size`**: `from + size > index.max_result_window`(10000) 면 400 `Result window is too large`. 설정을 올릴 수는 있지만 비용 구조(샤드별 from+size 개 수집 → 병합 정렬)는 그대로다.
- **`hits.total`**: 기본은 10000 까지만 정확히 세고 그 뒤는 `{"value": 10000, "relation": "gte"}`. `track_total_hits=True` 면 정확(비용 증가), 정수면 그 상한. 정렬만 필요하고 총 개수가 필요 없으면 `track_total_hits=False`. `count` API 는 항상 정확하다.
- **정렬**: `sort=[{"n": "asc"}]` 를 주면 `_score` 는 `None`(계산 안 함). `_doc` 은 세그먼트 내부 순서라 가장 싸지만 **샤드 안에서만** 의미가 있다 (2 샤드면 `_doc: 0` 이 둘). `_id` 정렬은 `Fielddata access on the _id field is disallowed` 로 거부된다 → 자기 id 를 keyword 필드로 따로 두거나 `_shard_doc` 을 쓴다. 동점이 나는 키(그룹 등)만으로 정렬하면 페이지 경계가 불안정하므로 **둘째 정렬 키(tiebreaker)** 가 필요하다.
- **`search_after`**: 이전 페이지 마지막 hit 의 `sort` 값을 커서로 넘긴다. `from` 이 없으니 깊이에 상관없이 각 샤드가 `size` 개만 본다. 단, PIT 없이 쓰면 페이지 사이에 들어온 문서가 커서 앞쪽이면 영영 못 본다.
- **PIT**: `open_point_in_time(index, keep_alive)` → 그 시점의 세그먼트를 붙잡아 둔 id. 검색에 `pit={"id", "keep_alive"}` 를 주고 `index=` 는 생략한다. PIT 를 연 뒤 들어온 문서는 안 보이고, 응답의 `pit_id` 는 바뀔 수 있어 매번 갱신한다. PIT 검색은 `_shard_doc` tiebreaker 를 **자동으로** 정렬에 붙인다 (`sort` 값이 2개가 된다). 다 쓰면 `close_point_in_time`. 닫힌 PIT 로 검색하면 오류.
- **scroll**: `search(scroll="1m")` → `_scroll_id` → `scroll()` 반복. 역시 스냅샷이지만 서버에 검색 컨텍스트를 유지하므로 "사용자 페이지네이션" 에는 쓰지 말고 전체 덤프/reindex 류에만. 끝나면 `clear_scroll`. `helpers.scan` 은 scroll 의 래퍼(기본 `_doc` 정렬, 자동 clear). `nodes.stats` 의 `scroll_current` 로 열린 컨텍스트 수를 본다.
- 싼 응답 모양: `size=0`(집계/총계만), `source=False`, `fields` 로 필요한 것만.

## 실습 순서

1. 12,000 문서(2 샤드)에서 `from=9990` 은 되고 `from=10000` 은 400, `max_result_window` 조정.
2. `hits.total` 의 10000 상한과 `track_total_hits`.
3. `_id` 정렬 오류, `_doc` 정렬, 그룹 + n 이중 정렬과 `sort` 값.
4. PIT 열고 → 새 문서 삽입 → `search_after` 로 12 페이지 순회: 12,000 개 정확히 한 번씩, 새 문서 안 보임 → 닫기.
5. PIT 없는 `search_after` 에서 끼어든 문서가 빠지는 것.
6. scroll 수동 순회와 `helpers.scan`, 끝난 뒤 `scroll_current == 0`.

## 헷갈렸던 점 / 함정

- `search_after` 의 커서는 "마지막 문서의 정렬값" 이지 문서 id 가 아니다. 정렬키가 유일하지 않으면 같은 값의 문서를 건너뛰거나 겹친다 → tiebreaker 또는 PIT.
- `es.search(from_=...)`: 파이썬 예약어라 클라이언트 파라미터 이름이 `from_` 이다.
- PIT 도 scroll 처럼 세그먼트를 붙잡아 머지된 옛 세그먼트가 지워지지 않게 한다. `keep_alive` 는 짧게, 끝나면 닫는다.
- scroll 은 `_doc` 정렬이 가장 빠르지만 그 순서는 재현되지 않는다(머지 후 바뀜).

## 오해 → 실제

- **오해**: `sort: ["_doc"]` 의 처음 세 값은 `[0], [1], [2]` 다.
  **실제**: `[0], [0], [1]` 이다. `_doc` 은 샤드(세그먼트) 안의 번호라 샤드가 둘이면 0 이 둘 나온다. 샤드 간 순서는 정의되지 않는다. `test_sort_on_id_is_disallowed_use_doc_or_tiebreaker`.

## 스스로 답해볼 질문

- 10001번째 결과를 어떻게 가져오나? → `search_after` + PIT (`test_search_after_with_pit_walks_all_docs_once`). `max_result_window` 를 올리는 건 비용만 숨긴다.
- 총 개수가 10000 으로 나오는 이유는? → `track_total_hits` 기본 상한 (`test_track_total_hits_caps_at_10000`).
- 전체 인덱스를 다른 시스템으로 덤프하려면? → `helpers.scan` (`test_scroll_and_helpers_scan`).

## 대응 테스트

- [tests/test_06_pagination.py](../tests/test_06_pagination.py)

## 참고

- 검색 결과 페이지네이션 (from/size, search_after, scroll 비권장): https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results
- Point in time API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-open-point-in-time
- 정렬 (`_doc`, `_shard_doc`, missing, mode): https://www.elastic.co/docs/reference/elasticsearch/rest-apis/sort-search-results
- `track_total_hits`: https://www.elastic.co/docs/reference/elasticsearch/rest-apis/search-your-data#track-total-hits
- `index.max_result_window`: https://www.elastic.co/docs/reference/elasticsearch/index-settings/index-modules
- helpers.scan: https://www.elastic.co/docs/reference/elasticsearch/clients/python/helpers#scan
