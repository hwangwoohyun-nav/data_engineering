# 04. 검색 DSL: match, term, bool, 쿼리 vs 필터

**한 줄 요약**: 쿼리 DSL 은 ES 7.10 과 같다. 전문 검색(`match`/`match_phrase`, 검색어 분석) 과 term 수준(`term`/`terms`/`range`/`exists`, 분석 없음) 을 `bool` 로 조합하며, `must`/`should` 는 점수를 내고 `filter`/`must_not` 은 맞다/아니다만 판단해 `_score 0` 에 캐시 가능하다. 결과 집합이 같아도 어느 절에 넣느냐가 점수·비용을 바꾼다.

## 핵심 개념

- **match**: 검색어를 필드 분석기로 잘라 토큰들을 OR(기본) 로 찾는다. `operator: and`, `minimum_should_match: "2"`/`"75%"`(2.25 → 내림 2), `fuzziness: AUTO`(편집 거리로 오타 허용).
- **match_phrase**: 토큰 순서와 인접(position) 까지 본다. `slop` 은 허용 이동 횟수. 인접 두 단어의 순서를 바꾸면 slop 2 지만, 사이에 단어가 있으면 그만큼 더 든다 (`quick brown fox` 에 `fox quick` 은 3).
- **term 수준**: `term`(정확 토큰 1개), `terms`(IN), `range`(gte/lt, 날짜는 `now` 와 날짜 연산), `exists`(값이 있는 문서; `[]`/`null` 은 없음), `prefix`/`wildcard`(keyword 에, 느림), `ids`.
- **bool**: `must`(AND, 점수) / `should`(OR, 점수) / `must_not`(NOT, 필터 컨텍스트) / `filter`(AND, 필터 컨텍스트). **should 만 있으면 최소 하나는 맞아야 하지만 must/filter 와 같이 있으면 선택(점수 가산) 이 된다** → 강제하려면 `minimum_should_match: 1`. 같은 필터 집합이면 should 가 맞는 문서가 위로 오고 안 맞는 문서는 `_score 0`.
- **쿼리 컨텍스트 vs 필터 컨텍스트**: `filter` 만 있으면 `max_score 0`, 모든 `_score 0`. 결과 집합은 `must` 와 같다. 필터는 점수 계산을 건너뛰고 비트셋으로 캐시되므로 "맞다/아니다" 조건(상태, 범위, 날짜) 은 filter 에 둔다. 고정 점수가 필요하면 `constant_score(filter, boost)`.
- **응답 줄이기**: `_source: ["title", "pri*"]`/`{"excludes": [...]}`, `_source: false` + `fields: [...]`(매핑 형식으로 변환된 값, 항상 배열: 날짜는 ISO 문자열), `size: 0`(집계만).
- **query_string**: Lucene 문법(`AND/OR`, `field:value`, `price:>50`, `"phrase"`, 와일드카드). 강력하지만 문법 오류면 400 이라 사용자 입력에 직접 쓰면 안 된다. **simple_query_string**: `+ | - " * ( )` 만 지원하고 잘못된 부분은 무시한다. `AND` 는 연산자가 아니라 단어다.
- **search template**: mustache 스크립트(`put_script(lang=mustache)`) 를 저장하고 `search_template(id, params)` 로 호출. `{{^x}}default{{/x}}` 로 기본값, `render_search_template` 로 결과 DSL 미리 보기. 인라인 `source` 도 된다. 앱이 DSL 문자열을 조립하지 않게 하는 용도.
- 여러 인덱스: `"a,b"`, 와일드카드 `learn-dsl*`. 와일드카드는 아무것도 안 맞아도 빈 결과(이름을 직접 주면 404).

## 헷갈렸던 점 / 함정

- `should` 와 `filter` 를 같이 쓰면 should 가 하나도 안 맞아도 문서가 나온다. "OR 조건 중 하나는 필수" 라면 `minimum_should_match` 를 꼭 쓴다.
- `simple_query_string` 의 `AND` 는 소문자 토큰 `and` 로 검색된다. 기본 연산자가 and 면 "and" 라는 단어가 있는 문서만 맞는다.
- `fields` 로 꺼낸 날짜는 `_source` 의 원문(`2026-01-01`) 이 아니라 매핑 형식(`2026-01-01T00:00:00.000Z`) 이다.

## 오해 → 실제

- **오해**: `match_phrase` 에서 두 단어 순서를 바꾸면 slop 2 면 된다.
  **실제**: 사이에 다른 단어가 있으면 그 수만큼 더 필요하다 (`fox quick` 은 slop 3). `test_match_phrase_and_slop`.
- **오해**: `simple_query_string("fox AND (")` 은 `(` 만 무시하고 `fox` 로 검색될 것이다.
  **실제**: `AND` 도 단어라 `fox` 와 `and` 둘 다 있는 문서만 (default_operator and). `test_query_string_vs_simple_query_string`.

## 스스로 답해볼 질문

- `filter` 와 `must` 의 결과 집합은 같은데 뭐가 다른가? → 점수(0 vs BM25) 와 캐시 (`test_filter_context_has_no_score`).
- 사용자 검색창 입력을 바로 쿼리로 쓰려면? → `simple_query_string` (문법 오류 없음) 또는 search template 으로 DSL 을 고정 (`test_search_template`).

## 대응 테스트

- [tests/test_04_query_dsl.py](../tests/test_04_query_dsl.py)

## 참고

- Query DSL 개요: https://docs.opensearch.org/latest/query-dsl/
- 전문 검색 쿼리(match/match_phrase): https://docs.opensearch.org/latest/query-dsl/full-text/index/
- term 수준 쿼리: https://docs.opensearch.org/latest/query-dsl/term/index/
- bool 쿼리와 쿼리/필터 컨텍스트: https://docs.opensearch.org/latest/query-dsl/compound/bool/ , https://docs.opensearch.org/latest/query-dsl/query-filter-context/
- query_string / simple_query_string: https://docs.opensearch.org/latest/query-dsl/full-text/query-string/ , https://docs.opensearch.org/latest/query-dsl/full-text/simple-query-string/
- Search templates: https://docs.opensearch.org/latest/search-plugins/search-template/
