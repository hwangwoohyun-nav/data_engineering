# 04. 검색 DSL: match, term, bool, 쿼리 vs 필터

**한 줄 요약**: 쿼리는 두 종류의 질문을 한다. **쿼리 컨텍스트**("얼마나 잘 맞나" → `_score`) 와 **필터 컨텍스트**("맞나 안 맞나" → 점수 0, 캐시 가능). `bool` 은 둘을 조합하는 틀이고, `must` 와 `filter` 는 결과 집합이 같아도 점수와 비용이 다르다.

## 핵심 개념

- **전문(full-text) 쿼리** 는 검색어를 분석한다. `match`: 토큰들의 OR(`operator: and` 로 전부 필요, `minimum_should_match` 로 "N개 이상/퍼센트"). `match_phrase`: 순서 + 인접(`slop` 으로 허용 간격; 자리 바꿈은 slop 2~3 가 든다). `match_phrase_prefix`: 마지막 토큰은 prefix.
- **term-level 쿼리** 는 분석하지 않고 정확한 값을 본다. `term`/`terms`/`range`/`prefix`/`wildcard`/`exists`/`ids`. keyword·숫자·날짜 필드용. 숫자 필드에 `match` 를 하면 그냥 term 과 같다. `range` 의 날짜는 `2026-02` 처럼 생략하면 그 단위 전체로 반올림되고 `||+1M` 날짜 수식이 된다.
- **`exists`**: `null`, `[]`, 필드 없음을 전부 "없음" 으로 본다. `must_not: exists` 가 "비어 있는 문서".
- **`bool`**:
  - `must`: 맞아야 하고 점수에 기여.
  - `filter`: 맞아야 하지만 점수 0. 결과 캐시 대상. `_score` 는 `must` 에서만 나온다 (`filter` 를 더해도 같은 문서의 점수는 변하지 않는다).
  - `should`: `must`/`filter` 가 **있으면 선택(가산점)** 이라 결과를 거르지 않는다. `should` 만 있으면 최소 하나는 맞아야 한다. 필터와 함께 조건으로 쓰려면 `minimum_should_match: 1` 을 명시.
  - `must_not`: 필터 컨텍스트(점수 없음).
- **`constant_score`**: 필터를 쿼리 컨텍스트에 끼울 때 고정 점수(`boost`)를 준다.
- **응답 다듬기**: `source=["title", "pr*"]` / `source=False` 로 `_source` 를 줄이고, `fields=[...]` 는 매핑 기준으로 해석된 값(항상 배열, 날짜 `format` 지정 가능)을 준다.
- **`query_string`** 은 Lucene 문법(`title:(quick AND fox) OR price:>40`, `-`, `~`)을 그대로 받으며 문법 오류는 400. 사용자 입력에는 **`simple_query_string`** 을 쓴다: 깨진 문법을 조용히 무시한다. 단, `-quick` 은 기본 `default_operator: or` 아래서 "OR NOT" 이 되어 오히려 결과가 늘어난다. `validate_query(explain=True)` 로 실제 Lucene 쿼리를 확인할 수 있다.
- 여러 인덱스는 `index="a,b"` 또는 와일드카드. 와일드카드가 아무것도 안 맞으면 빈 결과(오류 아님). `count` API 는 점수 계산 없이 개수만.

## 실습 순서

1. 4개 문서(text/keyword/integer/date) 인덱스에 `match` 의 operator/minimum_should_match, `match_phrase` 의 slop.
2. term-level 쿼리들, `exists` 와 null/빈 배열.
3. `bool` 에서 `filter` 만 → `_score` 0, `must` + `filter` → 점수는 must 와 동일, `should` 가 filter 와 있을 때 무시되는 것.
4. `_source` 필터링과 `fields`.
5. `query_string` 의 400 과 `simple_query_string` 의 조용한 무시, `-` 의 의미.

## 헷갈렸던 점 / 함정

- `minimum_should_match: "2<75%"` 는 "절(토큰)이 2개를 넘으면 75%" 이고 퍼센트는 **내림** 이다 (3 토큰의 75% = 2.25 → 2).
- `range` 의 `gt` 와 날짜: 날짜 값은 그 날 00:00:00 이므로 `gt: 2026-02-01` 은 2026-02-01 00:00:00 에 만든 문서를 뺀다. 날짜 범위는 `gte`/`lte` + 반올림(`2026-02`) 을 쓰는 편이 직관적이다.
- `should` 를 "선택 조건" 으로 생각하면 `filter` 와 섞었을 때 걸러지지 않아 놀란다. `minimum_should_match: 1`.
- 필터 캐시는 자동이지만 조건이 있다(세그먼트 크기, 반복 횟수). "filter 는 빠르다" 는 캐시보다 "점수 계산을 건너뛴다" 가 먼저다.

## 오해 → 실제

- **오해**: `match_phrase "fox quick"` 는 "quick brown fox" 에 slop 2 로 맞는다 (자리 바꿈 = 2).
  **실제**: 사이에 단어가 하나 끼어 있어 slop 3 이 필요하다. slop 2 에서는 "fox in a quick box"(순서대로, 간격 2) 가 맞는다. 자리 바꿈 비용은 "인접한 두 단어" 일 때만 2 다. `test_match_phrase_and_slop`.
- **오해**: `simple_query_string "fox -quick"` 는 "fox 가 있고 quick 이 없는" 문서다 (`query_string` 과 같음).
  **실제**: `title:fox (-title:quick *:*)` 로 파싱돼 기본 OR 아래서 fox OR NOT quick → 4건 전부. `default_operator: and` 여야 의도대로 0건. `query_string` 의 `-` 는 prohibited 절이라 다르다. `test_query_string_vs_simple_query_string`.
- **오해**: `range gt 2026-01-01||+1M` 는 2월 1일 문서를 포함한다. **실제**: 00:00:00 정각이라 빠진다. `test_term_level_queries`.

## 스스로 답해볼 질문

- `filter` 와 `must` 의 결과 집합은 같은데 뭐가 다른가? → 점수(0 vs BM25)와 캐시. 순위가 필요 없는 조건은 filter 로 (`test_bool_filter_has_no_score_and_should_is_optional_with_filter`).
- 사용자 검색창 입력을 어느 쿼리로 받나? → `simple_query_string` + `default_operator: and` (`test_query_string_vs_simple_query_string`).

## 대응 테스트

- [tests/test_04_query_dsl.py](../tests/test_04_query_dsl.py)

## 참고

- 쿼리 vs 필터 컨텍스트: https://www.elastic.co/docs/explore-analyze/query-filter/languages/querydsl#query-filter-context
- bool 쿼리 (should 의 minimum_should_match 기본값): https://www.elastic.co/docs/reference/query-languages/query-dsl/query-dsl-bool-query
- match 쿼리 (operator, minimum_should_match): https://www.elastic.co/docs/reference/query-languages/query-dsl/query-dsl-match-query
- minimum_should_match 문법 (`2<75%`): https://www.elastic.co/docs/reference/query-languages/query-dsl/query-dsl-minimum-should-match
- match_phrase 와 slop: https://www.elastic.co/docs/reference/query-languages/query-dsl/query-dsl-match-query-phrase
- range 와 날짜 수식: https://www.elastic.co/docs/reference/query-languages/query-dsl/query-dsl-range-query
- simple_query_string (`-` 와 default_operator): https://www.elastic.co/docs/reference/query-languages/query-dsl/query-dsl-simple-query-string-query
- 검색 응답의 fields 옵션: https://www.elastic.co/docs/reference/elasticsearch/rest-apis/retrieve-selected-fields
