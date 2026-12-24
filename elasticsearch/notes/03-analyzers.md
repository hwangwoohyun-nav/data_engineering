# 03. 분석기와 역색인

**한 줄 요약**: text 필드는 색인 때 **analyzer = char_filter → tokenizer → token filter** 를 거쳐 토큰(term)이 되고, 역색인은 "term → 문서 목록(+position)" 이다. `match` 는 검색어에도 같은 분석을 적용하고 `term` 은 적용하지 않으므로, "무엇이 역색인에 들어갔는가" 를 `_analyze` 로 확인하는 것이 검색이 안 맞을 때의 첫 번째 디버깅이다.

## 핵심 개념

- **`_analyze` API**: `analyzer=`, 또는 `tokenizer=` + `filter=[...]` 조합, 또는 `index=` + `field=` 로 그 필드의 분석기를 그대로 돌려 본다. `explain=True` 면 단계별 토큰과 품사(leftPOS 등) 가 나온다. 토큰마다 `position`, `start_offset/end_offset` 이 있다.
- **내장 분석기**: `standard`(UAX#29 단어 분리 + 소문자. `fox's` 는 한 토큰, 구두점 제거) / `english`(불용어 제거, 소유격 제거, 어간 추출: jumps→jump) / `whitespace`(공백만, 대소문자 유지) / `keyword`(통째 하나).
- **커스텀 분석기**: `settings.analysis` 에 `filter`/`tokenizer`/`analyzer` 를 정의하고 매핑에서 `analyzer: 이름`. `synonym` 필터는 색인 때 같은 position 에 동의어 토큰을 추가하므로 역색인에 `rapid` 가 실제로 생긴다 (`term: rapid` 로 맞는다). 동의어 사전을 바꾸면 이미 색인된 문서는 안 바뀐다 → 검색 분석기 쪽에 두는 편이 유연하다.
- **nori (한국어)**: `nori_tokenizer` 가 형태소 단위로 나누고 품사를 달며, `nori` 분석기는 조사/어미 등을 `nori_part_of_speech` 로 버린다. "동해물과 백두산이 마르고 닳도록" → `[동해, 물, 백두, 산, 마르, 닳]`. 용언은 어간("마르")으로 들어가 "마르다" 검색이 맞는다. **`decompound_mode`** 기본 `discard` 는 복합어 "백두산" 을 버리고 "백두"+"산" 만 남긴다. `none` 은 복합어만, `mixed` 는 둘 다(복합어 토큰은 `positionLength: 2`). standard 분석기는 공백 단위라 "백두산이" 한 토큰이 되어 "백두산" 검색이 0건이다.
- **색인 분석기 vs 검색 분석기**: 기본은 같은 분석기. 자동완성(edge_ngram)은 색인 때만 쪼개고 검색은 `search_analyzer: standard` 로 둬야 한다. 같은 분석기를 쓰면 검색어 "elx" 도 e/el/elx 로 쪼개져 e, el 이 맞아 오탐이 난다 (`match` 기본 `operator: or`).
- **normalizer**: keyword 필드용 "토크나이저 없는 분석기"(lowercase, asciifolding 등). `term` 쿼리와 집계 키도 정규화된 값을 쓴다 → `Café-01` 이 `cafe-01` 로 색인되고 검색된다.
- **`_termvectors`**: 한 문서의 역색인 항목을 보여 준다 (`term_freq`, `position`, `doc_freq`). `term_vector: with_positions_offsets` 매핑이 없어도 즉석 계산되지만 느리다.
- **분석 설정은 non-dynamic**: 열린 인덱스에 `analysis` 를 넣으면 400 `Can't update non dynamic setting(s)`. `close` → `put_settings` → `open` 으로 분석기를 추가할 수는 있지만, 이미 색인된 문서는 다시 분석되지 않으므로 필드 분석기를 바꾸려면 reindex (10장).

## 실습 순서

1. `_analyze` 로 standard/english/whitespace/keyword 비교, `explain=True` 로 단계 보기.
2. tokenizer + filter 를 직접 조합 (lowercase, asciifolding, stop).
3. synonym 필터 커스텀 분석기 → 역색인에 동의어가 들어가는지 `term` 으로 확인.
4. nori: standard 와 비교, POS 필터, `decompound_mode` 세 가지.
5. edge_ngram 자동완성: `search_analyzer` 유무에 따른 "elx" 오탐.
6. normalizer, `_termvectors`, 열린 인덱스의 analysis 변경 실패.

## 헷갈렸던 점 / 함정

- `term` 이 text 필드에서 0건이면 대개 대소문자/어간 문제다. `_analyze` 로 역색인 토큰을 보고 `match` 를 쓰거나 `.keyword` 를 쓴다.
- nori 기본(`discard`)에서는 "산" 한 글자로도 "백두산" 문서가 맞는다. 복합어 정확도를 원하면 `mixed` + 검색 쪽도 같은 설정.
- `english` 같은 언어 분석기는 "fox's" → "fox", "jumps" → "jump" 로 바꿔 넣으므로 `term` 으로 원문 단어를 찾으면 없다.
- synonym 사전은 `synonyms_path` 나 synonyms API 로 관리하고, 검색 분석기에 두면 재색인 없이 갱신이 반영된다.

## 오해 → 실제

- **오해**: nori 는 "백두산이" 를 `백두산(NNP)` + `이(JKS)` 로 나눈다.
  **실제**: 기본 `decompound_mode: discard` 라 `백두(NNG)` + `산(NNG)` + `이(JKS)` 로 복합어가 분해되고 원래 복합어 토큰은 버려진다. `none` 이어야 `백두산(NNP)` 이 나오고 `mixed` 는 둘 다 낸다. 검색어도 같은 분석을 거치므로 `match: 백두산` 은 여전히 맞는다. `test_nori_korean`.

## 스스로 답해볼 질문

- `term: "Elasticsearch"` 가 text 필드에서 왜 0건인가? → 역색인에는 소문자 `elasticsearch` 만 있고 `term` 은 검색어를 분석하지 않는다 (`test_custom_analyzer_with_synonyms` 의 `term: Quick`).
- 자동완성 필드에서 오탐이 나는 이유는? → 검색어까지 edge_ngram 으로 쪼개져 짧은 조각이 맞는다. `search_analyzer` 분리 (`test_index_vs_search_analyzer_edge_ngram`).

## 대응 테스트

- [tests/test_03_analyzers.py](../tests/test_03_analyzers.py)

## 참고

- 텍스트 분석 개요 (anatomy of an analyzer): https://www.elastic.co/docs/manage-data/data-store/text-analysis
- Analyze API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-analyze
- 내장 분석기 목록: https://www.elastic.co/docs/reference/text-analysis/analyzer-reference
- nori 플러그인 (`decompound_mode`, POS 필터): https://www.elastic.co/docs/reference/elasticsearch/plugins/analysis-nori
- `search_analyzer`: https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/search-analyzer
- normalizer: https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/normalizer
- Term vectors API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-termvectors
