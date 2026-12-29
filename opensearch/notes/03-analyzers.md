# 03. 분석기와 역색인

**한 줄 요약**: text 필드는 분석기(char_filter → tokenizer → token filter) 를 거친 **토큰**으로 역색인되고, `match` 는 검색어도 같은(또는 `search_analyzer`) 분석기를 거치지만 `term` 은 안 거친다. 한국어는 `analysis-nori` 가 형태소(조사/어미 분리, 복합어 분해, 사용자 사전) 로 잘라 준다. `_analyze` 와 `_termvectors` 로 "무엇이 색인되는지" 를 눈으로 확인한다.

## 핵심 개념

- **내장 분석기**: `standard`(유니코드 단어 경계 + 소문자, 불용어 제거 없음: `fox's`, `3.10` 유지) / `simple`(글자 아닌 곳마다 자름, 숫자 버림) / `whitespace`(공백만, 대소문자 유지) / `keyword`(통째로 하나) / 언어별(`english`: 불용어 + Porter 어간 → `quickli` 처럼 사전형이 아닐 수 있음). `_analyze` 의 `explain: true` 는 커스텀 조합이면 단계별(tokenizer/tokenfilters) 토큰을, 내장 분석기면 `analyzer` 한 덩어리로 보여 준다.
- **커스텀 분석기**: 인덱스 `settings.analysis` 에 `char_filter`/`tokenizer`/`filter`/`analyzer` 를 이름 붙여 정의하고 매핑의 `analyzer` 로 가리킨다. `_analyze` 에 인라인(`tokenizer=..., filter=[...]`) 으로 먼저 실험하고, `index=`/`field=` 로 실제 필드의 분석기를 돌려 볼 수 있다. `synonym` 필터는 같은 position 에 토큰을 추가하므로(`os, opensearch`) 색인/검색 어느 쪽에 둬도 서로 맞는다. `edge_ngram` 은 접두어 토큰을 만든다.
- **nori**: `nori_tokenizer` 는 mecab-ko-dic 사전으로 형태소 단위로 자른다 (`아버지가 방에 들어가신다` → `아버지/가/방/에/들어가/시/ㄴ다`, 품사 `leftPOS`). `nori` 분석기 = tokenizer + `nori_part_of_speech`(조사·어미 등 제거) + `nori_readingform`(한자 → 독음) + lowercase. 어간이 같으면 활용형이 달라도 맞는다 (`들어가다` 로 `들어가신다` 검색).
  - `decompound_mode`: `discard`(기본, 복합어 `특별시` → `특별/시`), `none`(`서울/특별시`), `mixed`(원형 `특별시`(positionLength 2) + `특별/시` 둘 다 → 어느 쪽으로 검색해도 맞음, 색인 크기 증가).
  - `user_dictionary_rules`/`user_dictionary` 로 고유명사·신조어를 한 토큰으로 (`데이터엔지니어링`).
- **term vs match**: 역색인에는 분석된 토큰(`opensearch`) 만 있다. `term: "OpenSearch"` 는 분석 없이 비교하니 0건, `match` 는 검색어도 분석하므로 1건. keyword 필드는 원문 그대로 토큰 하나라 `term` 은 전체 정확 일치, `match` 도 분석 없이 전체 일치다.
- **색인 분석기 vs 검색 분석기**: 자동완성은 색인 때 `edge_ngram` 으로 접두어를 다 만들고 검색 때는 `search_analyzer` 로 검색어를 자르지 않는다. 둘을 같게 하면 검색어 `opens` 도 `op/ope/open/opens` 로 쪼개져 `openai` 까지 맞는다.
- **normalizer**: keyword 는 분석기를 못 쓰지만 토큰을 안 쪼개는 필터 체인(`lowercase`, `trim`, `asciifolding` …) 은 normalizer 로 건다. 검색어와 집계 키에도 적용되고 `_source` 는 원문 그대로다.
- **`_termvectors`**: 문서 하나의 필드가 어떤 토큰(`term_freq`, `position`, `start/end_offset`, `doc_freq`) 으로 색인됐는지 즉석 계산해 보여 준다. 역색인 항목을 들여다보는 가장 쉬운 방법.

## 헷갈렸던 점 / 함정

- `indices.analyze(index=name, body=...)`: `index` 는 body 가 아니라 키워드 인자다. body 에 넣으면 `unknown field [index]`.
- `explain: true` 의 응답 구조가 내장 분석기(`detail.analyzer`) 와 커스텀 조합(`detail.tokenizer` + `tokenfilters`) 에서 다르다.
- nori 의 `신다` 는 `시`(선어말 어미) + `ㄴ다`(연결 어미) 로 쪼개진다. 음절이 아니라 형태소 단위라 자모(`ㄴ`) 가 토큰에 나올 수 있다.
- `서울특별시` 는 사전에 한 단어가 아니라 `서울` + `특별시` 다. 기본(discard) 에선 `특별시` 도 `특별/시` 로 더 쪼개진다. 검색 품질이 애매하면 `mixed` 를 쓴다.

## 오해 → 실제

- **오해**: `decompound_mode: none` 이면 `서울특별시` 가 토큰 하나일 것이다.
  **실제**: `서울`/`특별시` 두 토큰. 사전에 `서울특별시` 가 없고 `특별시` 만 복합어다. `mixed` 는 `서울, 특별시(positionLength 2), 특별, 시`. `test_nori_korean`.
- **오해**: `_analyze` 의 `explain` 은 항상 tokenizer/tokenfilters 단계를 보여 줄 것이다.
  **실제**: 내장 분석기 이름을 주면 `analyzer` 한 항목뿐. `test_builtin_analyzers`.

## 스스로 답해볼 질문

- `term: "OpenSearch"` 가 text 필드에서 왜 0건인가? → 역색인엔 소문자 토큰만 있고 term 은 분석을 안 하므로 (`test_term_vs_match_on_text`).
- 자동완성에서 왜 검색 분석기를 따로 두나? → 검색어까지 edge_ngram 되면 접두어가 겹치는 다른 단어도 맞아서 (`test_index_vs_search_analyzer`).

## 대응 테스트

- [tests/test_03_analyzers.py](../tests/test_03_analyzers.py)

## 참고

- 분석기 개요/내장 분석기: https://docs.opensearch.org/latest/analyzers/
- 커스텀 분석기: https://docs.opensearch.org/latest/analyzers/custom-analyzer/
- 토크나이저/토큰 필터: https://docs.opensearch.org/latest/analyzers/tokenizers/index/ , https://docs.opensearch.org/latest/analyzers/token-filters/index/
- Analyze API: https://docs.opensearch.org/latest/api-reference/analyze-apis/
- nori 플러그인(한국어): https://docs.opensearch.org/latest/analyzers/language-analyzers/korean/
- normalizer: https://docs.opensearch.org/latest/analyzers/normalizers/
- Term vectors API: https://docs.opensearch.org/latest/api-reference/document-apis/term-vectors/
