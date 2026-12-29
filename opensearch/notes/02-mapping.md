# 02. 매핑: 동적 매핑, text vs keyword, OpenSearch 고유 타입

**한 줄 요약**: 매핑은 첫 문서에서 추정되고(문자열 → `text` + `.keyword`, 날짜 감지 on, 숫자 문자열 감지 off) 한번 정한 타입은 못 바꾼다(새 인덱스 + reindex). ES 와 같은 뼈대 위에 OpenSearch 는 로그용 `match_only_text`(상수 점수), 매핑 폭발을 막는 `flat_object`(JSON 통째로, 값은 전부 문자열), 색인 없이 검색 때 계산하는 derived field 를 더했다.

## 핵심 개념

- **동적 매핑 추정**: 문자열 → `text` + `fields.keyword(ignore_above 256)`, `"2026-01-01"`/ISO → `date`(`date_detection` 기본 on), 정수 → `long`, 실수 → `float`, bool → `boolean`, 배열 → 원소 타입(배열 타입은 없다), 객체 → `properties`. IP 문자열과 `"42"` 는 그냥 text 다 (`numeric_detection` 기본 off, `ip` 는 명시 매핑). `match` 는 분석을 거쳐 `HELLO` 도 맞지만 `term` on `.keyword` 는 대소문자까지 정확해야 한다.
- **타입 불변**: `put_mapping` 으로 `keyword → text` 는 `illegal_argument_exception: mapper [a] cannot be changed`. 새 필드 추가와 `ignore_above` 같은 일부 파라미터 변경만 된다. 정해진 타입에 안 맞는 값은 그 문서만 `mapper_parsing_exception` 으로 거부된다(bulk 라면 그 항목만 실패, 09장). 타입을 바꾸려면 새 인덱스 + reindex + alias (10장).
- **dynamic**: `true`(기본, 새 필드 추가) / `false`(저장은 하되 매핑·색인 안 함 → 검색 0건, `_source` 에는 있음) / `strict`(새 필드면 `strict_dynamic_mapping_exception`). 객체마다 따로 줄 수 있다 (루트 strict + 특정 하위 객체만 true).
- **index / doc_values / _source**: `index: false` 는 역색인을 안 만들지만 **keyword 는 doc values 만으로도 term 검색이 된다**(스캔이라 느림). `doc_values: false` 는 검색은 되고 집계/정렬이 안 된다(`fielddata is unsupported on fields of type [keyword]`). 둘 다 끄면 저장만(검색 시 `Cannot search on field ... both not indexed, and does not have doc_values`). `_source: enabled: false` 는 검색은 되지만 원문이 없어 update/reindex/highlight 가 안 된다.
- **`match_only_text`** (2.12+): text 에서 term frequency/positions/norms 를 뺀 타입. 모든 매치가 `_score 1.0`(상수), `match_phrase` 는 되지만 `_source` 재검사라 느리고, span/interval 쿼리는 불가, highlight 는 된다. 집계는 text 처럼 불가. 로그 메시지처럼 "포함 여부" 만 중요하고 순위가 필요 없을 때 저장 공간을 크게 줄인다.
- **`flat_object`** (2.7+): 하위 키를 매핑에 올리지 않고 JSON 전체를 한 필드로 저장한다 (`get_field_mapping("meta.n")` 이 비어 있다). 점 경로(`meta.labels.env`) 로 `term/terms/prefix/range/match/exists/wildcard` 가 되고, 루트(`meta`) 로 찾으면 어떤 키든 값이 맞으면 된다. **값은 전부 keyword 처럼 문자열**이라 분석 없음(대소문자 구분), 숫자 range 도 사전순(`"9" >= "10"`). 정렬/집계/스크립트는 지원 안 함(정렬 요청은 `illegal_argument_exception`). 집계·정렬이 필요한 값은 바깥에 별도 필드로 뺀다. 키가 가변적인 라벨/메타데이터용.
- **derived field** (2.15+): 매핑의 `derived` 섹션이나 검색 요청의 `derived` 에 `type + script(emit)` 로 정의. 색인/저장하지 않고 쿼리마다 계산하므로 느리지만, 나중에 생각난 필드를 reindex 없이 쓸 수 있다. `term/range/match/bool` 과 `fields` 로 꺼내기, terms 집계가 된다. `_source` 와 `properties` 에는 없다. `prefilter_field` 로 먼저 역색인 필터를 걸어 범위를 줄일 수 있다. `search.allow_expensive_queries` 가 true 여야 한다.

## 헷갈렸던 점 / 함정

- `match_only_text` 로 바꾸려면 역시 새 인덱스 + reindex. 기존 text 필드를 put_mapping 으로 못 바꾼다.
- `flat_object` 의 range 는 숫자처럼 보여도 문자열 비교다. `{"gte": 10}` 이 `9` 도 포함한다. 자릿수 고정(zero padding) 이 아니면 믿을 수 없다.
- derived field 의 `sort` 는 오류 없이 무시된다 (정렬 미지원이지만 400 도 안 난다). 결과 순서가 바뀌지 않으니 알아채기 어렵다.

## 오해 → 실제

- **오해**: `index: false` 인 keyword 로 `term` 검색하면 "is not searchable" 오류가 날 것이다.
  **실제**: doc values 로 검색되어 1건이 나온다(느린 경로). 역색인과 doc values 를 둘 다 꺼야 `Cannot search on field ... both not indexed, and does not have doc_values enabled` 가 난다. `test_index_false_doc_values_false_source_false`.
- **오해**: `flat_object` 의 숫자 range(`gte: 10`) 는 숫자 비교라 `10` 만 맞을 것이다.
  **실제**: 사전순이라 `"9"` 도 맞아 2건. `test_flat_object_stores_json_as_one_field`.
- **오해**: derived field 로 `sort` 하면 정렬되거나 400 이 날 것이다.
  **실제**: 조용히 무시되어 원래 순서 그대로. `test_derived_fields_computed_at_search_time`.

## 스스로 답해볼 질문

- `"2026-01-01"` 문자열은 무슨 타입이 되나? → `date` (`test_dynamic_mapping_guesses`). `"42"` 는 text (`numeric_detection` 을 켜면 long, `test_dynamic_strict_false_and_detection`).
- 로그 메시지에 text 대신 뭘 쓰나? → `match_only_text`: 점수가 필요 없으면 공간/속도 이득 (`test_match_only_text_constant_score`).
- 키가 매번 다른 메타데이터는? → `flat_object` 로 매핑 폭발을 막되 집계할 값은 밖으로 (`test_flat_object_stores_json_as_one_field`).

## 대응 테스트

- [tests/test_02_mapping.py](../tests/test_02_mapping.py)

## 참고

- 동적 매핑/매핑 개요: https://docs.opensearch.org/latest/mappings/
- 지원 필드 타입: https://docs.opensearch.org/latest/mappings/supported-field-types/
- match_only_text: https://docs.opensearch.org/latest/mappings/supported-field-types/match-only-text/
- flat_object: https://docs.opensearch.org/latest/mappings/supported-field-types/flat-object/
- derived field: https://docs.opensearch.org/latest/mappings/supported-field-types/derived/
- 매핑 파라미터(index, doc_values, dynamic, ignore_above): https://docs.opensearch.org/latest/mappings/mapping-parameters/
