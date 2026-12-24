# 02. 매핑: 동적 매핑과 text vs keyword

**한 줄 요약**: 매핑은 "필드마다 어떤 자료구조를 만들 것인가" 다. 문자열은 기본으로 **text(역색인, 분석됨) + `.keyword`(통째 term)** 두 벌이 만들어지고, 한번 정해진 필드 타입은 바꿀 수 없다(새 필드/멀티필드 추가만 가능). 검색은 역색인(`index`), 집계·정렬은 doc_values 가 담당한다.

## 핵심 개념

- **동적 매핑이 고르는 타입**: JSON 문자열 → `text` + `fields.keyword`(`ignore_above: 256`), 정수 → `long`, 실수 → `float`, bool → `boolean`, 날짜 모양 문자열 → `date`(`date_detection` 기본 on), 숫자 모양 문자열 `"123"` → `text`(`numeric_detection` 기본 off), 객체 → `properties` 재귀, 배열 → 원소 타입(배열은 타입이 아님), `null` 만 본 필드 → 매핑 안 생김.
- **text vs keyword**: text 는 분석기를 거쳐 토큰(소문자 등)으로 역색인된다 → `match: "hello"` 가 "Hello World" 에 맞는다. keyword 는 값 전체가 하나의 term → `term: "Hello World"` 만 맞고 부분/대소문자 변형은 안 맞는다. `term` 쿼리는 분석을 안 하므로 text 필드에 `term: "Hello"` 는 0건 (03장).
- **매핑은 불변**: `put_mapping` 으로 기존 필드의 `type` 을 바꾸면 400 `cannot be changed from type [text] to [keyword]`. 가능한 것: 새 필드 추가, 기존 필드에 멀티필드(`fields`) 추가, `ignore_above` 같은 일부 파라미터 변경. 타입을 바꾸려면 새 인덱스 + reindex (10장).
- **`dynamic`**: `true`(기본, 새 필드 자동 추가) / `strict`(새 필드 있으면 400 `strict_dynamic_mapping_exception`) / `false`(받아서 `_source` 에만 두고 색인·매핑 안 함, 검색하면 오류 없이 0건). 운영 인덱스는 `strict` 로 두고 명시 매핑을 쓰는 편이 안전하다.
- **`index` 와 `doc_values`**: `index: false` 는 역색인을 안 만든다. 하지만 keyword/숫자/날짜는 doc_values 가 있어 **느리지만 검색이 된다** (profile 에 `...DocValues...Query`). 둘 다 끄면 `Cannot search on field ... since it is not indexed nor has doc values`. `doc_values: false` 면 검색은 되지만 정렬/집계 불가.
- **text 필드는 집계/정렬 불가**: doc_values 가 없어서 `Text fields are not optimised for operations that require per-document field data`. `.keyword` 멀티필드를 쓴다 (`fielddata: true` 는 힙을 먹는 마지막 수단).
- **coerce / ignore_malformed**: `long` 필드에 `"42"` 는 coerce(기본 true)로 들어가고 `_source` 는 보낸 그대로 `"42"`. `"abc"` 는 400 `document_parsing_exception` 으로 **문서 전체가 거부**. `ignore_malformed: true` 면 그 필드만 버리고 문서는 들어가며 검색 hit 에 `_ignored: ["d2"]` 가 붙는다.
- **object vs nested**: 객체 배열은 기본(object)으로는 평탄화돼 `comments.user: [kim, lee]`, `comments.stars: [5, 1]` 로 섞인다 → "kim 이 1점" 같은 없는 조합이 매치된다. `nested` 타입은 객체마다 별도 Lucene 문서를 만들어 (세그먼트 `num_docs` = 1 + 2) `nested` 쿼리로 객체 안에서만 조건을 묶는다. nested 필드는 일반 쿼리로는 아예 안 보인다.
- **`_source`**: 원본 JSON 을 통째로 저장하는 필드. `excludes` 로 저장에서만 뺄 수 있고 색인은 그대로 된다 (검색은 되지만 결과엔 안 나옴, reindex/update 는 그 필드를 잃는다).

## 실습 순서

1. 다양한 타입의 문서 하나를 넣고 `get_mapping` 으로 추정 결과를 본다.
2. `match`/`term` 을 `title` 과 `title.keyword` 에 각각 던져 본다.
3. `put_mapping` 으로 타입 변경(실패)/필드 추가/멀티필드 추가.
4. `dynamic: strict|false` 인덱스에 모르는 필드 넣기.
5. `index: false`, `doc_values: false` 조합으로 검색/집계/정렬.
6. 객체 배열을 object 와 nested 로 각각 넣고 같은 bool 쿼리 결과 비교, `indices.segments` 의 문서 수.

## 헷갈렸던 점 / 함정

- `ignore_above: 256` 때문에 256자 넘는 문자열은 `.keyword` 에 색인되지 않는다 (text 쪽은 된다). 긴 문자열을 keyword 로 집계하면 조용히 빠진다.
- 동적 매핑은 **첫 문서** 가 정한다. 첫 문서의 `price` 가 `10` 이면 long 이 되고 이후 `10.5` 는 10 으로 잘려 색인된다 (`_source` 는 10.5). 운영에선 명시 매핑.
- `dynamic: false` 는 오류가 안 나서 데이터가 들어오는 것처럼 보이지만 검색이 안 된다. 조용한 실패.
- `nested` 는 객체 수만큼 Lucene 문서가 늘고 `index.mapping.nested_objects.limit`(10000) 이 있다. 갱신 때 문서 전체(모든 nested 포함)를 다시 색인한다.

## 오해 → 실제

- **오해**: keyword 에 `index: false` 를 주면 그 필드로는 검색이 안 된다(400).
  **실제**: doc_values 가 남아 있어 검색이 **된다** (역색인 대신 doc_values 를 훑는 `XSortedSetDocValuesRangeQuery`). `doc_values: false` 까지 주어야 `not indexed nor has doc values` 오류. `test_index_false_and_doc_values_false`.
- **오해**: `ignore_malformed` 로 버린 필드는 `get` 응답의 `_ignored` 에 보인다.
  **실제**: `_ignored` 는 검색 hit 메타데이터에만 붙고 `get` 응답에는 없다. `test_coerce_and_malformed`.

## 스스로 답해볼 질문

- `"2026-01-01"` 문자열은 무슨 타입이 되나? → `date` (date_detection). `"123"` 은 `text` (`test_dynamic_mapping_guesses_types`).
- 타입을 바꾸려면? → 못 바꾼다. 새 인덱스 + reindex, 또는 멀티필드 추가로 우회 (`test_field_type_cannot_change_but_fields_can_be_added`).
- 객체 배열에서 "kim 의 1점 댓글" 이 왜 매치되나? → 평탄화. nested 로 해결 (`test_object_array_is_flattened_nested_is_not`).

## 대응 테스트

- [tests/test_02_mapping.py](../tests/test_02_mapping.py)

## 참고

- 동적 매핑 (field type 추정, date/numeric detection): https://www.elastic.co/docs/manage-data/data-store/mapping/dynamic-field-mapping
- 매핑 갱신 제한 (Update mapping API): https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-put-mapping
- text 타입과 fielddata: https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/text
- keyword 타입 (`index`, `doc_values`, `ignore_above`): https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/keyword
- `ignore_malformed` / `_ignored`: https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/ignore-malformed
- nested 타입 (평탄화 문제): https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/nested
- `_source` 필드 (excludes): https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/mapping-source-field
