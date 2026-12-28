# 12. 반정형: JSON, Array, Map, Nested, Variant/Dynamic

한 줄 요약: 새 `JSON` 타입은 문서를 통째로 저장하지 않고 **경로(path)마다 서브컬럼 파일** 을 만든다(`data.user%2Eid.Int64.bin`). 그래서 `data.user.id` 하나만 읽으면 그 파일만 읽어(3.4MB) `String` 에 `JSONExtract` 를 쓰는 것(40MB) 보다 10배 이상 싸다. 경로 수가 폭발하지 않게 `max_dynamic_paths` 를 넘는 경로는 **shared data**(버킷) 로 가고, 타입이 뻔한 경로는 힌트(`amount Int64`) 로 고정하고 쓸모없는 경로는 `SKIP` 한다.

## 핵심 개념

### JSON 타입의 저장 구조
- 각 경로의 서브컬럼 타입은 `Dynamic`(값에서 추론, 한 경로에 Int64 와 String 이 섞여도 된다: `distinctJSONPathsAndTypes`). 디스크엔 경로 × 타입마다 `.bin`(`data.amount.Int64.bin`, `data.amount.String.bin`), 구조 파일 `data.object_structure.bin`.
- 읽기: `data.user.id`(Dynamic), `data.amount.:Int64`(그 타입인 값만, 나머지 NULL), `data.amount::Int64`(변환). 없는 경로는 NULL. 출력 키는 정렬돼 나온다.
- 한 경로만 읽으면 그 파일만 읽는다. `String` 열은 `JSONExtract*` 든 `simpleJSON*` 든 열 전체를 읽는다.

### 경로 통제: 힌트 / SKIP / max_dynamic_paths
- `JSON(max_dynamic_paths = 2, amount Int64, SKIP pad, SKIP REGEXP '^rare')`.
- 힌트 경로는 고정 타입 파일 하나(`data.amount.bin`) 이고 안 맞는 값이 오면 INSERT 가 `Code: 117` 로 실패한다. `SKIP` 경로는 버려져 NULL.
- 전용 서브컬럼은 `max_dynamic_paths`(기본 1024) 개까지(`JSONDynamicPaths`). 넘는 경로는 shared data(`data.object_shared_data.N.paths/values`, 26.x 는 32 버킷 `map_with_buckets`) 에 (경로, 값) 쌍으로 들어간다(`JSONSharedDataPaths`). 읽기 비용: 힌트 < 전용 Dynamic < shared data 경로 < 열 전체. shared data 도 버킷 단위라 전체보단 훨씬 적게 읽는다.
- 파트마다 경로 집합이 다를 수 있고 머지 때 다시 정한다.

### 제약
- JSON/Dynamic/Variant 는 정렬 키/파티션 키에 못 쓴다(`Code: 549`) → `k String MATERIALIZED d.a::String` 같은 고정 타입 열로.
- 서브컬럼은 Dynamic 이라 `ARRAY JOIN data.tags` 는 `Code: 53`, `data.tags::Array(String)` 로 캐스팅. `ALTER UPDATE` 는 경로 하나가 아니라 열 전체 값을 바꾼다.

### String 위의 JSON 함수
- `JSONExtractUInt/String/Array(raw, 'user', 'id')`, `JSONExtract(raw, 'Tuple(event String, amount Int64)')`, `JSONHas`, `JSON_VALUE/JSON_QUERY`(JSONPath). simdjson 기반.
- `simpleJSON*` 은 빠른 대신 **콜론 뒤 공백이 있으면 못 읽고**(`json.dumps` 기본 포맷이 그렇다) 중첩을 무시하고 첫 번째 키를 찾는다.

### Array / Map / Nested
- 고차 함수 `arrayMap/arrayFilter/arraySum/arraySort/arrayZip/arrayExists/arrayFirst`, `ARRAY JOIN`(여러 배열은 나란히, 곱이 아님), `LEFT ARRAY JOIN` 은 빈 배열 행을 남긴다, `arrayJoin()` 함수, `groupArray/groupUniqArray/arrayFlatten`.
- `Map(String, String)`: `attrs['k']`(없으면 기본값), `mapKeys/mapContains`, 서브컬럼 `attrs.keys`/`attrs.values` 는 배열 두 개로 저장되므로 `has(attrs.keys, 'k2')` 가 `attrs['k2'] = 'v'` 보다 적게 읽는다.
- `Nested(sku String, qty UInt32)` 는 기본(`flatten_nested = 1`) 으로 `items.sku Array(String)`, `items.qty Array(UInt32)` 두 열로 펼쳐지고 길이가 다르면 `Code: 190`. `ARRAY JOIN items` 로 행으로. `flatten_nested = 0` 이면 타입이 `Nested(...)` 로 남는다.

### Variant / Dynamic
- `Variant(Int64, String, Array(Int64))` 는 열거된 타입 중 하나(`variantType`, `v.Int64` 서브컬럼). 맞는 변형이 없는 값(1.5) 은 String 으로 들어간다. 리터럴 `[1, 'a']` 는 파서가 공통 타입을 못 찾아 `Code: 386` 이지만 `array(1, 'a')`/`if(...)` 는 `use_variant_as_common_type = 1`(기본) 로 `Variant(String, UInt8)`.
- `Dynamic(max_types = N)` 은 타입을 미리 안 정한다. 타입마다 파일(`d.Int64.bin`, `d.UInt64.bin`), N 을 넘는 타입은 `d.SharedVariant.bin`(`isDynamicElementInSharedData`). JSON 의 경로 서브컬럼이 바로 이 Dynamic 이다. `d = 1` 비교(`Code: 43`)/`ORDER BY d`(`Code: 44`) 는 금지, `d.UInt64 = 4` 처럼 타입 서브컬럼으로.

## 헷갈렸던 점 / 함정
- JSON 열 전체를 `SELECT data` 로 꺼내면 모든 경로 파일을 읽는다. 대시보드/집계는 경로 서브컬럼만.
- 경로가 폭발하는 데이터(키에 ID 가 들어가는 형태) 는 `max_dynamic_paths` 를 넘어 shared data 로 가므로 미리 `Map` 으로 바꾸거나 힌트를 준다.
- Variant/Dynamic/JSON 은 키·ORDER BY·비교에 바로 못 쓴다. 쓰려면 타입 서브컬럼이나 MATERIALIZED 열.

## 오해 → 실제
- 오해: `simpleJSONExtractString(raw, 'event')` 는 어떤 JSON 이든 읽는다. → 실제: `"event": "view"`(콜론 뒤 공백) 는 빈 문자열, `"event":"view"` 만 읽는다.
- 오해: `[1, 'a']` 리터럴이 `use_variant_as_common_type` 로 Variant 배열이 된다. → 실제: 리터럴은 `Code: 386`, `array(1, 'a')` 함수 호출만 Variant.
- 오해: max_dynamic_paths 를 넘은 경로를 읽으면 JSON 전체를 읽는다. → 실제: shared data 는 버킷으로 나뉘어 전체의 1/3 미만을 읽었다(여전히 전용 서브컬럼보단 비싸다).

## 대응 테스트
- [tests/test_12_semi_structured.py](../tests/test_12_semi_structured.py)

## 참고
- JSON 타입: https://clickhouse.com/docs/sql-reference/data-types/newjson , 가이드: https://clickhouse.com/docs/integrations/data-formats/json/overview
- JSON 함수: https://clickhouse.com/docs/sql-reference/functions/json-functions
- Array 함수/ARRAY JOIN: https://clickhouse.com/docs/sql-reference/functions/array-functions , https://clickhouse.com/docs/sql-reference/statements/select/array-join
- Map: https://clickhouse.com/docs/sql-reference/data-types/map , Nested: https://clickhouse.com/docs/sql-reference/data-types/nested-data-structures/nested
- Variant: https://clickhouse.com/docs/sql-reference/data-types/variant , Dynamic: https://clickhouse.com/docs/sql-reference/data-types/dynamic
