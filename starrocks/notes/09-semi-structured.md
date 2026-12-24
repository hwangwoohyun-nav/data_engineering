# 09. 반정형 데이터: JSON, ARRAY, MAP, STRUCT

**한 줄 요약**: JSON 열은 `->` 로 꺼내면 여전히 JSON 이라 **`cast(... AS INT)` 로 타입을 입혀야** 숫자처럼 비교·집계된다. 배열은 `unnest` 로 행으로 펴고(빈 배열/NULL 은 사라지므로 `LEFT JOIN ... ON TRUE`), MAP/STRUCT 는 `m['k']`/`s.field` 로 접근한다. 같은 JSON 추출식을 자주 쓰면 **생성 열** 로 적재 때 미리 계산해 두면 옵티마이저가 쿼리를 그 열로 바꿔 준다.

## 핵심 개념
- **JSON 타입**: `parse_json('...')` 로 넣고, `j->'a'`(= `json_query`) 는 JSON 을 돌려준다 (문자열이면 `"2"` 처럼 따옴표째, 없으면 NULL). 경로는 `'nested.k'`, `'$.arr[1]'`. `get_json_int/string(j, '$.a')` 는 바로 스칼라. `json_exists`, `cast(j->'arr' AS ARRAY<INT>)`, `cast(j AS VARCHAR)`(원문). pymysql 로 받으면 JSON 은 문자열이다.
- **비교의 함정**: `j->'a' = 1` 은 JSON 끼리 비교라 숫자 1 만 맞고 문자열 `"2"` 는 안 맞는다. `cast(j->'a' AS INT) = 2` 는 문자열 "2" 도 변환해 맞는다.
- **`json_each(j)`**: 객체를 `key`/`value` 행으로 편다. `FROM ev, json_each(j) AS je` 뒤에 `` je.`key` `` 처럼 **백틱** 이 필요하다(예약어).
- **ARRAY**: `unnest(tags) AS u(t)` 로 lateral 전개. 여러 배열을 같이 주면 나란히 전개(`unnest(map_keys(m), map_values(m)) AS u(k, v)`). 인덱스는 1부터, `array_length/contains/join/sum`, 빈 배열은 길이 0, NULL 은 NULL.
- **MAP/STRUCT**: `map{'p': 1}`, `m['p']`, `map_keys/values/size`; `row('seoul', 100)` 또는 `named_struct('city', ..)`, `s.city`. 없는 키는 NULL.
- **생성 열**: `a INT AS cast(j->'a' AS INT)`. 적재 때 계산해 저장하고, 같은 식을 쓴 쿼리는 `EXPLAIN VERBOSE` 의 `Predicates: [3: a, INT, true] = 7` 처럼 생성 열을 읽도록 재작성된다. INSERT 에서는 열 목록을 명시해야 하며 생성 열에 값을 주면 "column count doesn't match"(errno 5604).

## 헷갈렸던 점 / 함정
- `->>`(텍스트 추출) 연산자는 4.1 에 없다. `get_json_string` 이나 `cast(... AS VARCHAR)` 를 쓴다.
- `json_type(j->'a')` 같은 함수는 없었다. 타입 판단은 `json_exists`/캐스트 결과로.
- `unnest` 를 콤마 조인으로 쓰면 빈 배열 행이 결과에서 사라진다. 행을 유지하려면 `LEFT JOIN unnest(...) ON TRUE`.

## 오해 → 실제 (테스트로 확인)
- **오해**: `json_each` 의 열은 `je.key` 로 바로 쓴다.
  **실제**: 문법 오류("No viable statement for input 'je.key'"). `` je.`key` `` 로 백틱이 필요하다. (`test_json_each_expands_an_object`)
- **오해**: 생성 열에 값을 넣는 INSERT 는 분석 오류(1064, `ProgrammingError`) 다.
  **실제**: errno 5604 `OperationalError` "Inserted target column count: 2 doesn't match ... 3". 생성 열은 대상 열 수에서 빠진다. (`test_generated_column_precomputes_and_rewrites`)

## 대응 테스트
- [tests/test_09_semi_structured.py](../tests/test_09_semi_structured.py)

## 참고
- JSON: https://docs.starrocks.io/docs/sql-reference/data-types/semi_structured/JSON/
- unnest: https://docs.starrocks.io/docs/sql-reference/sql-functions/array-functions/unnest/
- MAP: https://docs.starrocks.io/docs/sql-reference/data-types/semi_structured/Map/ , STRUCT: https://docs.starrocks.io/docs/sql-reference/data-types/semi_structured/STRUCT/
- 생성 열: https://docs.starrocks.io/docs/sql-reference/sql-statements/generated_columns/
