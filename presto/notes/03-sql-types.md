# 03. SQL 방언과 타입 시스템

**한 줄 요약**: Presto SQL 은 **암묵적 문자열↔숫자 변환이 없고**, decimal 자릿수는 피연산자가 정하며, `timestamp` 는 밀리초 고정이다. 배열/맵/행은 서버가 **JSON 문자열로 직렬화해** 보내므로 python 클라이언트에선 `json.loads` 가 필요하다.

## 핵심 개념
- **타입 추론**: `1` integer, `10000000000` bigint, `1.5` decimal(2,1), `1e0` double, `'a'` varchar(1), `NULL` 은 `unknown`. `typeof()` 로 확인한다.
- **변환 규칙**: `'1' + 1`, `1 = '1'`, `'a' || 1` 은 전부 `SYNTAX_ERROR`(`'+' cannot be applied to varchar(1), integer`). 숫자끼리는 넓은 쪽으로 올라가 `1 = 1.0` 이 참이다. `CAST(' 1' AS integer)` 는 공백을 무시하지만 `CAST('1.5' AS integer)` 는 `INVALID_CAST_ARGUMENT`. decimal/double → integer CAST 와 `round()` 는 **half-up** (`2.5 → 3`).
- **산술**: `1 / 2 = 0`(정수 나눗셈), `1 / 2.0 = 0.5`(decimal(12,1)), `1.0 / 3 = 0.3`(decimal(2,1): 결과 자릿수가 피연산자 자릿수로 제한돼 0.333 이 아니다). 정밀한 나눗셈은 `CAST(x AS double)`. `2147483647 + 1` 은 `NUMERIC_VALUE_OUT_OF_RANGE`(integer 오버플로를 잡는다). `-5 % 3 = -2`. `0.1 + 0.2 = 0.3` 은 decimal 이면 참, double 이면 거짓.
- **`TRY(expr)`** 는 CAST 실패·0 나눗셈 같은 오류를 NULL 로 바꾼다. 없으면 `DIVISION_BY_ZERO` 같은 에러로 쿼리가 실패한다.
- **문자열**: `CAST('abcdef' AS varchar(3))` 는 **조용히 잘라** `'abc'`. `char(5)` 는 공백으로 채워 `length` 가 5. `length('日本語') = 3` (코드 포인트). 정규식은 `regexp_like/extract/replace`, 분리는 `split`/`split_part`.
- **시간**: `timestamp` 는 밀리초 고정이고 `timestamp(6)` 같은 정밀도 파라미터가 없다 (`'...00.123456'` → `.123`). `time`, `time with time zone`, `timestamp with time zone`, `date`, `interval day to second`/`year to month`. `current_timezone()` 은 세션 시간대인데 python 클라이언트가 `X-Presto-Time-Zone` 을 안 보내 UTC 다. **`legacy_timestamp_with_timezone=true`(기본)** 라 `TIMESTAMP '... Asia/Seoul'` 은 박힌 시간대로 렌더링되고 `CAST(... AS timestamp)` 도 세션 시간대가 아닌 박힌 시간대의 벽시계를 준다. `AT TIME ZONE` 은 변환한다 (10:00 UTC → 19:00 Asia/Seoul). `DATE - DATE` 는 정수가 아니라 interval(`60 00:00:00.000`); 일수는 `date_diff('day', ...)`. 포맷 함수는 둘: `format_datetime`(Joda `yyyy/MM/dd HH:mm`) 와 `date_format`(MySQL `%Y/%m/%d %H:%i`). `parse_datetime` 은 timestamp with time zone 을 준다.
- **컬렉션**: `ARRAY[..]`, `MAP(ARRAY[k], ARRAY[v])`, `ROW(..)`. 첨자 `arr[4]`/`map['zz']` 는 범위 밖이면 에러(`Array subscript out of bounds`, `Key not present in map`), `element_at` 은 NULL 을 준다 (`element_at(arr, -1)` 은 끝에서). 람다는 `transform`, `filter`, `reduce(arr, init, (s, x) -> ..., s -> s)`. 익명 ROW 의 필드는 `.field0` 로 못 읽고(`legacy_row_field_ordinal_access=false`) `CAST(ROW(..) AS ROW(id int, name varchar)).name` 처럼 이름을 붙인다.
- **UNNEST**: 맵은 (k, v) 로, `WITH ORDINALITY` 로 번호를, 배열 여럿은 zip 하며 짧은 쪽을 NULL 로 채우고, `ARRAY[ROW(..)]` 는 필드가 열로 펼쳐진다. 테이블의 배열 열은 `CROSS JOIN UNNEST(arr) AS u(x)`.
- **JSON**: `json_extract_scalar` 는 varchar, `json_extract` 와 `json_parse` 는 `json` 타입. `CAST(json AS ARRAY<bigint>)`, `CAST(json AS MAP<varchar, integer>)` 로 구조화한다.
- **집계**: `approx_distinct`(HyperLogLog; 25개 수준에선 정확), `approx_percentile`, `array_agg(x ORDER BY ..)`, `max_by`, `count_if`, `histogram`. `GROUPING SETS/CUBE/ROLLUP` 의 항목은 **열 참조만** 가능해 `nationkey % 2` 를 쓰려면 서브쿼리로 열을 만든다. `grouping(a, b)` 는 비트마스크(a=2, b=1).
- **NULL 과 NaN**: `1 = NULL` 은 NULL, `IS DISTINCT FROM` 은 NULL 을 값처럼 비교. `DOUBLE 'NaN' = DOUBLE 'NaN'` 이 **참**이다 (IEEE 와 다르게 NaN 을 하나의 값으로 취급해 정렬/GROUP BY 가 가능하다).
- **클라이언트가 받는 값**: integer/bigint/double/boolean 은 python 타입, **decimal·date·timestamp 는 문자열**, varbinary 는 base64 문자열, **array/map/row 는 JSON 문자열**(`"[ 1, 2 ]"`, `'{\n  "a" : 1\n}'`). 이건 클라이언트 탓이 아니라 coordinator 설정 `nested-data-serialization-enabled`(기본 true) 가 중첩 값을 미리 JSON 문자열로 바꿔 보내기 때문이다 (Java 클라이언트는 다시 파싱한다). python 에선 `json.loads` 를 직접 한다.

## 헷갈렸던 점 / 함정
- Trino 의 `timestamp(p)`, `CAST` 시 varchar 길이 초과 에러, `legacy_timestamp` 세션 속성은 Presto 0.300 에 없다. 있는 legacy 속성은 `legacy_timestamp_with_timezone`, `legacy_row_field_ordinal_access`, `legacy_unnest` 셋이다.
- `SHOW COLUMNS`/`DESCRIBE` 로 보는 `varchar(25)` 처럼 tpch 열은 길이가 있다. `typeof('a')` 도 `varchar(1)` 이라 문자열 리터럴을 열에 넣을 때 길이가 맞아야 한다.
- 날짜 뺄셈이 interval 을 돌려주므로 `date_diff` 와 섞어 쓰면 타입이 안 맞는다.

## 오해 → 실제
- **오해**: `SELECT ARRAY[1,2]` 를 python 클라이언트로 받으면 `[1, 2]` 리스트가 온다.
  **실제**: 문자열 `'[ 1, 2 ]'` 가 온다. raw `/v1/statement` 응답의 `data` 도 이미 `[["[ 1, 2 ]"]]` 다. 원인은 서버의 `nested-data-serialization-enabled`(`ServerConfig`, 기본 true) 가 array/map/row 를 JSON 문자열로 미리 직렬화하기 때문 (`test_nested_values_arrive_as_json_strings_in_this_client`).
- **오해**: `CAST(TIMESTAMP '2024-01-01 00:00:00 Asia/Seoul' AS timestamp)` 는 세션 시간대(UTC)로 바꿔 `2023-12-31 15:00:00` 이 된다.
  **실제**: `2024-01-01 00:00:00.000` 그대로다. `legacy_timestamp_with_timezone=true` 가 기본이라 박힌 시간대의 벽시계를 유지한다. 인스턴트는 `to_unixtime` 으로 보면 맞다(1704034800) (`test_legacy_timestamp_with_timezone_keeps_embedded_zone`).
- **오해**: `1.0 / 3` 은 `0.333...` 이다.
  **실제**: `0.3` (decimal(2,1)). decimal 나눗셈 결과 자릿수는 피연산자 자릿수를 따른다 (`test_literal_types_and_division`).
- **오해**: `DOUBLE 'NaN' = DOUBLE 'NaN'` 은 IEEE 대로 거짓이다.
  **실제**: 참. Presto 는 NaN 을 자기 자신과 같다고 본다 (`test_nan_equals_nan`).
- 맞은 예측: `'1' + 1` 에러, `1/2 = 0`, `timestamp` 에 정밀도 없음(ms 로 잘림), varchar(3) CAST 는 잘라냄, `2147483647 + 1` 오버플로 에러, `TRY(1/0)` NULL, `CAST('1.5' AS integer)` 에러.

## 대응 테스트
- [tests/test_03_sql_types.py](../tests/test_03_sql_types.py)

## 참고
- 타입: https://prestodb.io/docs/current/language/types.html
- 함수 목록(변환/수학/문자열/날짜/배열/맵/JSON/집계/람다): https://prestodb.io/docs/current/functions.html
- SELECT(GROUPING SETS, UNNEST): https://prestodb.io/docs/current/sql/select.html
- 세션 속성(legacy_*): https://prestodb.io/docs/current/admin/properties-session.html
- `nested-data-serialization-enabled`: https://github.com/prestodb/presto/blob/0.300/presto-main-base/src/main/java/com/facebook/presto/server/ServerConfig.java , 직렬화 코드: https://github.com/prestodb/presto/blob/0.300/presto-main/src/main/java/com/facebook/presto/server/protocol/QueryResourceUtil.java
