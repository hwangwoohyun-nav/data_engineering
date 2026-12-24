# 03. SQL 방언과 타입 시스템

**한 줄 요약**: Trino SQL 은 ANSI 에 가깝고 **타입에 엄격**하다. 문자열↔숫자 암묵 변환이 없고, 정수 오버플로와 0 나누기는 오류이며, 리터럴 `1.0` 은 double 이 아니라 **정확한 decimal** 이다. 배열/맵/row/lambda 와 나노초 timestamp 가 1급 타입이다.

## 핵심 개념
- **암묵 변환 없음**: `'1' + 1` 은 `TYPE_MISMATCH`("Cannot apply operator: varchar(1) + integer"), `'a' = 1` 도 오류. 숫자끼리는 넓은 쪽으로 승격된다(`1 = 1.0`). 변환은 `CAST`, 실패를 NULL 로 받으려면 `TRY_CAST` (`test_no_implicit_conversion_between_text_and_numbers`). `typeof()` 로 리터럴 타입을 확인: `1`→integer, `1.0`→decimal(2,1), `1e0`→double, `'abc'`→varchar(3).
- **정수 산술**: `7/2 = 3`(정수 나눗셈), `-7 % 2 = -1`, `2147483647 + 1` 은 `NUMERIC_VALUE_OUT_OF_RANGE`(래핑하지 않는다), `1/0` 은 `DIVISION_BY_ZERO`, `try(1/0)` 은 NULL, double 은 IEEE 라 `1e0/0 = inf`. `CAST(1.5 AS integer)` 는 **반올림(half up)** 으로 2, `-1.5` 는 -2 (`test_integer_arithmetic_is_strict`).
- **decimal 은 정확, double 은 근사**: `0.1 + 0.2 = 0.3`(decimal(2,1)) vs `0.1e0 + 0.2e0 = 0.30000000000000004`. 나눗셈 결과 scale 은 넓게 잡힌다: `7/2.0` → decimal(17,6), `1.0/3` → decimal(13,12). NaN 은 `=`, `>` 비교에선 IEEE 대로 false 지만 **정렬에선 가장 큰 값**(`[1.0, inf, nan]`), DISTINCT/GROUP BY 에선 같은 값으로 묶인다. `CAST('abc' AS varchar(2))` 는 `'ab'` 로 자르고, varchar 비교는 뒤 공백을 무시하지 않지만(`'a' = 'a '` false) char 는 채워서 비교한다 (`test_decimal_is_exact_and_double_is_not`).
- **timestamp 정밀도와 zone**: 리터럴 소수 자리가 곧 정밀도(`timestamp(0)`~`timestamp(9)`, 나노초), `current_timestamp` 는 `timestamp(3) with time zone`. zone 이 있는 값에 `INTERVAL '1' HOUR` 를 더하면 DST 를 따라간다(뉴욕 01:30 + 1h = 03:30, offset -4). `CAST(... AS timestamp)` 로 zone 을 떼면 벽시계 시각, `AT TIME ZONE` 은 같은 순간을 다른 zone 으로. `DATE '2024-02-30'` 은 `INVALID_LITERAL`, `DATE '2024-01-31' + INTERVAL '1' MONTH` 는 2월 29일 (`test_timestamps_have_precision_and_zone`).
- **중첩 타입과 lambda**: 배열은 1-based 이고 범위를 벗어나면 오류. `transform/filter/reduce` 에 `x -> ...` lambda. 맵 `[]` 는 없는 키에 오류, `element_at` 은 NULL. `ROW` 는 `CAST(... AS ROW(id integer, name varchar))` 로 이름을 붙여 `.name` 으로 꺼낸다. `UNNEST ... WITH ORDINALITY`. `json_extract_scalar` 는 항상 varchar, `CAST(json AS ARRAY(integer))` 로 타입을 준다 (`test_nested_types_and_lambdas`).
- **NULL 과 3값 논리**: `NULL = NULL` 은 NULL, `IS DISTINCT FROM` 은 NULL 을 값처럼 비교. `NULL AND false = false`, `NULL OR true = true`. ORDER BY 는 ASC/DESC **둘 다 NULL 이 마지막**(기본 NULLS LAST), 바꾸려면 `NULLS FIRST`. `count(x)` 는 NULL 을 세지 않고 `count(*)` 는 센다 (`test_nulls_and_three_valued_logic`).
- **집계**: `approx_distinct`(HyperLogLog, 오차 2.3%), `approx_percentile`, `GROUPING SETS` + `grouping()` 비트마스크로 어떤 집계 수준인지 구분, `array_agg`/`map_agg` (`test_aggregations_approximate_and_grouping_sets`).

## 헷갈렸던 점 / 함정
- 파이썬 클라이언트는 `timestamp(9)` 를 microsecond 로 **반올림**한다(`.123456789` → `123457`). 나노초가 중요하면 `CAST(... AS varchar)` 로 받는다.
- 이름 없는 `ROW` 는 파이썬 `tuple`, 배열은 `list`, 맵은 `dict`, decimal 은 `Decimal` 로 온다.
- `typeof(집계(...)) FROM t` 처럼 집계는 `SELECT typeof(agg(x)) FROM ...` 로 써야 한다. 테스트의 `scalar()` 헬퍼는 `SELECT {식}` 으로 감싸서 `FROM` 까지 식에 넣을 수 있지만 `typeof()` 헬퍼는 그렇지 않다.
- 리터럴 `1.0` 을 double 로 생각하면 집계 결과 타입이 decimal 이 되어 다른 시스템(Spark 의 double)과 결과가 미묘하게 다를 수 있다. double 을 원하면 `1e0` 또는 `CAST`.

## 오해 → 실제
- **오해**: `0.1 + 0.2` 의 타입은 decimal(3,1) 이다 (정밀도가 한 자리 는다).
  **실제**: `decimal(2,1)`. 덧셈 결과 정밀도는 `max(p1-s1, p2-s2) + max(s1,s2) + 1` 이지만 리터럴 `0.1` 은 decimal(1,1) 이라 2 가 된다. (`test_decimal_is_exact_and_double_is_not`)
- **오해**: `7 / 2.0` 은 decimal(12,1) 처럼 피연산자 scale(1) 을 유지한다.
  **실제**: `decimal(17,6)`, `1.0/3` 은 `decimal(13,12)`. 나눗셈은 scale 을 `max(6, s1 + p2 + 1)` 로 넓힌다. (같은 테스트)
- **오해**: `ORDER BY x DESC` 면 NULL 이 처음에 온다 (PostgreSQL 처럼).
  **실제**: ASC/DESC 모두 NULL 이 마지막이다. `NULLS FIRST` 를 명시해야 한다. (`test_nulls_and_three_valued_logic`)
- **오해**: 이름 없는 ROW 는 파이썬 list 로 온다.
  **실제**: tuple 로 온다. (`test_nested_types_and_lambdas`)
- **예측 (맞음)**: `'1' + 1` 은 TYPE_MISMATCH, 오버플로는 오류, `CAST(1.5 AS integer)` 는 2, `nan() = nan()` 은 false, `CAST('abc' AS varchar(2))` 는 'ab'.

## 대응 테스트
- [tests/test_03_sql_types.py](../tests/test_03_sql_types.py)

## 참고
- 타입: https://trino.io/docs/current/language/types.html , 타입 변환/승격: https://trino.io/docs/current/functions/conversion.html
- decimal 연산 규칙: https://trino.io/docs/current/functions/decimal.html
- 비교(NaN, NULL 정렬): https://trino.io/docs/current/functions/comparison.html , ORDER BY: https://trino.io/docs/current/sql/select.html#order-by-clause
- 날짜/시간: https://trino.io/docs/current/functions/datetime.html , 배열/lambda: https://trino.io/docs/current/functions/array.html , https://trino.io/docs/current/functions/lambda.html
- 집계(approx_distinct, GROUPING SETS): https://trino.io/docs/current/functions/aggregate.html , https://trino.io/docs/current/sql/select.html#group-by-clause
