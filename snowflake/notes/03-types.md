# 03. 데이터 타입

**한 줄 요약**: Snowflake 의 숫자는 사실상 `NUMBER(p,s)` 와 `FLOAT` 둘뿐이다. `INT`/`BIGINT`/`DECIMAL` 은 모두 `NUMBER(38,0)` 의 별칭이고, 커넥터는 **scale 이 0 이면 `int`, 아니면 `Decimal`** 로 준다. 문자열은 전부 `VARCHAR`(기본 16MB), 타임스탬프는 `_NTZ`(naive)/`_TZ`(aware)/`_LTZ` 세 가지이며 `TIMESTAMP` 별칭은 기본 `_NTZ` 다.

## 핵심 개념
- **숫자**: `NUMBER(precision ≤ 38, scale)`. `INT, INTEGER, BIGINT, SMALLINT, TINYINT, BYTEINT, NUMBER, DECIMAL, NUMERIC` 전부 `NUMBER(38,0)`. precision 만 주면 scale 0. `FLOAT, DOUBLE, REAL, DOUBLE PRECISION, FLOAT4/8` 전부 `FLOAT`(IEEE 배정도). 저장 비용은 선언 precision 이 아니라 실제 값 크기로 정해지므로 `INT` 를 써도 손해가 없다.
  - Python 매핑: scale 0 → `int`, scale > 0 → `Decimal`(선언 scale 만큼 자리, `1.5` → `Decimal('1.50')`), FLOAT → `float`. `description` 의 `type_code` 는 NUMBER 계열 `FIXED`, FLOAT 는 `REAL`.
  - scale 을 넘는 소수는 **반올림** (1.999 → 2.00, 잘림 아님). precision 을 넘으면 삽입 실패. `ROUND`/정수 캐스트는 half away from zero (2.5 → 3, -2.5 → -3).
- **문자열**: `VARCHAR(n)`, 기본·최대 16,777,216 바이트. `STRING, TEXT` 는 별칭, `CHAR(n)` 도 VARCHAR 다 (고정 길이 패딩 없음). `information_schema.columns.data_type` 은 `TEXT` 라고 적고 길이는 `character_maximum_length` 에 따로 둔다. `DESCRIBE` 는 `VARCHAR(16777216)` 처럼 길이를 붙여 보여준다. 이 둘이 달라 보여도 같은 타입이다.
- **BINARY**(기본 8MB) → Python `bytearray`. `TO_BINARY('6869','hex')`, `HEX_ENCODE`, `TO_VARCHAR(b,'utf-8')`. **BOOLEAN** 은 `'true'/'yes'/'on'/'1'` 문자열과 0 이 아닌 숫자를 TRUE 로 받는다.
- **날짜/시간**: `DATE` → `date`, `TIME(9)` → `time`, `TIMESTAMP_NTZ(9)` → **naive** `datetime`(벽시계), `TIMESTAMP_TZ(9)` → **aware** `datetime`(오프셋 보존), `TIMESTAMP_LTZ` → 세션 `TIMEZONE` 으로 해석해 UTC 로 저장. `TIMESTAMP`/`DATETIME` 은 세션 파라미터 `TIMESTAMP_TYPE_MAPPING`(기본 `TIMESTAMP_NTZ`) 의 별칭. 정밀도 기본 9(나노초). `TZ::NTZ` 캐스트는 UTC 기준 벽시계를 남긴다 (`10:00 +09:00` → `01:00`).
- **캐스트**: `::type` 또는 `CAST`. 실패하면 에러(`Could not convert`), `TRY_CAST`/`TRY_TO_NUMBER`/`TRY_TO_DATE` 는 NULL. 문자열 → 숫자 암묵 변환은 INSERT 에서 일어난다 (`'12'` 는 되고 `'x'` 는 실패).
- **NULL**: `1 = NULL` 은 NULL, `'a' || NULL` 과 `CONCAT('a', NULL)` 도 NULL. `NVL`/`COALESCE`/`EQUAL_NULL`/`IS DISTINCT FROM` 으로 다룬다.

## 실습 순서
```bash
cd snowflake && uv run pytest tests/test_03_types.py -v
uv run python -c "
import fakesnow, snowflake.connector
with fakesnow.server() as kw:
    cur = snowflake.connector.connect(**kw, database='D', schema='S').cursor()
    cur.execute('create table t (i int, d number(10,2), f float, ts timestamp, tz timestamp_tz)')
    print(cur.execute('describe table t').fetchall())
    cur.execute(\"insert into t values (1, 1.5, 1.5, '2024-01-01 10:00', to_timestamp_tz('2024-01-01 10:00 +09:00'))\")
    print([type(v).__name__ for v in cur.execute('select * from t').fetchone()])"
```

## 헷갈렸던 점 / 함정
- 정수 열이 `Decimal` 로 오는 경우는 scale > 0 인 NUMBER 이거나 (`fetch_pandas_all` 에서) 값이 int64 를 넘을 때다. `INT` 라고 선언해도 `NUMBER(38,0)` 이라 Snowflake 쪽에선 38자리까지 담긴다.
- `information_schema` 의 `TEXT`/`NUMBER`/`FLOAT` 와 `DESCRIBE` 의 `VARCHAR(16777216)`/`NUMBER(38,0)` 는 같은 것을 다르게 부르는 것. 스키마 비교 스크립트를 짤 때 한쪽으로 맞춘다.
- `TIMESTAMP_TZ` 리터럴은 `'... +09:00'` 처럼 오프셋을 붙이면 되지만, fakesnow 는 문자열 리터럴의 오프셋을 못 읽어 `TO_TIMESTAMP_TZ()` 로 넣어야 했다.
- fakesnow 기준 차이 (실 계정 12장에서 재확인할 것): `VARCHAR(5)` 에 긴 문자열이 **그냥 들어간다** (Snowflake 는 `String is too long` 에러). `CHAR(3)` 이 `VARCHAR(16777216)` 로 보인다 (Snowflake 는 `VARCHAR(3)`). `TIMESTAMP_LTZ` 가 `TIMESTAMP_TZ` 로 보인다. 정수 나눗셈 `1/3` 이 float 로 온다 (Snowflake 문서: NUMBER 나눗셈 결과는 scale 6 의 NUMBER → `0.333333`). `NUMBER(38,0)` 열은 int64 범위까지만.

## 오해 → 실제 (테스트로 확인)
- **오해**: `TIMESTAMP_TZ` 를 `TIMESTAMP_NTZ` 로 캐스트하면 원래 오프셋의 벽시계(10:00)가 남는다.
  **실제**: UTC 로 바꾼 벽시계(01:00)가 남는다. 로컬 시각을 보존하려면 `CONVERT_TIMEZONE` 을 먼저 쓴다. (`test_timestamp_flavors`)
- **오해**: `'yes'::boolean` 은 실패한다.
  **실제**: TRUE. Snowflake 는 `'true','t','yes','y','on','1'` 을 TRUE 로 받는다. (`test_binary_and_boolean_round_trip`)
- 맞은 예측: 정수 별칭 → `NUMBER(38,0)`, scale 0 → `int`/scale > 0 → `Decimal`/FLOAT → `float`, VARCHAR 기본 16,777,216, `TIMESTAMP` → NTZ naive, `'x'::int` 에러 + `TRY_CAST` NULL, information_schema 는 `TEXT`/`NUMBER`.

## 스스로 답해볼 질문
1. 금액 열을 `FLOAT` 으로 두면 어떤 문제가 생기나? `NUMBER(18,2)` 와 비교해 집계 결과가 달라지는 예를 들어 보라.
2. 이벤트 시각을 `TIMESTAMP_NTZ` 로 저장한 테이블과 `TIMESTAMP_TZ` 로 저장한 테이블을 조인하면 무슨 일이 생기나?
3. pandas `int64` 열을 `write_pandas` 로 넣으면 Snowflake 에서 어떤 타입이 되나? 다시 읽으면 `int` 인가 `Decimal` 인가? (04장)

## 대응 테스트
- [tests/test_03_types.py](../tests/test_03_types.py)

## 참고
- 데이터 타입 요약: https://docs.snowflake.com/en/sql-reference/intro-summary-data-types
- 숫자 타입 (`NUMBER` 별칭, 저장 방식, 반올림): https://docs.snowflake.com/en/sql-reference/data-types-numeric
- 문자열/바이너리 (`VARCHAR` 기본 길이, `CHAR`): https://docs.snowflake.com/en/sql-reference/data-types-text
- 날짜/시간 (`TIMESTAMP_TYPE_MAPPING`, NTZ/LTZ/TZ): https://docs.snowflake.com/en/sql-reference/data-types-datetime
- 변환 함수 (`TRY_CAST`, `TRY_TO_NUMBER`): https://docs.snowflake.com/en/sql-reference/functions-conversion
- 커넥터 타입 매핑 (Snowflake → Python): https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api#data-type-mappings
