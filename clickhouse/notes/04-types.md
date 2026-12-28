# 04. 타입 체계: Nullable, LowCardinality, 날짜와 숫자

한 줄 요약: ClickHouse 타입은 **저장 바이트 수가 곧 이름** 이고(`UInt8`, `DateTime` = UInt32 초, `Enum8` = Int8), 변환은 **검사 없이 wrap/포화** 하며, 빠진 값은 NULL 이 아니라 **타입 기본값(0, '')** 이다. `Nullable` 은 NULL 마스크 파일을 하나 더 쓰고 정렬 키에 못 들어가는 "비용 있는 선택" 이고, `LowCardinality` 는 반복 문자열을 사전 인덱스로 바꿔 저장·연산을 모두 줄인다.

## 핵심 개념

### 숫자: 넓히기는 연산, 자르기는 변환
- 연산 결과는 넓은 타입으로 승격된다: `toUInt8(255) + toUInt8(1)` = 256 (`UInt16`).
- 변환은 **모듈로 wrap** 이다: `toUInt8(300)` = `CAST(300, 'UInt8')` = `300::UInt8` = 44. **INSERT 도 마찬가지** 로 `UInt8` 열에 300 을 넣으면 오류 없이 44, -1 은 255 가 된다. 정확하게 하려면 `accurateCast`(범위 밖이면 `Code: 70`), 느슨하게 받으려면 `toUInt8OrNull/OrZero/OrDefault`.
- `/` 는 항상 `Float64`(`1 / 2` = 0.5), 정수 나눗셈은 `intDiv`. `1 / 0` 은 `inf` 지만 `intDiv(1, 0)`, `7 % 0` 은 `Code: 153`. `round(2.5)` = 2 (은행가 반올림).
- Decimal 은 scale 을 유지한다: `Decimal(18,2) * 3` → `Decimal(18,2)`, 덧셈은 큰 scale, 나눗셈은 첫 피연산자 scale 로 **잘림**(10/3 = 3.33).

### 문자열
- `String` 은 길이 제한 없는 **바이트열**: `length('한글')` = 6, `lengthUTF8` = 2. `FixedString(N)` 은 `\0` 패딩이고 넘치면 `Code: 131`.

### 날짜/시간: 타임존은 저장이 아니라 해석
- `DateTime` 은 UTC epoch 초(UInt32) 다. `DateTime('Asia/Seoul')` 열은 같은 문자열 `'2024-01-01 00:00:00'` 을 서울 시각으로 **해석해서** 9시간 다른 epoch 를 저장하고, 조회 때 서울 시각으로 보여 준다. 타임존 없는 열은 서버 타임존(UTC) 으로 해석·표시한다. clickhouse-connect 는 타임존 있는 열만 tz-aware `datetime` 으로 준다.
- `session_timezone` 은 **표시만** 바꾼다 (`u` 가 `09:00+09:00` 으로 보이지만 epoch 는 같다).
- 범위 밖은 오류 없이 **포화** 한다: `Date` 는 1970-01-01 ~ 2149-06-06 (`'2200-01-01'` → 2149-06-06, `'1950-01-01'` → 1970-01-01), `DateTime` 은 2106-02-07. 넓은 범위는 `Date32`/`DateTime64`. `DateTime64(3)` 은 ms 까지만 남긴다.

### Enum, Bool, UUID, 컨테이너
- `Enum8('a' = 1, 'b' = 2)` 는 Int8 로 저장되고 이름/숫자 어느 쪽으로도 넣는다. 없는 이름은 `Code: 691`. 비교는 이름으로 하되 순서는 숫자.
- `true` 는 `Bool`, `1 = 1` 은 `UInt8`. `[]` 는 `Array(Nothing)`, `NULL` 은 `Nullable(Nothing)`.
- 리터럴 배열 `[1, -1]` 은 `Array(Int16)`, `[1, NULL]` 은 `Array(Nullable(UInt8))`, 타입이 섞인 `[1, 'a']` 는 26.x 에서 `Array(Variant(String, UInt8))` 이 된다(12장).

### Nullable: 기본값과 NULL 은 다르다
- INSERT 에서 빠진 열은 **타입 기본값**(0, '', 1970-01-01) 이 들어간다. NULL 은 `Nullable(T)` 열에만 존재한다.
- 집계는 NULL 을 건너뛴다(`count(b)`, `sum`, `avg`, `uniq`). `NULL = NULL` 은 NULL(3치 논리), `WHERE b` 의 NULL 은 거짓, `ORDER BY` 는 NULL 을 마지막에(`NULLS FIRST` 가능).
- 비용: Wide 파트에 `b.null.bin`(행당 1바이트 마스크) 이 열마다 하나 더 생기고, 필터/집계마다 마스크를 같이 본다. 정렬 키에는 넣을 수 없다(`Code: 44`, `allow_nullable_key`). "없음" 을 0 이나 '' 로 표현할 수 있으면 Nullable 을 피하는 것이 권장이다.

### LowCardinality: 사전 인코딩
- `LowCardinality(String)` 은 값 대신 사전 인덱스를 저장한다. 도시 이름 4종 100만 행: 비압축 13.5MB → 1.0MB, 압축 뒤에도 36KB → 4.8KB. 파트에 `l.dict.bin` 스트림이 따로 있다.
- 함수가 사전 위에서 계산되므로 `upper(l)` 도 `LowCardinality(String)`, `length(l)` 은 `LowCardinality(UInt64)` 다. GROUP BY/필터도 인덱스로 처리돼 빠르다. 고유값이 만 개 안팎까지가 적정선.

### 열 기본값 네 종류
| 종류 | 저장 | `SELECT *` | 용도 |
|---|---|---|---|
| `DEFAULT expr` | O | O | 빠진 값 채우기(`now()`) |
| `MATERIALIZED expr` | O | X | INSERT 때 계산해 저장(파생 열) |
| `ALIAS expr` | X | X | 조회 때 계산(이름만) |
| `EPHEMERAL` | X | X | INSERT 입력 전용, 다른 열의 DEFAULT 에서 참조 |
- `system.columns.default_kind` 로 구분. 파트 디렉터리엔 DEFAULT/MATERIALIZED 열의 `.bin` 만 있다.

## 헷갈렸던 점 / 함정
- 범위 밖 값이 오류 없이 wrap/포화 하므로 타입을 작게 잡으면 **조용히 틀린 데이터** 가 쌓인다. 입력 검증은 클라이언트나 `accurateCast` 로.
- 타임존 없는 `DateTime` 열에 로컬 시각 문자열을 넣으면 서버 타임존(UTC) 으로 해석된다. 열 타임존을 명시하거나 epoch 로 넣는 것이 안전하다.

## 오해 → 실제
- 오해: `UInt8` 열에 300 을 INSERT 하면 범위 오류가 난다. → 실제: 오류 없이 44 로 wrap 된다(-1 은 255). 함수 변환(`toUInt8`) 과 같은 규칙이다.
- 오해: 타입이 섞인 배열 리터럴 `[1, 'a']` 는 "no supertype" 오류다. → 실제: 26.x 에서는 `Array(Variant(String, UInt8))` 로 만들어진다.

## 대응 테스트
- [tests/test_04_types.py](../tests/test_04_types.py)

## 참고
- 데이터 타입: https://clickhouse.com/docs/sql-reference/data-types
- 타입 변환 함수(accurateCast, OrNull/OrZero): https://clickhouse.com/docs/sql-reference/functions/type-conversion-functions
- DateTime 과 타임존: https://clickhouse.com/docs/sql-reference/data-types/datetime
- Nullable: https://clickhouse.com/docs/sql-reference/data-types/nullable , 권장(Avoid Nullable): https://clickhouse.com/docs/best-practices/select-data-types
- LowCardinality: https://clickhouse.com/docs/sql-reference/data-types/lowcardinality
- 열 기본값(DEFAULT/MATERIALIZED/ALIAS/EPHEMERAL): https://clickhouse.com/docs/sql-reference/statements/create/table#default_values
