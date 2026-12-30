# 08. 타입, 문자셋/콜레이션, 시간

한 줄 요약: MySQL 은 기본이 `utf8mb4_0900_ai_ci`(악센트·대소문자 무시, NO PAD) 라 `'a' = 'A' = 'á'` 이고 유니크/GROUP BY/정렬이 모두 그 규칙을 따른다. `DATETIME` 은 시간대 없는 값 그대로, `TIMESTAMP` 는 UTC 로 저장해 세션 `time_zone` 으로 변환해 읽으며 2038-01-19 03:14:07 UTC 까지만 들어간다. strict `sql_mode`(기본) 에선 잘림/범위 초과가 오류지만 끄면 잘라 넣고 경고만 남기고, 문자열 열을 숫자와 비교하면 행마다 DOUBLE 로 바꾸느라 인덱스를 못 쓴다.

## 핵심 개념

### 숫자
- `INT(5)` 의 표시 폭과 `ZEROFILL` 은 deprecated(경고 1681) 이고 `SHOW CREATE TABLE` 에서 폭이 사라진다. `TINYINT(1)` 만 BOOLEAN 표기로 남는다. `TRUE + TRUE = 2`.
- 범위 초과는 `1264 Out of range value`(strict), 산술 오버플로는 `1690`. `UNSIGNED` 끼리 뺄셈이 음수가 되면 `1690 BIGINT UNSIGNED value is out of range` 다(`CAST(1 AS UNSIGNED) - 2`).
- `DECIMAL` 은 정확(0.1+0.2 = 0.3), `FLOAT/DOUBLE` 은 이진 근사(합이 0.30000000000000004). 리터럴 `0.1` 은 DECIMAL, `0.1e0` 은 DOUBLE. 나눗셈 결과는 소수 자릿수가 4 늘어난다(`1/3 = 0.3333`). `DECIMAL(10,2)` 에 1.005 는 Note 1265 와 함께 1.01 로 반올림되지만 정수부 초과는 오류.

### 문자열과 콜레이션
| 콜레이션 | `= 'a'` 에 맞는 행 | 정렬 | PAD |
|---|---|---|---|
| `utf8mb4_0900_ai_ci`(기본) | a, A, á | 악센트/대소문자 무시 | NO PAD |
| `utf8mb4_0900_as_cs` | a | 소문자 → 대문자 → 악센트 | NO PAD |
| `utf8mb4_bin` | a | 코드포인트 | PAD SPACE |

- 유니크 인덱스도 콜레이션 기준: `'abc'` 와 `'ABC'` 는 `1062 Duplicate entry`. GROUP BY 도 하나로 묶인다(대표값은 첫 행).
- NO PAD(0900 계열): `'ab' = 'ab   '` 가 거짓. `utf8mb4_general_ci`/`utf8mb4_bin` 은 PAD SPACE 라 참. `CHAR(n)` 은 저장 때 뒤 공백을 버린다.
- `VARCHAR(n)` 의 n 은 **문자 수**이고 utf8mb4 는 한 문자 최대 4 바이트라 16383 까지(`1074`). 행 전체는 65535 바이트(`1118 Row size too large`), TEXT/BLOB 은 포인터만 세므로 큰 텍스트는 TEXT 로. `length('한글') = 6`, `char_length = 2`, 이모지는 4 바이트.

### strict sql_mode
- 기본 `STRICT_TRANS_TABLES`: 잘림 `1406 Data too long`, 잘못된 값 `1366 Incorrect integer value`, 범위 `1264`. `SET sql_mode = ''` 로 끄면 같은 문장이 **경고만 남기고 잘라/0 으로/최댓값으로** 들어간다(`'abc'` → 0, 99999999999 → 2147483647). 옛 애플리케이션이 조용히 데이터를 망가뜨리던 이유.

### 암시적 형 변환
- `WHERE s = 1`(문자열 열 = 정수) 은 행마다 s 를 DOUBLE 로 바꿔 비교: `'1'`, `'01'`, `'1.0'`, `'1abc'` 가 모두 맞고(경고 1292), 인덱스를 못 써 `ALL`. 반대로 `n = '1'`(정수 열 = 문자열 상수) 은 상수 쪽을 바꾸므로 `ref`. `'abc' = 0` 참, `'1abc' + 1 = 2.0`, `NULL = NULL` 은 NULL 이고 `<=>` 만 참.

### DATETIME vs TIMESTAMP
- 같은 `'2026-06-15 12:00:00'` 을 `+09:00` 세션에서 넣고 `+00:00` 세션에서 읽으면 DATETIME 은 12시 그대로, TIMESTAMP 는 03시. 이름 있는 시간대(`Asia/Seoul`, `CONVERT_TZ`) 는 `mysql.time_zone_name` 이 적재돼 있어 쓸 수 있다(공식 이미지는 적재됨).
- TIMESTAMP 범위는 UTC 기준 `1970-01-01 00:00:01` ~ `2038-01-19 03:14:07`: KST 세션에선 `'2038-01-19 03:14:08'` 이 들어가지만 UTC 세션에선 `1292` 다. DATETIME 은 9999 년까지. `NO_ZERO_DATE/NO_ZERO_IN_DATE` 로 `0000-00-00`, `2026-02-30`, `2026-02-00` 은 오류.
- 소수초: `DATETIME(3)` 에 `.9999` 를 넣으면 **경고 없이 반올림**되어 다음 초가 된다. `ON UPDATE CURRENT_TIMESTAMP` 는 `COLUMNS.EXTRA` 에 `DEFAULT_GENERATED on update CURRENT_TIMESTAMP`.
- 날짜 산술: `'2026-01-31' + INTERVAL 1 MONTH = 2026-02-28`, `TIMESTAMPDIFF(MONTH, '01-31', '02-28') = 0`, `DAYOFWEEK` 는 일요일 1. `TIME` 은 시각이 아니라 경과 시간이라 `'25:00:00'` 이 들어간다(±838 시간).

### JSON
- 저장 때 정규화: 키를 길이·사전순으로 정렬하고 중복 키는 마지막 값, 바이너리 포맷(`JSON_STORAGE_SIZE` 가 텍스트보다 크다). `->` 는 JSON(`"hi"`), `->>` 는 언쿼트 문자열(`hi`). JSON `null` 은 SQL NULL 이 아니다(`JSON_TYPE` 'NULL', `IS NULL` 거짓). 없는 경로는 SQL NULL. `JSON_TABLE` 로 배열을 행으로, `JSON_SET` 으로 부분 갱신, 잘못된 텍스트는 `3140`.
- JSON 안의 값에 인덱스를 걸려면 생성 열(`z INT AS (doc->'$.z') STORED`) + 인덱스(또는 5장의 multi-valued 인덱스).

### 생성 열, CHECK
- `STORED` 는 `INNODB_COLUMNS` 에 진짜 열(POS 2), `VIRTUAL` 은 저장하지 않지만(POS 65539) 그 위의 보조 인덱스는 실제로 저장되어 `key = total_v` 로 쓰인다. 값을 직접 넣으면 `3105`. VIRTUAL 추가는 `ALGORITHM=INSTANT`, STORED 추가는 COPY 만.
- `CHECK (a > 0)` 위반은 `3819`. `NOT ENFORCED` 는 문서용이고 `ALTER CHECK … ENFORCED` 로 켜는 순간 기존 행을 검사해 실패한다. `information_schema.TABLE_CONSTRAINTS.ENFORCED`.

### ENUM/SET, UUID, VECTOR, AUTO_INCREMENT
- ENUM 은 내부 정수(`e + 0`), `ORDER BY e` 는 선언 순서, 없는 값은 strict 에서 `1265`. 값을 끝에 추가하는 `MODIFY` 는 INSTANT 지만 순서를 바꾸면 `1846 Need to rebuild the table`. SET 은 비트마스크(`'a,c' + 0 = 5`).
- `UUID()` 는 v1(시간 기반, 3번째 그룹이 `1xxx`) 이라 문자열 순서가 시간순이 아니다. `UUID_TO_BIN(u, 1)` 은 time-high 를 앞으로 돌려(`1026BABA6CCD780C…`) 바이너리 정렬이 시간순이 되게 하고 `BIN_TO_UUID(b, 1)` 로 되돌린다. 26.10 community 엔 `UUID_V4/UUID_V7/UUID_VERSION` 이 없다.
- `VECTOR(3)`: float32 LE × 3 = 12 바이트(`hex` `0000803F…`), `STRING_TO_VECTOR/TO_VECTOR/VECTOR_TO_STRING/VECTOR_DIM`, 커넥터는 `array('f')` 로 준다. 선언 차원은 **최대** 길이라 2 차원도 들어간다. 인덱스 불가(`6134`), `DISTANCE` 함수는 HeatWave 전용(`1305`). 즉 community 서버에선 저장 타입일 뿐 벡터 검색은 못 한다.
- AUTO_INCREMENT: 롤백해도 값은 소비된다(1,2,3,**5**), `ALTER TABLE … AUTO_INCREMENT = 2` 처럼 max 보다 작은 값은 무시, 명시한 큰 id(100) 뒤로 카운터가 따라간다, 다중 행 INSERT 의 `LAST_INSERT_ID()` 는 **첫** id. 8.0+ 는 카운터를 redo 로 영속화해 정상 재시작 뒤에도 `max(id)+1` 로 되돌아가지 않는다(103 유지; 4장의 crash 에선 마지막 flush 까지만).

## 헷갈렸던 점 / 함정
- `system_time_zone` 은 GLOBAL 전용 변수다(`@@global.`).
- TIMESTAMP 범위 오류를 재현하려면 세션 `time_zone` 을 UTC 로 둬야 한다(KST 에선 03:14:08 이 들어간다).
- `VARCHAR(16383)` 옆에 TEXT 를 두면 TEXT 포인터 몫 때문에 또 1118 이다. 여유를 둔다.
- JSON 경로의 하이픈 키는 `'$."histogram-type"'` 처럼 따옴표.

## 오해 → 실제
- 오해: `'2038-01-19 03:14:08'` 은 어느 세션에서든 TIMESTAMP 에 안 들어간다. → 실제: 범위는 UTC 기준이라 KST 세션에선 들어가고 UTC 세션에서만 1292 (`test_datetime_is_naive_timestamp_converts_with_session_time_zone`).
- 오해: `DATETIME(3)` 에 `.9999` 를 넣으면 잘림 경고가 난다. → 실제: 경고 없이 다음 초로 반올림 (같은 테스트).
- 오해: `VECTOR(3)` 에 2 차원 값은 거부된다. → 실제: 들어간다. 선언 값은 최대 차원이다 (`test_enum_set_uuid_and_vector`).
- 오해: 26.10 엔 `UUID_V7()`/`UUID_VERSION()` 이 있다. → 실제: community 서버엔 `UUID()`(v1) 과 `IS_UUID/UUID_TO_BIN/BIN_TO_UUID` 뿐 (같은 테스트).
- 오해: GROUP BY 의 대표값은 정렬상 첫 값(á). → 실제: 테이블 순서의 첫 행 'a' (`test_collation_decides_equality_grouping_and_sorting`).

## 대응 테스트
- [tests/test_08_types.py](../tests/test_08_types.py)

## 참고
- 숫자 타입/범위: https://dev.mysql.com/doc/refman/26.10/en/integer-types.html , https://dev.mysql.com/doc/refman/26.10/en/fixed-point-types.html , 표시 폭 deprecated: https://dev.mysql.com/doc/refman/26.10/en/numeric-type-attributes.html
- utf8mb4 와 0900 콜레이션/PAD: https://dev.mysql.com/doc/refman/26.10/en/charset-unicode-sets.html , https://dev.mysql.com/doc/refman/26.10/en/charset-binary-collations.html
- 열/행 크기 한계: https://dev.mysql.com/doc/refman/26.10/en/column-count-limit.html , strict 모드: https://dev.mysql.com/doc/refman/26.10/en/sql-mode.html#sql-mode-strict
- 형 변환 규칙: https://dev.mysql.com/doc/refman/26.10/en/type-conversion.html
- DATETIME/TIMESTAMP 와 time_zone: https://dev.mysql.com/doc/refman/26.10/en/datetime.html , https://dev.mysql.com/doc/refman/26.10/en/time-zone-support.html , 소수초 반올림: https://dev.mysql.com/doc/refman/26.10/en/fractional-seconds.html
- JSON: https://dev.mysql.com/doc/refman/26.10/en/json.html , 생성 열: https://dev.mysql.com/doc/refman/26.10/en/create-table-generated-columns.html , CHECK: https://dev.mysql.com/doc/refman/26.10/en/create-table-check-constraints.html
- ENUM/SET: https://dev.mysql.com/doc/refman/26.10/en/enum.html , UUID 함수: https://dev.mysql.com/doc/refman/26.10/en/miscellaneous-functions.html#function_uuid-to-bin , VECTOR: https://dev.mysql.com/doc/refman/26.10/en/vector.html
- AUTO_INCREMENT 영속화: https://dev.mysql.com/doc/refman/26.10/en/innodb-auto-increment-handling.html#innodb-auto-increment-initialization
