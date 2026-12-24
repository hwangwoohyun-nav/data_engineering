# 03. 타입과 복합 타입

**한 줄 요약**: Hive 는 관대하다. 문자열은 숫자로 암묵 변환되고(`'1' + 1 = 2.0`), 실패한 CAST 는 NULL, INT 오버플로는 조용히 감긴다. 복합 타입(ARRAY/MAP/STRUCT)은 Thrift 를 거치며 **JSON 문자열**로 오고, 그 중 ARRAY 는 impyla 에서 bytes 로 온다.

## 핵심 개념
- **문자열 세 가지**: `STRING` 은 무제한. `CHAR(n)` 은 패딩돼 저장되고 값도 `'ab   '` 로 오지만 `length()` 는 2 이고 비교는 뒤 공백을 무시한다. `VARCHAR(n)` 은 넘치는 글자를 **조용히 자른다** (`'abcdef'` → `'abc'`).
- **숫자**: `DECIMAL(p,s)` 는 넣을 때 HALF_UP 으로 반올림(1.005 → 1.01) 되고 Python `Decimal` 로 온다. `INT + INT` 는 INT 라 `2147483647 + 1 = -2147483648` (오류 없음). `7 / 2` 는 항상 DOUBLE, 정수 나눗셈은 `DIV` (결과 BIGINT). `FLOAT` 는 32비트로 저장되지만(`CAST(f AS DOUBLE)` = 0.10000000149…) 클라이언트에는 `0.1` 로 온다.
- **암묵 변환**: `'1' + 1` → DOUBLE 2.0. `CAST('abc' AS INT)` → NULL. `CAST(3.99 AS INT)` → 3 (버림).
- **시간**: `TIMESTAMP` 는 타임존이 없고 `datetime`(naive) 으로, `DATE` 는 `date` 로 온다. `unix_timestamp(ts)` 는 세션 타임존(`hive.local.time.zone`, 여기선 UTC) 기준.
- **BOOLEAN 3값 논리**: `true AND NULL` = NULL, `true OR NULL` = true. `BINARY` 는 `bytes` 로 온다.
- **복합 타입**: `array(…)`, `map(…)`, `named_struct(…)` 로 만들고 `a[0]`, `m['k']`, `s.x` 로 꺼낸다. 범위 밖 인덱스/없는 키는 NULL. `LATERAL VIEW explode(a) t AS e` 가 행을 펼치고, 빈 배열은 행이 사라진다 (`LATERAL VIEW OUTER` 면 NULL 로 남는다). `posexplode` 는 인덱스도, map 의 explode 는 `(k, v)` 두 열. `collect_list`/`collect_set` 은 반대로 모은다.
- **클라이언트**: impyla 와 PyHive 는 같은 Thrift 프로토콜(TCLIService) 이라 값이 같다. 다른 점:
  | | impyla 0.24 | PyHive 0.7 |
  |---|---|---|
  | 세션 | **cursor() 마다 새 HS2 세션** | connection 당 하나 |
  | 인증 NONE | `auth_mechanism="PLAIN"` + 비밀번호(빈 문자열 불가) | `auth="NONE"` 이 비밀번호 `x` 를 대신 보낸다 |
  | `description` 타입명 | `INT`, `ARRAY` | `INT_TYPE`, `ARRAY_TYPE` |
  | ARRAY 값 | `bytes` (`b"[1,2]"`) | `str` |
  | MAP/STRUCT 값 | JSON `str` | JSON `str` |
  파라미터 바인딩은 둘 다 클라이언트 쪽 문자열 치환(`%s`, `%(name)s`) 이고 따옴표는 이스케이프된다 (서버 prepared statement 없음).

## 헷갈렸던 점 / 함정
- impyla 로 `SET`/`USE` 를 했는데 다음 cursor 에서 안 보이면 세션이 달라진 것이다. 세션 상태가 필요하면 cursor 하나를 계속 쓴다 (`conftest.session_cursor`).
- 공용 cursor 를 쓰면 `cursor.description` 은 **마지막으로 실행한 문장**의 것이다. 타입을 검사하려면 그 문장 직후에 본다.
- 복합 타입을 Python 에서 쓰려면 `json.loads()` 한다. 열 자체가 아니라 원소(`a[0]`, `s.x`)를 SELECT 하면 스칼라로 온다.

## 오해 → 실제
- **오해**: FLOAT 0.1 은 32비트라 클라이언트에 0.1000000015 처럼 온다.
  **실제**: `0.1` 로 온다 (서버가 float 를 문자열화해 보낸다). 저장 정밀도는 `CAST(f AS DOUBLE)` 으로만 드러난다. `test_decimal_rounds_on_insert_and_arrives_as_decimal`.
- **오해**: `7 DIV 2` 는 INT 다.
  **실제**: BIGINT. `test_implicit_conversions_and_cast_failures_give_null`.
- **오해**: 복합 타입은 모두 JSON `str` 로 온다.
  **실제**: impyla 는 ARRAY 만 `bytes`, MAP/STRUCT 는 `str`. PyHive 는 모두 `str`. `test_complex_types_arrive_as_json_strings`, `test_both_clients_return_the_same_python_types`.
- (맞은 예측) CHAR 패딩/length, VARCHAR 절단, DECIMAL HALF_UP, `'1'+1=2.0`, CAST 실패 NULL, INT 오버플로 wrap, PyHive `auth=NONE` 의 `x` 비밀번호.

## 대응 테스트
- [tests/test_03_types.py](../tests/test_03_types.py)

## 참고
- 타입: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+Types
- LATERAL VIEW: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+LateralView
- 내장 함수(복합 타입/collect): https://cwiki.apache.org/confluence/display/Hive/LanguageManual+UDF
- impyla: https://github.com/cloudera/impyla , PyHive: https://github.com/dropbox/PyHive
