# 02. 커서와 결과

**한 줄 요약**: 커서는 DB-API 그대로다 (`execute` → `fetchone/fetchmany/fetchall`/iterate). 바인딩은 기본 `pyformat`(`%s`, `%(name)s`) 이고 **클라이언트가 문자열로 끼워 넣어** 보내며, 모듈 전역 `paramstyle = "qmark"` 로 바꾸면 `?` 를 서버 측 바인딩으로 보낸다. `description` 에 Snowflake 타입 코드가, `sfqid` 에 query id 가 온다.

이 장의 테스트는 fakesnow 의 가짜 커서가 아니라 **진짜 커넥터 코드** 가 돌도록 fakesnow HTTP 서버에 붙였다 (`conftest.server_conn`). 가짜 커서는 iterable 이 아니고 pandas 변환도 달라서 커넥터 동작을 검증하기엔 부족했다.

## 핵심 개념
- **execute 는 커서를 돌려준다**: `cur.execute(sql).fetchone()` 체이닝. `fetchmany(n)` 은 남은 것에서 n 개, 다 읽으면 `fetchone()` 은 `None`, `fetchall()` 은 `[]`. 커서 자체가 iterable 이라 `for row in cur` 가 된다.
- **description**: `ResultMetadata(name, type_code, display_size, internal_size, precision, scale, is_nullable)`. `type_code` 는 정수이고 `snowflake.connector.constants.FIELD_ID_TO_NAME` 으로 이름을 얻는다. NUMBER/INT/DECIMAL 은 전부 `FIXED`(0) 이며 `precision/scale` 로 구분한다 (`INT` → 38,0). VARCHAR 는 `TEXT`(2), `TIMESTAMP_NTZ`(8) 의 scale 9 는 나노초 정밀도. 열 이름은 식별자 규칙대로 대문자 (01장).
- **rowcount / sfqid**: DML 은 영향 받은 행 수, SELECT 는 결과 행 수. `sfqid` 는 문장마다 새로 발급되는 query id (실 계정에선 `QUERY_HISTORY` 와 결과 캐시의 키, 12장).
- **바인딩 두 방식**:
  - `pyformat`(기본): `%s`/`%(name)s`. 커넥터가 Python 값을 SQL 리터럴로 바꿔 문자열에 끼운 뒤 보낸다 (client-side). `Decimal`, `datetime`, `None` 등을 알아서 리터럴로 만들고 따옴표를 이스케이프한다. `IN (%s, %s)` 처럼 자리를 여러 개 두면 된다.
  - `qmark`/`numeric`: `?`/`:1`. 값을 문장과 **따로** 보내 서버가 바인딩한다 (server-side). `snowflake.connector.paramstyle = "qmark"` 는 **모듈 전역** 이고 그 뒤에 만든 연결부터 적용된다. 대량 `executemany` 는 server-side 바인딩이 빠르다.
- **executemany**: 파라미터 목록만큼 실행하고 `rowcount` 는 합계. INSERT 는 커넥터가 하나의 다중 VALUES 문으로 묶어 보낸다 (pyformat).
- **execute_string**: 세미콜론으로 나눠 차례로 실행하고 커서 리스트를 돌려준다. 스크립트 파일 실행용.
- **DictCursor**: `conn.cursor(DictCursor)` 는 행을 `{"ID": 1, "NAME": "a"}` 로 준다.
- **pandas**: `fetch_pandas_all()` 은 Arrow 결과를 DataFrame 으로. `NUMBER(38,0)` 은 `int64`, `TIMESTAMP_NTZ` 는 `datetime64[ns]`, scale 이 있는 NUMBER 는 `Decimal` object 열 (NULL 은 NaN). `get_result_batches()` 는 결과를 청크 단위로 돌려줘 큰 결과를 병렬/순차로 `to_pandas()` 할 수 있다 (각 배치에 `rowcount`).

## 실습 순서
```bash
cd snowflake && uv run pytest tests/test_02_cursor.py -v
uv run python -c "
import fakesnow, snowflake.connector
from snowflake.connector.constants import FIELD_ID_TO_NAME
with fakesnow.server() as kw:
    c = snowflake.connector.connect(**kw, database='D', schema='S')
    cur = c.cursor().execute('select 1 as n, %s as s, 1.5::number(5,2) as d', ('x',))
    print([(d.name, FIELD_ID_TO_NAME[d.type_code], d.precision, d.scale) for d in cur.description], cur.fetchall())"
```

## 헷갈렸던 점 / 함정
- `pyformat` 에서 `?` 는 바인딩 자리가 아니다. 파라미터를 주면 Python `%` 포매팅이 실패해 **`TypeError: not all arguments converted`** (ProgrammingError 가 아님), 파라미터 없이 보내면 `?` 가 그대로 서버로 가 SQL 에러.
- `paramstyle` 은 커서/연결 속성이 아니라 `snowflake.connector.paramstyle` 모듈 전역이다. 바꾸면 그 프로세스의 **모든 새 연결** 이 영향을 받는다. 라이브러리 안에서 바꾸면 안 되고, 바꿨으면 되돌린다.
- `executemany` 의 pyformat INSERT 는 커넥터가 `INSERT ... VALUES (...), (...)` 로 다시 쓴다. SELECT/UPDATE 는 건건이 실행된다.
- `fetch_pandas_all()` 은 Arrow 결과 포맷이 필요하다 (커넥터 `[pandas]` extra, 세션 파라미터 `PYTHON_CONNECTOR_QUERY_RESULT_FORMAT=ARROW` 기본). fakesnow 서버도 Arrow 로 돌려준다.
- fakesnow 기준: in-process patch 의 `FakeSnowflakeCursor` 는 iterable 이 아니고 `TIMESTAMP_NTZ` 가 `datetime64[us]` 로 온다. 커서 동작은 서버 모드로 검증한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `pyformat` 모드에서 `?` 에 파라미터를 주면 `ProgrammingError` 가 난다.
  **실제**: 커넥터가 `command % params` 를 하므로 `TypeError: not all arguments converted during string formatting`. 바인딩이 클라이언트 문자열 포매팅이라는 증거. (`test_default_paramstyle_is_pyformat`)
- **오해**: fakesnow in-process patch 로도 커서 API 전부를 검증할 수 있다.
  **실제**: 가짜 커서는 `for row in cur` 가 안 되고(`not iterable`), 닫힌 커서에 `execute` 해도 에러가 없고, pandas 타임스탬프 단위가 다르다. 진짜 커넥터가 도는 서버 모드로 바꿨다. (모듈 전체가 `server_cur` 로 통과)
- 맞은 예측: 기본 `paramstyle == "pyformat"`, `qmark` 는 모듈 전역, `type_code` 0=FIXED/2=TEXT, DML `rowcount`, `execute()` 체이닝, `DictCursor`, `executemany` 합계 rowcount.

## 스스로 답해볼 질문
1. 사용자 입력을 `f"... where name = '{x}'"` 로 끼우는 것과 `%s` 바인딩의 차이는? `%s` 바인딩은 SQL 인젝션을 막나?
2. 1억 행을 `executemany` 로 넣는 게 왜 나쁜가? 대신 무엇을 쓰나? (04장 스테이지/COPY)
3. `get_result_batches()` 가 `fetchall()` 보다 유리한 상황은?

## 대응 테스트
- [tests/test_02_cursor.py](../tests/test_02_cursor.py)

## 참고
- 커서 API (`execute`, `description`, `sfqid`, `fetch_pandas_all`, `get_result_batches`): https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api#object-cursor
- 바인딩 (`pyformat`/`qmark`, client-side vs server-side): https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-example#binding-data
- `executemany` 와 bulk insert: https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-example#binding-data-in-bulk
- pandas 연동: https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-pandas
- 타입 코드 (`FIELD_ID_TO_NAME`): https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api#type-codes
