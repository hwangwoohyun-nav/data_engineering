# 06. Python/Arrow 통합과 연결 모델

**한 줄 요약**: DuckDB 와 Python 사이의 경계는 **Arrow** 다. pandas/polars/Arrow 객체는 지역 변수 이름으로 FROM 에 들어오고(replacement scan, 숫자 열은 zero-copy), 나갈 때는 2.0 부터 `.arrow()` 가 **스트리밍 `RecordBatchReader`** 를 돌려준다(다 읽기 전엔 연결이 잠긴다). 50M 정수를 꺼내면 Arrow/polars 는 수십 ms, pandas 는 1 s 가 넘는다. 연결은 프로세스 안에선 `cursor()` 로 MVCC 트랜잭션을 나눠 갖고, 프로세스 사이에선 **파일 잠금** 으로 writer 하나 또는 reader 여럿만 허용한다.

## 핵심 개념

### 들어오는 길 (`test_replacement_scan_sources_and_register`, `test_arrow_in_is_lazy_and_pandas_numeric_is_zero_copy`)
- FROM 에 쓸 수 있는 것: `pd.DataFrame`, `pl.DataFrame`, **`pl.LazyFrame`**(필터까지 평가된 결과가 들어온다), `pa.Table`, `pa.RecordBatchReader`. 모두 duckdb 를 호출한 프레임의 지역/전역 변수에서 찾는다. 람다 안에서 바깥 변수를 쓰면(closure) **못 찾는다** — `rel = con.sql(...)` 를 밖에서 만들고 람다에선 `rel.fetchall()` 만 하거나 `register()` 한다.
- `con.register("name", obj)` / `unregister` 는 연결에 이름을 붙이므로 어느 프레임에서도 보인다.
- `from_arrow(reader)` 는 **lazy**: 만들 때 배치를 당기지 않고 `limit(5).fetchall()` 이 첫 배치 하나만 당긴다.
- pandas 숫자 열은 numpy 버퍼를 그대로 읽는다: 50M 행 `sum` 이 수 ms (Arrow 테이블과 같다). 문자열/object 열은 변환이 든다.

### 나가는 길 (`test_arrow_out_is_a_reader_and_blocks_connection_until_drained`, `test_output_conversion_costs`)
| 메서드 | 반환 | 50M 정수 |
|---|---|---|
| `rel.arrow()` | **`pa.RecordBatchReader`**(2.0, 스트리밍) | 즉시 |
| `rel.to_arrow_table()` / `pa.table(rel)`(`__arrow_c_stream__`) | `pa.Table` | ~0.05 s |
| `rel.pl()` | `pl.DataFrame` | ~0.04 s |
| `rel.fetchnumpy()` | `dict[str, ndarray]` | ~0.45 s |
| `rel.df()` | `pd.DataFrame` | ~1.1 s |

- reader 를 들고 있는 동안 같은 연결은 `ResourceInUseException: connection has an open result; drain or destroy it`. `read_all()` 하거나 버린다.
- Arrow 타입 매핑: TIMESTAMP → `timestamp[us]`, VARCHAR → `string`(large 아님), LIST → `list<int32>`, STRUCT → `struct`, DECIMAL(10,2) → `decimal128(10,2)`, DATE → `date32`, INTEGER → `int32`.
- pandas 3 로 나가는 문자열은 `str` dtype(object 아님).

### relational API (`test_relational_api_is_lazy_sql`)
- `con.table("t").filter("i > 10").aggregate("k, count(*) as n", "k").order("k")` 는 SQL 문자열을 조립할 뿐이다(`rel.sql_query()` 로 보면 CTE 로 감싼 SELECT). `columns`/`types` 는 바인딩만 해서 안다. fetch 할 때마다 다시 실행(INSERT 뒤 결과가 바뀐다). `rel.create("name")` 으로 테이블화.
- 표현식 객체: `ColumnExpression("i") * 2`, `ConstantExpression(1).alias("one")`, `FunctionExpression`, `CaseExpression`, `StarExpression`, `LambdaExpression`, `SQLExpression`.
- `con.sql(query, params={...})` 로 relation 에도 파라미터 바인딩.

### 연결과 트랜잭션 (`test_cursor_mvcc_and_write_conflict`)
- `con.cursor()` 는 같은 DB 인스턴스의 새 연결 = 별도 트랜잭션. 한쪽의 커밋 전 INSERT 는 다른 쪽에 안 보인다(스냅샷 격리). 둘이 같은 행을 UPDATE 하면 두 번째가 즉시 `TransactionContext Error: Conflict on update!`(낙관적, 대기 없음). `duckdb_connection_count()` 는 테이블 함수.
- 연결 객체는 스레드 간 공유하지 말고 스레드마다 `cursor()`.

### 프로세스 간 (`test_file_lock_between_processes`)
| 이미 연 쪽 | 다른 프로세스 | 결과 |
|---|---|---|
| writer | read_only | `IO Error: Could not set lock on file ... Conflicting lock is held in <python> (PID …)` |
| writer | writer | 같은 오류 |
| read_only | read_only | OK |
| read_only | writer | 오류 |

- 즉 "한 writer 또는 여러 reader". read_only 연결에서 CREATE 는 `Cannot execute statement of type "CREATE" on database "m" which is attached in read-only mode`. 여러 프로세스가 쓰려면 DuckLake(14장) 나 외부 DB 가 답이다.
- 닫힌 연결은 `ConnectionException: Connection has already been closed`. `with duckdb.connect(...) as c:` 로 닫는다.

## 헷갈렸던 점 / 함정
- `elapsed(lambda: con.sql("... from big"))` 처럼 람다 안에서 바깥 DataFrame 을 쓰면 `Table with name big does not exist`. 00장 함정의 변형이다.
- `.arrow()` 결과를 변수에 두고 잊으면 그 연결의 다음 쿼리가 전부 실패한다. 2.0 에서 `.arrow()` 가 Table 을 돌려주던 1.x 코드를 옮길 때 가장 먼저 걸린다.
- 파일 잠금 오류 메시지에 상대 PID 와 실행 파일이 적혀 있다. 누가 잡고 있는지 바로 안다.

## 오해 → 실제
- **오해**: `rel.arrow()` 는 `pa.Table` 이다.
  **실제**: 2.0 은 `RecordBatchReader` 이고 다 읽기 전엔 연결이 잠긴다. Table 은 `to_arrow_table()` (`test_arrow_out_is_a_reader_and_blocks_connection_until_drained`).
- **오해**: writer 가 열어 둔 파일도 다른 프로세스가 read_only 로는 읽을 수 있다.
  **실제**: writer 가 있으면 read_only 도 잠금 오류다. 동시 읽기는 모두가 read_only 일 때만 (`test_file_lock_between_processes`).
- **오해**: 람다 안에서도 closure 변수는 replacement scan 에 보인다.
  **실제**: 안 보인다 (`test_arrow_in_is_lazy_and_pandas_numeric_is_zero_copy`).
- **오해**: `duckdb_connection_count()` 는 스칼라 함수다.
  **실제**: 테이블 함수라 `FROM` 에 써야 한다.

## 대응 테스트
- [tests/test_06_python_arrow.py](../tests/test_06_python_arrow.py)

## 참고
- Python 데이터 입력(replacement scan/register): https://duckdb.org/docs/stable/clients/python/data_ingestion
- 결과 변환: https://duckdb.org/docs/stable/clients/python/conversion , Arrow 가이드 https://duckdb.org/docs/stable/guides/python/sql_on_arrow , polars https://duckdb.org/docs/stable/guides/python/polars
- relational API/Expression: https://duckdb.org/docs/stable/clients/python/relational_api , https://duckdb.org/docs/stable/clients/python/expression
- 동시성(프로세스/스레드): https://duckdb.org/docs/stable/connect/concurrency , 트랜잭션 https://duckdb.org/docs/stable/sql/statements/transactions
- Python 2.0 마이그레이션: https://duckdb.org/docs/2.0/clients/python/migration.html
