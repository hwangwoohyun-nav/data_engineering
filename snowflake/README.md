# Snowflake

한 줄 요약: 스토리지(마이크로 파티션)·컴퓨트(가상 웨어하우스)·서비스(메타데이터)가 분리된 클라우드 데이터 웨어하우스. **계정 없이 로컬에서 재현 가능한 것부터** 배운다. 클라이언트(Python 커넥터·Snowpark·Snowflake CLI·dbt-snowflake)는 진짜를 쓰고, 서버는 [fakesnow](https://github.com/tekumara/fakesnow)(DuckDB 위에 Snowflake SQL 방언과 REST 프로토콜을 흉내내는 에뮬레이터)로 대신한다. 에뮬레이터가 못 하는 것(웨어하우스·Time Travel·Stream/Task·RBAC)은 마지막 장에서 실 계정으로 돌리며, `.env`(`.env.example` 참고) 가 없으면 skip 된다.

- 버전: snowflake-connector-python 4.8.1, snowflake-snowpark-python 1.60.0, fakesnow 0.14.2 (DuckDB 2.0.1 + sqlglot 30.41), dbt-snowflake 1.12.6 (dbt-core 1.12.8), Snowflake CLI 3.36.0 (`pyproject.toml`, uv.lock 으로 고정), Python 3.12
  - 커넥터를 4.x 로 둔 이유: Snowpark 1.60 이 `snowflake-connector-python<5` 를 요구한다. snowflake-sqlalchemy 2.x 는 반대로 커넥터 5.x 를 요구해 이 주제에서 뺐다.
- 설치/실행: `uv sync && uv run pytest`
  - Snowflake CLI 는 의존성을 전부 `==` 로 고정해 프로젝트 venv 와 충돌하므로 따로 설치한다: `uv tool install snowflake-cli==3.36.0` (`snow` 가 PATH 에 없으면 CLI 장은 skip).
  - 12장은 실 계정이 필요하다. 30일 trial 로도 된다. `.env` 가 없으면 skip. **운영 계정에는 절대 돌리지 않는다.**
- 공식 문서: https://docs.snowflake.com/ , Python 커넥터 https://docs.snowflake.com/en/developer-guide/python-connector/python-connector , Snowpark https://docs.snowflake.com/en/developer-guide/snowpark/python/index , CLI https://docs.snowflake.com/en/developer-guide/snowflake-cli/index , fakesnow https://github.com/tekumara/fakesnow

## 목차

네 묶음으로 간다. **클라이언트 기본** (00~03: 환경, 연결/세션 컨텍스트, 커서/바인딩, 타입) → **데이터 넣고 꺼내기** (04~06: 스테이지/COPY, 반정형, SQL 방언) → **객체와 변경** (07~08: 테이블 종류/메타데이터, DML/트랜잭션) → **바깥과 연결** (09~12: Snowpark, CLI/REST, dbt, 실 계정 전용 기능).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경: 커넥터, CLI, fakesnow](notes/00-setup.md) | 고정 버전, 계정 없이 `connect()` 가 실패하는 모양(로그인 요청은 HTTP POST), fakesnow 의 두 모드(in-process patch / HTTP 서버), `.env` 로 실 계정 전환 | 계정 없이 무엇까지 되나? | ✅ |
| 01 | [연결과 세션 컨텍스트](notes/01-connection.md) | `connect()` 파라미터(account/user/database/schema/warehouse/role), `connections.toml` 과 `SNOWFLAKE_HOME`/`SNOWFLAKE_DEFAULT_CONNECTION_NAME`, `USE` 와 `CURRENT_*()`, 3단계 이름 `db.schema.obj`, 따옴표 없는 식별자는 대문자 | 소문자로 만든 테이블을 왜 못 찾나? | ✅ |
| 02 | [커서와 결과](notes/02-cursor.md) | `execute`/`fetchone`/`fetchmany`/`fetchall`, `description`(type_code/precision/scale), `rowcount`/`sfqid`, 바인딩은 `pyformat`(`%s`) 기본·`qmark` 전환, `executemany`, `execute_string`, `fetch_pandas_all`/`get_result_batches` | `?` 바인딩이 왜 안 먹나? | ✅ |
| 03 | [데이터 타입](notes/03-types.md) | `NUMBER(38,0)` 이 기본 정수·`INT` 는 별칭, scale 이 있으면 Python `Decimal`, `FLOAT`, `VARCHAR` 길이와 기본 16MB, `TIMESTAMP_NTZ/LTZ/TZ`, `DATE`/`TIME`, `BOOLEAN`, `BINARY`, `::` 와 `TRY_CAST`, `DESCRIBE` vs `information_schema` 의 타입명 | `INT` 열에서 정수가 `Decimal` 로 오는 때는? | ✅ |
| 04 | [스테이지와 COPY INTO](notes/04-stages-copy.md) | 내부 스테이지 세 종류(named `@st`, table `@%t`, user `@~`), `PUT` 과 `auto_compress`, `LIST`, 파일 포맷(CSV/JSON/PARQUET, 명명된 `FILE FORMAT`), `COPY INTO` 의 로드 이력(같은 파일은 다시 안 읽음, `FORCE`), `write_pandas` = PUT+COPY | 같은 파일을 두 번 COPY 하면 몇 행 늘어나나? | ✅ |
| 05 | [반정형 데이터](notes/05-semi-structured.md) | `VARIANT`/`OBJECT`/`ARRAY`, `PARSE_JSON`, `col:a.b[0]` 경로와 `::` 캐스트, `LATERAL FLATTEN`, `OBJECT_CONSTRUCT`/`ARRAY_AGG`/`TO_JSON`, JSON 파일 COPY, `TYPEOF` | 경로 결과는 왜 문자열이 아니라 VARIANT 인가? | ✅ |
| 06 | [Snowflake SQL 방언](notes/06-sql-dialect.md) | `QUALIFY`, `SELECT * EXCLUDE/RENAME`, `IFF`/`NVL`/`DECODE`, `DATEADD`/`DATEDIFF`/`DATE_TRUNC`/`LAST_DAY`, `LISTAGG`, `ILIKE`, `SAMPLE`, `PIVOT`, `GROUP BY ALL`, window 함수, `TOP` | 표준 SQL 과 어디가 다른가? | ✅ |
| 07 | [테이블 종류와 메타데이터](notes/07-tables-metadata.md) | permanent/transient/temporary 와 `table_type`, CTAS, `CREATE OR REPLACE`/`IF NOT EXISTS`, `CLONE`(복제 뒤 독립), `ALTER TABLE` add/drop/rename, `COMMENT`, `DESCRIBE`/`SHOW`/`information_schema`, VIEW, SQL UDF | temporary 테이블은 다른 연결에서 보이나? | ✅ |
| 08 | [DML 과 트랜잭션](notes/08-dml-transactions.md) | `INSERT`/`UPDATE`/`DELETE`/`MERGE`(matched/not matched/delete), `TRUNCATE`, autocommit 기본 on, `BEGIN`/`COMMIT`/`ROLLBACK`, `conn.autocommit(False)` + `commit()`/`rollback()`, 다른 연결에서 보이는 시점 | MERGE 는 몇 행을 바꿨다고 알려주나? | ✅ |
| 09 | [Snowpark DataFrame API](notes/09-snowpark.md) | `Session.builder`, 지연 평가와 `.queries`(DataFrame → SQL), `table`/`select`/`filter`/`join`/`group_by`, `collect`/`to_pandas`/`count`, `write.save_as_table`, `session.sql`, 로컬 테스트 프레임워크(`local_testing=True`) 와 fakesnow 서버의 차이 | DataFrame 메서드는 언제 쿼리를 보내나? | ✅ |
| 10 | [Snowflake CLI 와 REST API](notes/10-cli-rest.md) | fakesnow HTTP 서버에 `snow` 연결(`config.toml`, `protocol=http`), `snow sql -q/-f`, `--format json`, `snow object list`, `snow connection test`, SQL REST API v2 (`POST /api/v2/statements`) 를 `requests` 로 | CLI 와 커넥터는 같은 프로토콜을 쓰나? | ✅ |
| 11 | [dbt-snowflake 연계](notes/11-dbt.md) | `profiles.yml`(host/port/protocol 로 에뮬레이터 지정), `dbt run` 이 만드는 `transient` 테이블, Snowflake 전용 모델 설정(`transient`, `cluster_by`, `query_tag`), incremental `merge` 전략 (dbt 주제와 연결) | dbt 가 Snowflake 에 보내는 SQL 은 무엇인가? | ✅ |
| 12 | [실 계정 전용 기능 (계정 필요)](notes/12-real-account.md) | 가상 웨어하우스(크기/`AUTO_SUSPEND`/`RESUME`, `SHOW WAREHOUSES`), Time Travel(`AT(OFFSET)`/`BEFORE(STATEMENT)`, `UNDROP`), zero-copy clone, Stream/Task, Dynamic Table, RBAC(`CREATE ROLE`/`GRANT`/`USE ROLE`), `QUERY_HISTORY`/결과 캐시 — `.env` 없으면 skip | 에뮬레이터가 못 하는 것은 실 서비스에서 어떻게 동작하나? | ⏸ 테스트 작성, `.env` 없어 미검증 |

## fakesnow 로 되는 것 / 안 되는 것 (0.14.2, 00~11장에서 확인)

- 된다: DDL/DML, `MERGE`, 바인딩(`pyformat`), `write_pandas`, `fetch_pandas_all`, 내부 스테이지 `PUT`/`LIST`/`COPY INTO`, VARIANT/`FLATTEN`, `QUALIFY`/`EXCLUDE`, `SHOW`/`DESCRIBE`/`information_schema`, `CLONE`, transient/temporary, `BEGIN`/`ROLLBACK`, SQL UDF, HTTP 서버(커넥터·CLI·dbt·SQL API v2 가 그대로 붙는다).
- 안 된다: `CREATE WAREHOUSE`(USE 는 no-op), Time Travel(`AT(OFFSET)`), `UNDROP`, Stream/Task, `CREATE ROLE`/`GRANT`, 저장 프로시저, `qmark` 바인딩(그래서 Snowpark `create_dataframe` 도 실패), `LAST_QUERY_ID`/`RESULT_SCAN`/`QUERY_HISTORY`, `GET_DDL`, `ALTER SESSION SET`. `NUMBER(38,0)` 은 DuckDB BIGINT 라 19자리를 넘으면 에러.
- fakesnow 는 Snowflake 보다 **관대한** 방언이다. fakesnow 에서 되는 쿼리가 Snowflake 에서 안 될 수 있다. 노트에는 공식 문서와 대조해 확인한 것만 쓴다.

## 노트

| 번호 | 노트 | 테스트 |
|---|---|---|
| 00 | [환경: 커넥터, CLI, fakesnow](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [연결과 세션 컨텍스트](notes/01-connection.md) | [test_01_connection.py](tests/test_01_connection.py) |
| 02 | [커서와 결과](notes/02-cursor.md) | [test_02_cursor.py](tests/test_02_cursor.py) (fakesnow 서버 + 진짜 커넥터) |
| 03 | [데이터 타입](notes/03-types.md) | [test_03_types.py](tests/test_03_types.py) (fakesnow 서버) |
| 04 | [스테이지와 COPY INTO](notes/04-stages-copy.md) | [test_04_stages_copy.py](tests/test_04_stages_copy.py) (fakesnow 서버) |
| 05 | [반정형 데이터](notes/05-semi-structured.md) | [test_05_semi_structured.py](tests/test_05_semi_structured.py) (fakesnow 서버) |
| 06 | [Snowflake SQL 방언](notes/06-sql-dialect.md) | [test_06_sql_dialect.py](tests/test_06_sql_dialect.py) (fakesnow 서버) |
| 07 | [테이블 종류와 메타데이터](notes/07-tables-metadata.md) | [test_07_tables_metadata.py](tests/test_07_tables_metadata.py) (fakesnow 서버) |
| 08 | [DML 과 트랜잭션](notes/08-dml-transactions.md) | [test_08_dml_transactions.py](tests/test_08_dml_transactions.py) (fakesnow 서버, 연결 2개) |
| 09 | [Snowpark DataFrame API](notes/09-snowpark.md) | [test_09_snowpark.py](tests/test_09_snowpark.py) (fakesnow 서버 + 로컬 테스트 모드) |
| 10 | [Snowflake CLI 와 REST API](notes/10-cli-rest.md) | [test_10_cli_rest.py](tests/test_10_cli_rest.py) (fakesnow 서버, `snow` 없으면 CLI 부분 skip) |
| 11 | [dbt-snowflake 연계](notes/11-dbt.md) | [test_11_dbt.py](tests/test_11_dbt.py) (fakesnow 서버, `dbt_project/`) |
| 12 | [실 계정 전용 기능 (계정 필요)](notes/12-real-account.md) | [test_12_real_account.py](tests/test_12_real_account.py) (`.env` 없으면 skip, 미검증) |
