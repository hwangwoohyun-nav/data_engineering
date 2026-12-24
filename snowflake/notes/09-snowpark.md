# 09. Snowpark DataFrame API

**한 줄 요약**: Snowpark 는 커넥터 위에서 **SQL 을 생성하는 DataFrame API** 다. 변환(`filter/select/join/group_by`)은 SQL 문자열만 쌓고(`.queries`), 액션(`collect/count/to_pandas/save_as_table`)이 그 SQL 을 서버로 보낸다. 계산은 전부 Snowflake(여기선 fakesnow) 에서 일어난다. `local_testing=True` 면 서버 없이 Python 안에서 흉내낸다.

## 핵심 개념
- **Session**: `Session.builder.configs({...connect 인자...}).create()`. 안에 02장의 `SnowflakeConnection` 이 있다 (`session.connection`). `session.sql("...")` 도 DataFrame 을 돌려주며 lazy. `get_current_database()` 는 `'"LEARN_09"'` 처럼 **따옴표 친 식별자** 를 돌려준다.
- **Lazy**: `session.table("o").filter(col("amt") > 15).select("id", "cust")` 의 `.queries["queries"]` 는 `['SELECT "ID", "CUST" FROM o WHERE ("AMT" > 15 :: INT)']`. `query_history()` 컨텍스트로 보면 변환 단계엔 쿼리가 0개, `collect()` 때 1개. 변환이 겹치면 서브쿼리로 감싼다 (`FROM ( SELECT * FROM o) GROUP BY ...`).
- **식별자**: `col("cust")` 와 `col("CUST")` 는 같은 `"CUST"` 다 (01장 규칙). 소문자 열을 쓰려면 `col('"cust"')`. `Row` 는 `row["CUST"]`, `row.CUST`, `row.as_dict()`.
- **schema**: `NUMBER(38,0)` → `LongType`, `NUMBER(10,2)` → `DecimalType(10,2)`, `VARCHAR` → `StringType`. `to_pandas()` 는 커넥터의 `fetch_pandas_all` (int64/Decimal object).
- **변환**: `select/filter(where)/sort/limit/distinct/with_column/drop/rename`, `when(...).otherwise(...)`, `group_by().agg(sum_("amt").alias("total"), count("*"))`, `join(other, "cust")`(USING) / `join(other, expr)`, `union`(= UNION, 중복 제거) vs `union_all`, `pivot`, `sql_expr("raw sql")`.
- **쓰기**: `df.write.save_as_table("t", mode="overwrite"|"append"|"errorifexists"|"ignore")`, `.mode("append")` 체이닝, `table_type="temporary"|"transient"`. 결과는 커넥터로도 바로 보인다 (같은 DB).
- **create_dataframe**: 로컬 리스트/pandas 를 DataFrame 으로. 작은 데이터는 `SELECT ... FROM VALUES (?, ?)` + **서버측(qmark) 바인딩**, 큰 데이터는 임시 테이블에 `write_pandas`. fakesnow 는 qmark 를 못 받아 실패하므로 `session.sql("select * from values ...")` 로 우회했다.
- **로컬 테스트 프레임워크**: `Session.builder.config("local_testing", True).create()`. 서버/계정 없이 `create_dataframe → filter/group_by → collect` 가 Python 안에서 돈다. SQL 을 만들지 않고 (`queries` 가 `MOCK_TEST_FAKE_QUERY()`), `session.sql` 은 `NotImplementedError`. 비즈니스 로직 단위 테스트용이지 SQL 호환성 검증용이 아니다 — 그건 fakesnow 몫.

## 실습 순서
```bash
cd snowflake && uv run pytest tests/test_09_snowpark.py -v
uv run python -c "
import fakesnow, snowflake.connector
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, sum as sum_
with fakesnow.server() as kw:
    snowflake.connector.connect(**kw, database='D', schema='S').cursor().execute(\"create table o as select * from values (1,'ann',10),(2,'bob',20) as t(id, cust, amt)\")
    s = Session.builder.configs({**kw, 'database': 'D', 'schema': 'S'}).create()
    df = s.table('o').group_by('cust').agg(sum_('amt').alias('total'))
    print(df.queries['queries']); print(df.collect()); s.connection.close()"
```

## 헷갈렸던 점 / 함정
- `session.close()` 는 `SYSTEM$CANCEL_ALL_QUERIES` 를 부른다. fakesnow 에 없어서 테스트는 `session.connection.close()` 로 닫았다.
- `union()` 은 SQL `UNION` 이라 중복을 지운다. pandas `concat` 느낌으로 쓰면 행이 사라진다. `union_all()`.
- `df.join(other, expr)` 처럼 양쪽에 같은 열 이름이 있으면 Snowpark 가 `"l_xxx_CUST"` 같은 접두어 별칭을 붙인다. fakesnow 는 이 SQL 을 못 돌려 테스트는 `join(other, "cust")` 만 썼다. 실 계정에서는 된다.
- `.queries` 는 디버깅의 기본이다. 느린 DataFrame 은 그 SQL 을 그대로 `EXPLAIN` 하면 된다.
- fakesnow 기준 차이: `create_dataframe`·`udf.register`(RESULT_SCAN 사용)·`get_current_warehouse()`·`session.close()` 실패, in-process patch 로는 아예 Session 을 못 만든다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `get_current_database()` 는 `LEARN_09` 를 돌려준다.
  **실제**: `"LEARN_09"` (따옴표 포함 문자열). SQL 에 바로 끼워 넣으라고 그렇게 준다. (`test_session_wraps_a_connector_connection`)
- 맞은 예측: 변환은 lazy 이고 액션 때 한 번 보냄, `col("cust")` → `CUST`, schema 타입 매핑, `create_dataframe` 은 qmark 라 fakesnow 실패, 로컬 테스트 모드는 `session.sql` 불가.

## 스스로 답해볼 질문
1. Spark DataFrame 과 Snowpark DataFrame 의 가장 큰 차이는? 실행은 어디서 일어나고, `collect()` 가 위험한 이유는 같은가?
2. 1000만 행 pandas DataFrame 을 `create_dataframe` 으로 올리면 내부에서 무슨 일이 생기나? (04장 `write_pandas`)
3. 로컬 테스트 프레임워크로 통과한 변환이 실 서버에서 깨질 수 있는 경우는?

## 대응 테스트
- [tests/test_09_snowpark.py](../tests/test_09_snowpark.py)

## 참고
- Snowpark Python 개요/세션: https://docs.snowflake.com/en/developer-guide/snowpark/python/creating-session
- DataFrame 다루기 (lazy, 액션): https://docs.snowflake.com/en/developer-guide/snowpark/python/working-with-dataframes
- `DataFrame.queries`: https://docs.snowflake.com/en/developer-guide/snowpark/reference/python/latest/snowpark/api/snowflake.snowpark.DataFrame.queries
- `DataFrameWriter.save_as_table`: https://docs.snowflake.com/en/developer-guide/snowpark/reference/python/latest/snowpark/api/snowflake.snowpark.DataFrameWriter.save_as_table
- 로컬 테스트 프레임워크: https://docs.snowflake.com/en/developer-guide/snowpark/python/testing-locally
