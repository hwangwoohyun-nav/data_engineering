# 03. Table API & SQL: TableEnvironment, 커넥터 DDL, DataStream 변환, 동적 테이블과 changelog

**한 줄 요약**: Table/SQL 은 "테이블" 을 흐르는 changelog 로 본다. 스트리밍 모드에서 집계 결과는 INSERT 한 줄이 아니라 `+I / -U / +U` 가 이어지는 변경 로그이고, 이를 받을 수 있는 싱크(또는 `to_changelog_stream`)에만 보낼 수 있다.

## 핵심 개념
- **TableEnvironment**: `TableEnvironment.create(EnvironmentSettings.in_batch_mode() | in_streaming_mode())`. DataStream 과 섞으려면 `StreamTableEnvironment.create(env)` — env 의 실행 모드(BATCH/STREAMING)를 그대로 따른다.
- **테이블 만들기**: `from_elements(data, [cols])`, `from_path("name")`, `sql_query("SELECT …")`, `from_data_stream(ds, …)`. 이름을 붙이려면 `create_temporary_view`. `list_temporary_tables()`, 기본 카탈로그/DB 는 `default_catalog.default_database`.
- **Table API 와 SQL 은 같은 플래너**: `t.group_by(col("k")).select(col("k"), col("id").sum.alias("s"))` 와 `SELECT k, SUM(id) s FROM t GROUP BY k` 는 같은 계획·같은 결과. `explain()` 으로 AST → Optimized Physical Plan → Execution Plan 을 본다.
- **결과 가져오기**: `t.execute().collect()` 는 `Row` iterator, `t.to_pandas()`. 각 Row 는 `get_row_kind()` 로 `INSERT / UPDATE_BEFORE / UPDATE_AFTER / DELETE` 를 알 수 있다.
- **동적 테이블(changelog)**: 스트리밍 모드에서 `GROUP BY` 집계는 입력이 올 때마다 `+I(a,1), +I(b,2), -U(a,1), +U(a,4)` 처럼 갱신을 내보낸다. 필터/프로젝션만 있는 append-only 쿼리는 INSERT 만 낸다. 배치 모드는 최종값 INSERT 만.
- **커넥터 DDL**: `CREATE [TEMPORARY] TABLE name (cols) WITH ('connector'='…', …)`.
  - `datagen`: 테스트용 생성기. `number-of-rows` 를 주면 유한, `fields.<col>.kind='sequence'` 로 결정적 값.
  - `filesystem` + `format`(csv/json/parquet…): 경로에 `part-<uuid>-task-N-file-M` 파일로 쓴다. 읽을 때도 같은 DDL.
  - `print`: 표준출력 싱크. DDL 의 `execute_sql` 결과는 `Row('OK')` 하나.
- **INSERT 는 비동기**: `execute_sql("INSERT INTO …")`/`table.execute_insert("sink")` 는 잡을 제출하고 `TableResult` 를 바로 돌려준다 (`get_job_client()` 있음). 파일이 다 써졌는지 보장하려면 `.wait()`.
- **DataStream → Table**: `st.from_data_stream(ds)` 는 **타입 정보가 있어야** 컬럼이 된다. `TUPLE` → `f0, f1`, `ROW_NAMED` → 이름 그대로. `col("f0").alias("id")` 로 이름을 바꾼다. 타입 없는(pickled) 스트림은 `f0: RAW(...)` 한 컬럼으로 들어와 SQL 로 다룰 수 없다.
- **Table → DataStream**: `to_data_stream(t)` 는 append-only 테이블만. 집계처럼 갱신을 내는 테이블은 `doesn't support consuming update changes` 로 거부되고 `to_changelog_stream(t)` 를 써야 한다 (RowKind 가 붙은 Row 스트림).
- **타입 추론**: Python `int` 는 `BIGINT`, `str` 은 `STRING`. 싱크 DDL 을 `INT` 로 만들면 `Column types of query result and sink … do not match` (암묵적 축소 변환 없음). 컬럼명/타입을 맞추거나 `CAST` 한다.

## 헷갈렸던 점 / 함정
- `from_data_stream` 으로 만든 `TUPLE` 테이블의 `f0` 는 `INT NOT NULL` 로 잡힌다 (tuple 필드는 null 불가). 다른 테이블과 UNION 할 때 nullability 가 걸릴 수 있다.
- `to_data_stream` 의 타입은 `ExternalTypeInfo<RowTypeInfo(...)>` 이고 계산 컬럼 이름은 `_c0` 처럼 붙는다. 뒤에서 쓰려면 alias 를 달아 둔다.
- `pyflink.util.exceptions.TableException` 은 Java `TableException` 을 감싼 Python 예외지만, `ValidationException` 은 감싸지 않아 `Py4JJavaError` 로 온다. 테스트에서 `pytest.raises` 타입이 다르다.
- `execute_sql` 로 INSERT 하고 `wait()` 없이 바로 디렉터리를 읽으면 파일이 없을 수 있다. 배치라도 비동기다.

## 오해 → 실제
- **오해**: 스트리밍 모드에서도 `GROUP BY` 결과를 `collect()` 하면 키별 최종 한 줄씩 나온다.
  **실제**: `+I(a,1) +I(b,2) -U(a,1) +U(a,4)` 네 줄. 배치 모드가 `(a,4),(b,2)` 두 줄. (`test_streaming_aggregate_is_a_changelog_but_batch_is_final_only`)
- **오해**: 타입 정보 없는 DataStream 도 `from_data_stream` 하면 튜플 원소가 컬럼으로 풀린다.
  **실제**: `f0: RAW` 한 컬럼에 튜플이 통째로 들어간다. 02장의 "Java 쪽으로 넘길 때 타입이 필요하다" 가 바로 이 경우. (`test_datastream_to_table_needs_type_info`)
- **오해**: `to_data_stream` 은 어떤 Table 이든 바꿔 준다.
  **실제**: 집계 테이블은 `TableException: … doesn't support consuming update changes`. `to_changelog_stream` 이 필요하다. (`test_table_to_datastream_append_only_vs_changelog`)
- **오해**: Python `int` 로 만든 컬럼은 `INT` 싱크에 그대로 들어간다.
  **실제**: `BIGINT` 로 추론되어 `INT` 싱크와 타입 불일치 에러. (`test_python_int_becomes_bigint_and_sink_schema_must_match`)
- **오해**: 배치 모드의 `INSERT INTO` 는 `execute_sql` 이 끝나면 파일이 다 써져 있다.
  **실제**: `TableResult` 를 바로 돌려주고 잡은 뒤에서 돈다. `.wait()` 가 필요하다. (`test_insert_is_async_and_filesystem_roundtrip`)

## 스스로 답해볼 질문
1. `-U/+U` 대신 `+U` 만 보내도 되는 싱크는 어떤 조건을 갖춰야 하나? (upsert 싱크, primary key)
2. `from_elements` 로 만든 테이블은 스트리밍 모드에서도 유한하다. 그러면 "유한 입력의 스트리밍 집계" 와 "배치 집계" 의 결과 차이는 왜 생기나? (01장 STREAMING vs BATCH)
3. 같은 SQL 을 배치로 돌렸을 때 플래너가 고르는 조인/집계 전략은 스트리밍과 어떻게 다른가? `explain()` 으로 비교해 보자.

## 대응 테스트
- [tests/test_03_table_sql.py](../tests/test_03_table_sql.py)

## 참고
- Table API 개념 / 공통 API: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/common/
- 동적 테이블과 changelog: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/concepts/dynamic_tables/
- DataStream API 연동 (from_data_stream / to_changelog_stream): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/data_stream_api/
- PyFlink Table API 튜토리얼 / 연동: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/table/intro_to_table_api/
- datagen 커넥터: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/connectors/table/datagen/
- filesystem 커넥터: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/connectors/table/filesystem/
- SQL INSERT: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/sql/insert/
