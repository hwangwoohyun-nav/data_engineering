# 14. (선택) dbt-spark 로 같은 프로젝트를 Spark + Delta 로

**한 줄 요약**: 어댑터를 바꾸면 **순수 SQL 모델은 그대로** 돈다 (`orders` 는 한 글자도 안 바꾸고 Spark 에서 성공). 바뀌는 것은 ref 의 이름 규칙(`dbt_spark.orders`, 2단계·따옴표 없음), 어댑터별 매크로(`adapter.dispatch` 가 `default__` 를 고름), 그리고 어댑터 전용 설정(`file_format`)이다. Spark 에서 `incremental_strategy: merge` 는 **Delta(또는 Iceberg/Hudi) 테이블에서만** 되고, dbt-spark 가 만든 Delta 테이블은 delta-rs(`deltalake`) 로도 그대로 읽힌다.

## 핵심 개념
- **profiles.yml 의 spark 타깃**: `type: spark, method: session, host: NA, schema: dbt_spark`. `session` 방식은 같은 프로세스의 PySpark 세션을 `SparkSession.builder.getOrCreate()` 로 **재사용**한다. 그래서 테스트가 먼저 Delta 설정(`spark.sql.extensions`, `spark.sql.catalog.spark_catalog`, `delta.configure_spark_with_delta_pip`)을 넣은 세션을 만들어 두면 dbt 가 그 세션을 쓴다. 운영에서는 `thrift`/`http`/`odbc` 방식으로 클러스터에 붙는다.
- **버전 호환**: pyspark 4.3.0 ↔ delta-spark 4.5.0 (pyspark 4.1~4.3 요구) ↔ dbt-spark 1.11.1. Java 17 필요. 첫 실행은 Delta jar 를 Maven 에서 받는다 (`~/.ivy2`).
- **ref 의 모양**: DuckDB 는 `"learn"."main"."orders"` (3단계, 큰따옴표), Spark 는 `dbt_spark.orders` (2단계, 따옴표 없음). 모델 SQL 에 relation 이름을 직접 쓰지 않고 `ref()` 만 쓰면 이 차이를 모른 채 넘어간다.
- **dispatch**: `now_text()` 는 Spark 에서 `duckdb__` 가 없으니 `default__now_text` (`cast(current_timestamp as varchar)`) 를 고른다. dbt_utils 의 `generate_surrogate_key` 도 Spark 구현(`md5(...)`)으로 바뀐다. 어댑터 전용 함수를 모델에 직접 쓰면 (06장 `strftime`) 그 모델은 이식이 안 된다.
- **file_format**: dbt-spark 의 기본 table 은 `parquet`. `dbt_project.yml` 에 `14_spark: +file_format: delta`, `seeds: +file_format: delta` 를 두면 DuckDB 어댑터는 모르는 키라 무시하고 Spark 만 반영한다. `describe extended` 의 `Provider` 로 확인.
- **merge 는 Delta 전용**: `incremental_strategy: merge` 를 parquet 테이블에 주면 run 단계에서 "merge 는 delta/iceberg/hudi 에서만" 에러. Delta 면 `merge into ... when matched then update set * when not matched then insert *` 가 나간다. seed 도 Delta 로 만들어야 `UPDATE` 로 원본 갱신을 흉내 낼 수 있다 (parquet 테이블은 UPDATE 불가).
- **delta-rs 로 읽기**: 테이블 `Location` 의 `_delta_log` 를 `deltalake.DeltaTable(path)` 로 열면 version 1, 6행, history 가 `["MERGE", "CREATE OR REPLACE TABLE AS SELECT"]`. 포맷이 공통이라 (deltalake 01장) 엔진이 달라도 같은 테이블이다.
- **전역 hook 의 이식성**: 10장의 `on-run-start` 가 DuckDB 문법(`main.` 스키마, `varchar`)이라 Spark 에서 실패한다. `{% if target.type == 'duckdb' %}` 로 가드했다. hook/매크로는 어댑터 의존성이 모델보다 숨어 있기 쉽다.

## 실습 순서
```bash
uv run pytest tests/test_14_spark.py -v          # Java 없으면 skip
# 수동: Delta 설정 없는 세션을 dbt-spark 가 직접 만들므로 delta file_format 모델은 실패한다. 테스트 코드의 세션 생성부를 참고.
```

## 헷갈렸던 점 / 함정
- **`dbt run` 은 seed 를 돌리지 않는다.** `--select +orders` 로 seed 가 선택되어도 run 은 모델만 실행한다. DuckDB 장에서는 늘 `dbt seed` 를 먼저 했기 때문에 못 느꼈고, Spark 에서 `raw_orders` 가 없다고 실패하고서야 알았다. seed/snapshot/test 까지 한 번에 하려면 `dbt build`.
- 어댑터 간 **세션/프로세스 상태**: dbt-duckdb 는 연결을 프로세스에 캐시하고(01장), dbt-spark session 방식은 전역 SparkSession 을 쓴다. 같은 pytest 프로세스에서 두 어댑터를 번갈아 써도 문제는 없었지만, 세션 설정(Delta 확장)은 **처음 만든 쪽**이 정한다.
- Delta 이력의 첫 작업 이름은 `CREATE TABLE AS SELECT` 가 아니라 `CREATE OR REPLACE TABLE AS SELECT` (dbt-spark 의 table materialization DDL).
- Spark 의 `describe extended` 결과는 행(`col_name`, `data_type`)으로 나온다. `Provider`, `Location` 행을 필터해 읽는다.
- in-memory 카탈로그(Hive 없음)로도 dbt-spark 는 동작했다. `dbt_spark` 스키마는 dbt 가 `create schema if not exists` 로 만든다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `dbt run --select +orders` 는 상류 seed 까지 만든다.
  **실제**: 모델만. seed 는 `dbt seed` 또는 `dbt build`. (`test_unchanged_sql_model_runs_on_spark`)
- **오해**: Spark 어댑터도 ref 를 `` `db`.`schema`.`table` `` 로 따옴표 붙여 푼다.
  **실제**: `dbt_spark.raw_orders` 처럼 2단계, 따옴표 없음. (`test_unchanged_sql_model_runs_on_spark`)
- **오해**: merge 전략은 어댑터가 지원하면 어떤 테이블에도 된다.
  **실제**: dbt-spark 는 parquet 테이블이면 run 단계에서 거부한다. (`test_merge_on_a_parquet_table_is_rejected`)

## 스스로 답해볼 질문
1. 모델 30개 중 Spark 로 옮길 수 없는 모델을 자동으로 찾으려면? (`dbt compile --target spark` 를 CI 에서 돌리고 `dbt ls --select result:error --state`)
2. DuckDB 로 개발하고 Spark 로 운영하는 구성이 안전하려면 어떤 테스트가 필요한가? (04장 데이터 테스트를 두 타깃에서, 11장 contract 로 타입 고정)

## 대응 테스트
- [tests/test_14_spark.py](../tests/test_14_spark.py)

## 참고
- dbt-spark 설정 (session/thrift/http/odbc): https://docs.getdbt.com/docs/core/connect-data-platform/spark-setup
- Spark 어댑터 설정 (file_format, incremental_strategy): https://docs.getdbt.com/reference/resource-configs/spark-configs
- delta-spark (PyPI, pyspark 호환 표): https://pypi.org/project/delta-spark/
- Delta Lake 와 Spark 설정: https://docs.delta.io/latest/quick-start.html
- delta-rs 로 읽기: https://delta-io.github.io/delta-rs/usage/loading-table/
