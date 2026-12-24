# 05. Spark SQL 과 카탈로그: temp view, 파라미터 SQL, 테이블

**한 줄 요약**: `spark.sql()` 은 SQL 문자열을 똑같은 DataFrame 계획으로 바꾸므로 둘을 섞어 써도 된다. temp view 는 "계획에 붙인 이름", 테이블은 "카탈로그에 등록된 데이터 위치" 이고, managed 테이블은 `DROP` 하면 데이터도 사라진다.

## 핵심 개념
- **temp view**: `df.createOrReplaceTempView("t")`. 데이터 복사가 아니라 계획에 이름을 붙인 것. 세션 전용이고 `catalog.listTables()` 에 `isTemporary=True`, `database=None` 으로 보인다. `createOrReplaceGlobalTempView` 는 `global_temp.<name>` 으로 접근하고 같은 JVM 의 다른 세션(`spark.newSession()`)에서도 보인다.
- **파일 목록 캐시**: `spark.read.parquet(path)` 는 그 시점의 **파일 목록** 을 계획 안에 들고 있다. 그 뒤 같은 경로에 `append` 하면 새 파일을 모르고, `overwrite` 하면 `FAILED_READ_FILE.FILE_NOT_EXIST`. `REFRESH TABLE <view>` 또는 DataFrame 재생성으로 고친다. `spark.catalog.refreshByPath()` 는 **캐시된 테이블** 용이라 이 경우에는 효과가 없다.
- **파라미터 SQL** (3.4+): `spark.sql(q, args={"min": 5})` 는 `:min` 이름 바인딩, `args=[5, "a"]` 는 `?` 위치 바인딩. 값으로 바인딩되므로 SQL 주입이 안 된다. `spark.sql("SELECT * FROM {df} WHERE x > {lo}", df=df, lo=5)` 처럼 **kwargs 는 `{}` 치환** 이고 DataFrame 자체를 끼울 수 있다. `:name` 에 kwargs 를 쓰면 `UNBOUND_SQL_PARAMETER`.
- **카탈로그**: Hive 없이도 `spark.sql.catalogImplementation=in-memory` 카탈로그가 있다 (세션이 끝나면 메타데이터 소멸, Derby `metastore_db` 안 생김). `spark.catalog.listTables/listColumns/getTable/tableExists/listFunctions`.
- **saveAsTable**: 기본 포맷 parquet, `spark.sql.warehouse.dir/<table>/` 에 쓴다 → **MANAGED**. `option("path", ...)` 를 주면 **EXTERNAL**. `DROP TABLE` 은 managed 면 디렉터리까지 지우고 external 이면 메타데이터만 지운다.
- **DDL/DML**: `CREATE TABLE t (...) USING parquet`, `INSERT INTO`, `INSERT OVERWRITE`, `DESCRIBE t`, `WITH ... AS (CTE)`. 내장 함수는 SQL 과 `F.*` 가 같은 구현(`try_divide`, `date_add`, `array_sort` …).

## 헷갈렸던 점 / 함정
- "temp view 는 lazy 니까 원본이 바뀌면 자동 반영" 은 반만 맞다. 데이터는 다시 읽지만 파일 목록은 고정. 스트리밍이 아닌 배치에서 같은 경로를 다시 읽으려면 `spark.read` 를 다시 부른다.
- 운영에서 "overwrite 한 뒤 FILE_NOT_EXIST" 를 보면 누군가 같은 세션에서 옛 DataFrame/view 를 들고 있는 것.
- `spark.sql(q, v=1)` 은 `:v` 를 채우지 않는다. 이름 파라미터는 반드시 `args=`.
- managed 테이블은 "테이블 지우기 = 데이터 지우기". 원본 파일을 보존해야 하면 external 로 만든다.
- 세션이 끝나면 in-memory 카탈로그의 테이블 메타데이터는 사라진다. 여러 작업이 테이블을 공유하려면 Hive metastore 나 외부 카탈로그(12장 참고).

## 오해 → 실제 (테스트로 확인)
- **오해**: temp view 는 계획이므로 원본 parquet 을 덮어쓰면 다음 조회에 새 데이터가 보인다.
  **실제**: append 는 무시되고 overwrite 는 `FILE_NOT_EXIST` 로 터진다. `REFRESH TABLE` 이 필요하다. (`test_temp_view_is_a_named_plan_not_a_copy`)
- **오해**: `spark.catalog.refreshByPath(path)` 가 이 캐시를 갱신한다.
  **실제**: 효과 없음. `REFRESH TABLE src` 는 효과 있음. (같은 테스트)
- **오해**: `spark.sql("... :item", item="a")` 처럼 kwargs 로 이름 파라미터를 준다.
  **실제**: `UNBOUND_SQL_PARAMETER`. kwargs 는 `{}` 문자열 치환이고 `:name` 은 `args=dict`. (`test_parameterized_sql`)
- (API 착각) DataFrame 은 context manager 가 아니다 (`with spark.sql(...) as x` → TypeError).

## 스스로 답해볼 질문
1. `{df}` 치환과 `:param` 바인딩은 각각 어느 단계(파싱/분석)에서 처리되나? 둘을 섞으면?
2. 같은 세션에서 100개의 temp view 를 만들면 비용은? 어느 시점에 실제 작업이 생기나?
3. Hive metastore 를 붙이면 `saveAsTable` 의 무엇이 달라지고 무엇이 같나?

## 대응 테스트
- [tests/test_05_sql.py](../tests/test_05_sql.py)

## 참고
- Getting Started — SQL, temp view, global temp view: https://spark.apache.org/docs/latest/sql-getting-started.html
- `SparkSession.sql` (args, kwargs): https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.SparkSession.sql.html
- Catalog API: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/catalog.html
- saveAsTable / managed vs external: https://spark.apache.org/docs/latest/sql-data-sources-load-save-functions.html#saving-to-persistent-tables
- REFRESH TABLE: https://spark.apache.org/docs/latest/sql-ref-syntax-aux-cache-refresh-table.html
- CREATE TABLE USING: https://spark.apache.org/docs/latest/sql-ref-syntax-ddl-create-table-datasource.html
- 내장 함수 목록: https://spark.apache.org/docs/latest/sql-ref-functions-builtin.html
