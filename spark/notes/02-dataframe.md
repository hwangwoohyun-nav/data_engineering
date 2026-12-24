# 02. DataFrame 기본: 스키마/타입, Column 표현식, null, ANSI

**한 줄 요약**: DataFrame 은 "스키마가 붙은 불변 테이블 계획" 이다. 컬럼 연산은 `Column` 객체(`F.col`, `F.lit`, `F.when`, `F.expr`)로 조립하고, null 은 3값 논리로 흐르며, Spark 4 는 ANSI 모드가 기본이라 0 나누기·잘못된 캐스트가 조용히 null 이 되지 않고 **예외** 를 낸다.

## 핵심 개념
- **스키마**: `createDataFrame(rows, schema)` 의 schema 는 DDL 문자열(`"name STRING, age INT"`), `StructType`, 또는 컬럼 이름 리스트(타입은 추론). 추론 시 Python `int` → `LongType`, `float` → `DoubleType`, 첫 행이 `None` 이면 뒤 행까지 보고 타입을 정한다. 모든 필드는 `nullable=True`. 선언 타입과 값이 맞지 않으면 생성 시점에 실패한다.
- **select / filter(where) / withColumn / withColumnRenamed / drop**: 전부 새 DataFrame 을 돌려준다. `filter("age >= 30")` 처럼 SQL 문자열도 받는다. `withColumn` 에 기존 이름을 주면 교체. `drop` 에 없는 컬럼을 줘도 에러가 아니다.
- **Column 표현식**: `F.col("age") + 1`, `.alias()`, `.cast("string")`, `F.lit(1)`, `F.when(cond, v).when(...).otherwise(v)`, `F.expr("SQL 식")`, `F.coalesce`. `when` 에 `otherwise` 가 없으면 어느 조건도 안 맞을 때 null.
- **null 3값 논리**: `null > 30` 은 null. `filter` 는 true 인 행만 남기므로 null 인 행은 **조건에도, 그 부정에도** 들어가지 않는다. `col == None` 은 `isNull()` 이 아니라 "항상 null 인 비교" 다. null 안전 비교는 `eqNullSafe`(SQL `<=>`). `na.drop()`, `na.fill()`, `coalesce` 로 다룬다. 집계 함수(`avg`, `count(col)`)는 null 을 건너뛰고 `count("*")` 만 포함한다.
- **ANSI 모드 (Spark 4 기본 `spark.sql.ansi.enabled=true`)**: `1/0` → `DIVIDE_BY_ZERO`, `cast('abc' as int)` → `CAST_INVALID_INPUT`, int 오버플로 → `ARITHMETIC_OVERFLOW`. null 을 원하면 `try_divide`, `try_cast`, `try_add` 같은 **try_ 계열** 을 명시적으로 쓴다. 끄면(`false`) 3.x 처럼 조용히 null.
- **정렬과 null**: 오름차순은 null 이 먼저, 내림차순은 null 이 마지막. `asc_nulls_last()`, `desc_nulls_first()` 로 바꾼다.
- **distinct / dropDuplicates**: `distinct()` 는 전 컬럼 기준, `dropDuplicates(["k"])` 는 k 기준으로 **임의의** 한 행을 남긴다 (어느 행인지 보장 없음).
- **점이 들어간 컬럼 이름**: `"a.b"` 는 구조체 `a` 의 필드 `b` 로 해석된다. `df["a.b"]` 도 마찬가지. 백틱 `` "`a.b`" `` 만이 답.

## 헷갈렸던 점 / 함정
- Spark 3.x 코드를 4.x 로 올리면 ANSI 때문에 "예전엔 null 이던 게 이제 예외" 가 된다. 마이그레이션 시 `try_*` 로 바꾸거나 설정을 끄는 선택을 **명시적으로** 한다.
- `filter(~cond)` 가 "cond 의 나머지" 가 아니다. null 인 행은 양쪽 모두에서 빠진다. 양쪽 합이 전체와 다르면 null 을 의심한다.
- `F.col("age") == None` 은 에러도 경고도 없이 0 행을 돌려준다. 반드시 `isNull()`.
- `dropDuplicates` 가 남기는 행은 비결정적이다. "최신 행" 이 필요하면 window + row_number (04장).
- `df["a.b"]` 가 백틱 대용일 거라 생각했지만 아니다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `df["a.b"]` 는 DataFrame 의 실제 컬럼 이름으로 직접 찾으므로 점이 있어도 된다.
  **실제**: `F.col` 과 똑같이 `a.b` 를 구조체 접근으로 해석해 `UNRESOLVED_COLUMN`. 백틱만 된다. (`test_sort_distinct_and_dotted_column_names`)
- **오해**: `1/0` 은 null 이다 (3.x 경험).
  **실제**: Spark 4 기본에서는 `ArithmeticException: DIVIDE_BY_ZERO`. `try_divide` 또는 `ansi.enabled=false` 여야 null. (`test_ansi_mode_is_on_by_default_in_spark4`)
- **오해**: `col == None` 은 PySpark 가 `isNull` 로 바꿔 준다.
  **실제**: `(age = NULL)` 그대로 → 0 행. (`test_null_semantics_three_valued_logic`)
- **오해**: `createDataFrame` 의 타입 추론은 첫 행만 본다.
  **실제**: 첫 행이 None 인 컬럼도 뒤 행의 문자열을 보고 `StringType` 으로 정했다. (`test_schema_from_python_values_vs_ddl_string`)

## 스스로 답해볼 질문
1. `withColumn` 을 for 문으로 100번 부르면 왜 느려지나? 대안은? (`select` 에 한 번에, 또는 `withColumns`)
2. `avg` 가 null 을 건너뛰는 것과 `na.fill(0)` 뒤 `avg` 의 차이는? 어느 쪽이 "맞는" 평균인가?
3. ANSI 모드에서 `sum` 의 Long 오버플로는 어떻게 되나? 운영 집계에 어떤 의미인가?

## 대응 테스트
- [tests/test_02_dataframe.py](../tests/test_02_dataframe.py)

## 참고
- DataFrame API: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/dataframe.html
- Column API: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/column.html
- Functions (`when`, `coalesce`, `try_divide`, `try_cast` …): https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html
- Data types: https://spark.apache.org/docs/latest/sql-ref-datatypes.html
- null 의미론: https://spark.apache.org/docs/latest/sql-ref-null-semantics.html
- ANSI compliance: https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html
- Spark 4.0 migration (ANSI 기본값): https://spark.apache.org/docs/latest/sql-migration-guide.html
