# 08. UDF: Python UDF / Arrow UDF / pandas UDF, 옵티마이저와의 관계

**한 줄 요약**: UDF 는 "Spark 가 모르는 함수" 라 옵티마이저가 안을 못 보고(필터 푸시다운 불가) 행을 Python 워커로 보내야 한다. Spark 4 는 일반 `udf` 도 **Arrow 로 직렬화** 하는 것이 기본이라(`spark.sql.execution.pythonUDF.arrow.enabled=true`) 3.x 식 pickle UDF 와 동작이 다르다: 타입 불일치가 null 이 아니라 **예외** 다. 가능하면 내장 함수, 안 되면 `pandas_udf`.

## 핵심 개념
- **`udf(f, returnType)`**: returnType 기본 `StringType`. null 입력은 **그대로 `None` 으로 들어온다** (직접 처리하지 않으면 `AttributeError` 가 `PythonException` 으로 올라온다).
- **Arrow UDF (4.x 기본)**: 물리 계획 `ArrowEvalPython`. 반환값을 선언 타입으로 Arrow 캐스트하므로 문자열을 `IntegerType` 으로 선언하면 `ArrowInvalid` 예외, int 범위 초과도 예외. 명시적으로는 `udf(..., useArrow=True)`.
- **legacy pickle UDF**: 설정을 `false` 로 끄면 `BatchEvalPython`. 타입 불일치는 **조용히 null**, int 오버플로는 **0 으로 잘린다** (null 조차 아니다). 3.x 코드를 올릴 때 "예전엔 조용히 넘어가던 데이터 오류가 터진다" 를 예상할 것.
- **설정은 `udf()` 호출 시점에 굳는다**: 이미 만든 udf 객체는 나중에 설정을 바꿔도 eval 타입이 안 바뀐다. 바꾸려면 udf 를 다시 만든다.
- **옵티마이저의 블랙박스**: `filter(udf(...))` 는 `PushedFilters: []` 로 파일 스캔까지 못 내려간다. 내장 `F.length(...) > 1` 은 `DataFilters` 로 내려간다. UDF 앞에 내장 필터를 두어 행 수를 먼저 줄이는 것이 기본 전략.
- **`pandas_udf`**: `pd.Series → pd.Series` 타입 힌트로 종류를 정한다. 배치(Arrow 레코드 배치) 단위로 벡터 연산, null 은 pandas 가 전파. `Series → 스칼라` 면 집계 UDF 로 `agg`/`groupBy` 에 쓴다.
- **`groupBy().applyInPandas(f, schema)`**: 그룹 하나를 `pd.DataFrame` 으로 받아 `pd.DataFrame` 으로 돌려준다 (그룹 전체가 메모리에 올라온다). **`mapInPandas(f, schema)`**: 파티션을 배치 이터레이터로 받는다 (스트리밍 가능).
- **성능 (local[2], 5M 행, `x*2+1`)**: 내장 0.04s < pandas_udf 0.27s ≈ Arrow udf 0.37s < legacy udf 0.64s. Arrow 기본값 덕에 일반 udf 와 pandas_udf 의 격차가 줄었다. 내장 함수와의 격차(약 7~10배)는 여전하다.

## 헷갈렸던 점 / 함정
- pandas 3.x 를 설치하면 `PySpark does not yet fully support pandas >= 3.0.0` 경고가 난다 (pyspark 4.3.0 기준). `pandas==2.3.3` 으로 고정했다.
- "udf 가 느린 이유는 pickle" 이라는 설명은 4.x 기본에서는 반만 맞다. 이제 병목은 Arrow 변환 + Python 호출 자체이고, 내장 함수는 JVM 코드 생성으로 그 왕복이 아예 없다.
- UDF 안의 예외는 `PythonException` 으로 감싸져 driver 에 도착하고 스택 트레이스가 길다. `match=` 로 원인 예외 이름을 잡는다.
- `applyInPandas` 는 그룹 키가 편중되면 한 그룹이 executor 메모리를 넘친다. 그룹 크기를 먼저 확인.

## 오해 → 실제 (테스트로 확인)
- **오해**: 일반 `udf` 는 pickle 행 단위 실행(`BatchEvalPython`) 이고 `pandas_udf` 만 Arrow 다.
  **실제**: Spark 4.3 기본값은 일반 udf 도 `ArrowEvalPython`. (`test_udf_is_a_black_box_to_the_optimizer`, `test_pandas_udf_is_vectorized_and_uses_arrow`)
- **오해**: returnType 과 다른 값을 돌려주면 조용히 null 이 된다.
  **실제**: Arrow 기본에서는 `ArrowInvalid` 예외. legacy 로 끄면 null, 그리고 int 오버플로는 null 이 아니라 **0**. (`test_return_type_mismatch_arrow_raises_but_legacy_returns_null`)
- **오해**: `spark.conf.set(ARROW_UDF, "false")` 하면 이미 만든 udf 도 다음 실행부터 legacy 로 돈다.
  **실제**: udf 객체는 생성 시점 설정을 유지한다. 새로 만들어야 바뀐다. (같은 테스트, `test_udf_is_a_black_box_to_the_optimizer`)
- **오해**: legacy udf 는 pandas_udf 보다 10배 이상 느리다.
  **실제**: 이 간단한 식에서는 약 2배(0.64s vs 0.27s). 내장 함수 대비는 약 15배. (`test_legacy_row_udf_is_slower_than_arrow_and_pandas`)

## 스스로 답해볼 질문
1. udf 에 `asNondeterministic()` 을 붙이면 옵티마이저가 무엇을 하지 않게 되나? 어떤 udf 에 붙여야 하나?
2. Python 워커 프로세스는 executor 당 몇 개 뜨고 어떻게 재사용되나? (`spark.python.worker.reuse`)
3. `mapInPandas` 로 외부 API 를 호출하는 배치 작업을 설계한다면 배치 크기(`spark.sql.execution.arrow.maxRecordsPerBatch`)를 어떻게 정하나?

## 대응 테스트
- [tests/test_08_udf.py](../tests/test_08_udf.py)

## 참고
- `pyspark.sql.functions.udf` (useArrow): https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.udf.html
- Arrow-optimized Python UDF: https://spark.apache.org/docs/latest/api/python/user_guide/sql/arrow_pandas.html#arrow-python-udfs
- pandas UDF / applyInPandas / mapInPandas: https://spark.apache.org/docs/latest/api/python/user_guide/sql/arrow_pandas.html
- `pandas_udf`: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.pandas_udf.html
- 지원 pandas/pyarrow 버전: https://spark.apache.org/docs/latest/api/python/getting_started/install.html#dependencies
- Spark 4 migration (Arrow UDF 기본값): https://spark.apache.org/docs/latest/api/python/migration_guide/pyspark_upgrade.html
