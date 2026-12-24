# 11. Spark 코드 테스트 전략: pyspark.testing, 순수 변환, 스키마 계약, 계획 검사

**한 줄 요약**: 변환을 "DataFrame → DataFrame 순수 함수" 로 쓰고 I/O 는 가장자리(`main`)에 두면, 세션 하나와 손으로 만든 작은 DataFrame 으로 빠르고 결정적인 테스트가 된다. 비교는 `pyspark.testing.assertDataFrameEqual` 로 하되 **기본값이 관대하다** (행 순서 무시, nullable 무시, float 허용 오차).

## 핵심 개념
- **구조**: `jobs/orders.py` 처럼 `latest_per_order(df)`, `user_totals(df)` 는 세션도 경로도 모른다. `main(spark, src, dst)` 만 읽고 쓴다. 테스트는 변환 함수를 직접 부르고, I/O 는 `tmp_path` 로 한 번만 검증한다.
- **세션**: JVM 기동이 수 초라 `scope="session"` fixture 하나를 공유한다 (`conftest.py`). `local[2]`, `shuffle.partitions=4`, UI off. 테스트 간 캐시/temp view/설정 변경은 fixture 가 되돌린다.
- **`assertDataFrameEqual(actual, expected, ...)`**: expected 는 DataFrame, `Row` 리스트, pandas DataFrame. 기본 `checkRowOrder=False`, `ignoreNullable=True`, `rtol=1e-5, atol=1e-8`. 값이 같아도 **타입이 다르면 `DIFFERENT_SCHEMA`** (`INT` vs `BIGINT`). 행이 다르면 `DIFFERENT_ROWS` 와 diff 출력.
- **`assertSchemaEqual(a, b, ignoreNullable=True, ignoreColumnOrder=False, ignoreColumnName=False)`**: 스키마가 계약이다. nullability 까지 잠그려면 `ignoreNullable=False`. `coalesce` 뒤 컬럼은 non-null, `sum` 은 nullable, `count` 는 non-null 이 된다.
- **빈 DataFrame 으로 스키마만 검사**: `spark.createDataFrame([], schema)` 에 변환을 적용하면 job 없이 출력 스키마가 나온다. 입력 계약 위반(없는 컬럼)은 `AnalysisException` 이 **분석 단계** 에서 바로 터지므로 action 이 필요 없다.
- **결정성**: `first()`, `collect_list`, `dropDuplicates` 는 순서 비결정. "최신 행" 은 `row_number` + 정렬 키를 **동점까지 끊을 만큼** 준다. 멱등성(`f(f(x)) == f(x)`)도 테스트한다.
- **계획을 테스트한다**: 셔플이 있으면 안 되는 변환에 `"Exchange" not in plan` 을 걸어 두면 성능 회귀를 코드 리뷰 없이 잡는다. 09장의 `PushedFilters`, `BroadcastHashJoin` 도 같은 식.
- **float**: `0.1 + 0.2 != 0.3`. 기본 허용 오차로 통과하지만 `rtol=0, atol=0` 이면 실패. 금액은 decimal 로.

## 헷갈렸던 점 / 함정
- `assertSchemaEqual` 이 nullable 차이를 통과시킨다. "nullable 까지 맞췄다" 고 믿었다면 `ignoreNullable=False` 를 명시해야 한다.
- `assertDataFrameEqual` 은 큰 DataFrame 을 둘 다 `collect()` 한다. 테스트 데이터는 수십 행으로.
- 테스트가 느린 원인은 대개 (1) 세션을 테스트마다 만들거나 (2) `shuffle.partitions=200` 그대로 두거나 (3) `inferSchema=True` 로 읽기 때문이다.
- `pythonpath = ["."]` 를 pytest 설정에 넣어야 `from jobs.orders import ...` 가 된다 (패키지 설치 없이).
- 테스트에서 설정(`spark.conf.set`)을 바꾸면 반드시 되돌린다. session 스코프 세션이라 다음 테스트로 샌다 (06장 fixture 스코프 사고).

## 오해 → 실제 (테스트로 확인)
- **오해**: `assertSchemaEqual` 은 nullable 까지 비교한다.
  **실제**: 기본 `ignoreNullable=True`. `assertDataFrameEqual` 도 같다. (`test_schema_contract_and_nullability`)
- 그 외 예측은 맞았다. 확신이 낮았던 것: 타입만 다른(`INT`/`BIGINT`) expected 는 `DIFFERENT_SCHEMA` 로 실패한다 (`ignoreColumnType=True` 를 줘야 통과); `Row` 리스트를 expected 로 줄 수 있다.

## 스스로 답해볼 질문
1. 운영 데이터의 스키마가 바뀌었을 때 가장 먼저 깨져야 하는 테스트는 무엇인가? (입력 계약 → 분석 단계 실패)
2. CI 에서 Spark 테스트를 돌릴 때 JVM 기동과 메모리를 어떻게 줄이나? (`local[1]`, `spark.driver.memory`, 세션 재사용, 테스트 분할)
3. 변환이 외부 테이블/API 에 의존하면 어디에 경계를 두고 무엇을 흉내(fake) 내나?

## 대응 테스트
- [tests/test_11_testing.py](../tests/test_11_testing.py) · 대상 코드: [jobs/orders.py](../jobs/orders.py)

## 참고
- Testing PySpark (공식 가이드): https://spark.apache.org/docs/latest/api/python/getting_started/testing_pyspark.html
- `pyspark.testing.assertDataFrameEqual`: https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.testing.assertDataFrameEqual.html
- `pyspark.testing.assertSchemaEqual`: https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.testing.assertSchemaEqual.html
- PySpark 에러 클래스 (`DIFFERENT_ROWS`, `DIFFERENT_SCHEMA`): https://spark.apache.org/docs/latest/api/python/reference/pyspark.errors.html
- pytest `pythonpath` 설정: https://docs.pytest.org/en/stable/reference/reference.html#confval-pythonpath
