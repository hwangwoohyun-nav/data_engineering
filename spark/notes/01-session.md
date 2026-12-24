# 01. SparkSession 과 실행 모델

**한 줄 요약**: Spark 는 "계획을 쌓다가(transformation) action 에서 한꺼번에 실행" 하는 엔진이다. PySpark 코드는 driver 에서 JVM 에 계획을 보내고, 실제 연산은 executor(로컬 모드에서는 같은 JVM 의 스레드)가 한다.

## 핵심 개념
- **SparkSession**: 모든 API 의 진입점. `SparkSession.builder.master(...).config(...).getOrCreate()`. 같은 프로세스에서 두 번 부르면 **기존 세션을 돌려준다** (싱글턴). `master("local[N]")` 은 N 개 스레드를 executor 처럼 쓰는 단일 JVM 모드이고, `defaultParallelism` 과 기본 파티션 수가 N 이 된다.
- **driver / executor**: driver 는 계획을 세우고 task 를 나눠 주는 쪽(파이썬 프로세스 + 그에 붙은 JVM). executor 는 task 를 실제로 도는 쪽. `collect()` 는 executor 의 결과를 driver 메모리로 가져오므로 큰 데이터에 쓰면 driver 가 죽는다.
- **transformation vs action**: `select/filter/map/join` 등은 새 DataFrame/RDD(=계획)만 만들고 아무것도 실행하지 않는다. `count/collect/show/write` 같은 action 이 호출돼야 job 이 생기고 실행된다. action 마다 **처음부터 다시 계산** 한다 (캐시하지 않으면, 07장).
- **DataFrame 은 불변**: `df.select(...)` 는 `df` 를 바꾸지 않고 새 DataFrame 을 돌려준다.
- **job / stage / task**: action 하나가 job 을 만들고, 셔플 경계마다 stage 로 나뉘고, stage 는 파티션 수만큼 task 로 쪼개진다. 단, **AQE(Adaptive Query Execution, 기본 ON)** 는 셔플 스테이지를 하나씩 실행하면서 통계를 보고 다음 계획을 조정하므로, 셔플이 있는 action 하나가 **job 여러 개** 로 보인다.
- **explain**: `df.explain()` 은 물리 계획을 **stdout 에 출력** 하고 `None` 을 돌려준다. `explain(mode="extended")` 로 Parsed → Analyzed → Optimized → Physical 네 단계를 본다 (09장에서 자세히).
- **설정의 세 층**:
  - 런타임 SQL 설정 (`spark.sql.shuffle.partitions` 등): `spark.conf.set` 으로 세션 도중에 바꿀 수 있다.
  - 정적 SQL 설정 (`spark.sql.warehouse.dir`, `spark.sql.extensions` 등): 세션이 뜬 뒤 바꾸면 `CANNOT_MODIFY_STATIC_CONFIG`.
  - 코어 설정 (`spark.driver.memory`, `spark.executor.*`): `CANNOT_MODIFY_CONFIG`.
  - 예외: `spark.master` 는 `conf.set` 이 **에러 없이 통과하지만 아무 효과가 없다** (아래 함정).
- **Row**: `collect()` 결과는 `pyspark.sql.Row` 리스트. `r.col`, `r["col"]`, `r.asDict()`. JVM Long 은 Python `int` 로 온다.

## 헷갈렸던 점 / 함정
- `explain()` 의 반환값을 문자열로 쓰려다 `TypeError: argument of type 'NoneType'`. 계획 문자열이 필요하면 `capsys` 로 stdout 을 잡거나 `df._jdf.queryExecution().toString()` 을 쓴다.
- Spark UI 는 테스트에서 `spark.ui.enabled=false` 로 꺼 둔다. 포트 4040 충돌과 기동 시간 때문. 직접 보고 싶으면 fixture 에서 켜고 http://localhost:4040.
- `spark.master` 를 세션 도중 `conf.set` 하면 조용히 성공한다. `spark.conf.get` 은 바뀐 값을 돌려주지만 `sparkContext.master` 는 그대로다. "설정을 바꿨는데 안 먹는다" 의 전형적인 형태. 마스터·메모리·코어 설정은 **세션을 만들기 전에** `builder.config(...)` 또는 `spark-submit --conf` 로 넣는다.
- 로컬 모드에서도 JVM 기동에 3~5초가 걸린다. 테스트는 세션 fixture 를 `scope="session"` 으로 한 번만 만든다.
- `spark.sql.shuffle.partitions` 기본값 200 은 작은 데이터에서 task 200개를 만들어 느리기만 하다. 테스트 fixture 에서 4 로 낮췄다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `df.explain()` 은 계획 문자열을 반환한다.
  **실제**: stdout 에 출력하고 `None` 을 반환한다. (`test_explain_prints_plan_and_returns_none`)
- **오해**: action 하나는 job 하나다.
  **실제**: 셔플이 없는 `collect()` 는 job 1개지만, `count()` 는 부분집계 → 셔플 → 최종집계라 AQE 가 켜진 상태에서 **job 2개** 가 생긴다. AQE 를 끄면 1개. (`test_dataframe_is_immutable_and_each_action_is_a_job`)
- **오해**: `spark.master` 를 세션 도중 바꾸면 다른 정적 설정처럼 `AnalysisException` 이 난다.
  **실제**: 에러 없이 저장되지만 `sparkContext.master` 는 `local[2]` 그대로. 반면 `spark.sql.warehouse.dir` 와 `spark.driver.memory` 는 예외가 난다. (`test_runtime_conf_can_change_but_static_conf_cannot`)
- **오해**: transformation 을 걸어 두면 뒤의 action 들이 그 결과를 공유한다.
  **실제**: `map(touch)` 뒤 `count()` 를 두 번 부르면 `touch` 가 10번 불린다. action 마다 재계산. (`test_transformation_is_lazy_and_action_runs`)

## 스스로 답해볼 질문
1. `collect()` 와 `show()` 와 `write` 는 모두 action 인데 driver 메모리 사용량이 어떻게 다른가?
2. AQE 가 셔플 스테이지마다 job 을 쪼개는 이유는? 그 덕에 무엇을 조정할 수 있나? (09장)
3. `local[2]` 에서 파티션이 2개인 `range(10)` 을 `count()` 하면 task 는 몇 개 생기나? AQE 가 꺼져 있을 때와 켜져 있을 때 각각.

## 대응 테스트
- [tests/test_01_session.py](../tests/test_01_session.py) · 공용 fixture: [tests/conftest.py](../tests/conftest.py)

## 참고
- Quickstart (DataFrame): https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_df.html
- SparkSession API: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/spark_session.html
- RDD Programming Guide — transformations / actions / lazy: https://spark.apache.org/docs/latest/rdd-programming-guide.html#rdd-operations
- Configuration (static vs runtime): https://spark.apache.org/docs/latest/configuration.html
- Runtime SQL config (`spark.conf`): https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.conf.RuntimeConfig.html
- AQE: https://spark.apache.org/docs/latest/sql-performance-tuning.html#adaptive-query-execution
- Cluster mode overview (driver/executor): https://spark.apache.org/docs/latest/cluster-overview.html
