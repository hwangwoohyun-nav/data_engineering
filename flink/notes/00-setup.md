# 00. 환경 설정: PyFlink 와 로컬 MiniCluster

**한 줄 요약**: PyFlink 는 `pip install apache-flink` 하나로 Flink 런타임(jar) 까지 들어오고, 클러스터 없이 `execute()` 하면 같은 JVM 안에 MiniCluster 를 띄워 돈다. Java 17 만 있으면 된다.

## 핵심 개념
- **apache-flink 2.4.0** (2026-12-20 릴리스). Python 3.9~3.13 휠 제공. 이 레포는 Python 3.12 로 고정.
- **Java**: PyFlink 는 Py4J 로 JVM 을 띄워 Flink 런타임을 돌린다. 이 환경은 OpenJDK 17. JVM(gateway)은 **프로세스당 한 번** 뜨고 (`pyflink.java_gateway.get_gateway()`), 이후 `execute()` 마다 MiniCluster 가 그 JVM 안에서 뜬다.
- **두 API, 두 진입점**:
  - DataStream API: `StreamExecutionEnvironment.get_execution_environment(Configuration)`. 로컬에서 부르면 LocalStreamEnvironment 가 되어 MiniCluster 로 실행.
  - Table API / SQL: `TableEnvironment.create(EnvironmentSettings.in_batch_mode() | in_streaming_mode())`.
- **실행 모드**: DataStream 은 `env.set_runtime_mode(RuntimeExecutionMode.BATCH|STREAMING)`. 기본은 STREAMING. 유한 소스(`from_collection`)를 BATCH 로 돌리면 결과를 `execute_and_collect()` 로 한 번에 모을 수 있다.
- **병렬도**: `env.set_parallelism(2)` 또는 Table 은 `tenv.get_config().set("parallelism.default", "2")`. 테스트 fixture 에서 2 로 고정했다 (`tests/conftest.py`).

## 헷갈렸던 점 / 함정
- `uv sync` 가 50초 가까이 걸린다. apache-flink 휠이 Flink 런타임 jar 를 통째로 포함(수백 MB)하기 때문. `.venv/lib/python3.12/site-packages/pyflink/lib/` 에 jar 들이 있다.
- 첫 `execute()` 는 JVM + MiniCluster 기동으로 4~5초, 같은 프로세스의 두 번째부터는 2초 안팎. 테스트마다 env 를 새로 만들어도 JVM 은 재사용되므로 부담이 작다.
- `map(lambda ...)` 같은 Python 함수는 JVM 이 아니라 **별도 Python worker 프로세스** 에서 돈다 (10장). 테스트에서 전역 변수/카운터로 "몇 번 불렸나" 를 세려 하면 안 보인다. 이 점은 Spark 의 accumulator 와 다르다.
- 로그가 많다. pytest 출력에서 `WARNING`/`log4j` 줄은 무시해도 된다.

## 오해 → 실제
- (환경 확인 장이라 예측 항목 없음)

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py) · 공용 fixture: [tests/conftest.py](../tests/conftest.py)

## 참고
- PyFlink 설치: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/installation/
- PyFlink DataStream 튜토리얼: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/datastream_tutorial/
- PyFlink Table API 튜토리얼: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/table_api_tutorial/
- 실행 모드(BATCH/STREAMING): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/execution_mode/
- PyPI: https://pypi.org/project/apache-flink/
