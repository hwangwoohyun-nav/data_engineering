# 10. Python UDF: scalar / pandas / table / aggregate, 그리고 UDF 가 실제로 도는 곳

**한 줄 요약**: `@udf`(행 하나), `func_type="pandas"`(배치 Series), `@udtf`(행 → 여러 행), `udaf`(집계) 네 가지. 집계는 모드 제약이 있고(일반 UDAF 는 스트리밍만, pandas UDAF 는 배치만), UDF 는 로컬 실행에선 드라이버 Python 프로세스(loopback), `python.execution-mode=thread` 면 JVM 안에서 돈다.

## 핵심 개념
- **scalar UDF**: `@udf(result_type=DataTypes.INT())` 데코레이터, `udf(lambda …, result_type=…)`, `ScalarFunction` 서브클래스(`open`/`eval`) 세 가지 작성법. Table API 에서는 바로 호출, SQL 에서는 `create_temporary_function("name", f)` 뒤 사용. `None` 은 알아서 걸러지지 않으니 함수 안에서 처리한다.
- **pandas UDF**: `func_type="pandas"`. 행마다가 아니라 **배치(pandas.Series) 한 번**에 호출된다(3행 입력에 `Series:3` 이 3번 — 호출은 1번). 벡터 연산이면 훨씬 빠르다. 입력/출력 모두 Series.
- **table function (UDTF)**: `@udtf(result_types=[…])` 제너레이터. `t.join_lateral(f(col).alias("w","n"))` 은 결과 없는 행을 버리고, `left_outer_join_lateral` 은 `None` 으로 남긴다. SQL 은 `FROM t, LATERAL TABLE(f(s)) AS T(w, n)`.
- **aggregate function (UDAF)**: `AggregateFunction` 서브클래스(`create_accumulator`/`accumulate`/`get_value` + `get_result_type`/`get_accumulator_type`) 를 `udaf()` 로 감싼다. pandas UDAF 는 `udaf(lambda v: v.mean(), func_type="pandas")`.
- **모드 제약**: 일반(비 pandas) UDAF 는 **스트리밍 전용**(`non-Pandas UDAFs are not supported in batch mode`), pandas UDAF 는 **배치 전용**(`Pandas UDAFs are not supported in streaming mode`). 윈도우 집계로 바꿔도 같다.
- **어디서 도는가**: 로컬 MiniCluster + `python.execution-mode=process`(기본) 는 사실 **loopback** — 별도 worker 프로세스가 아니라 드라이버 Python 프로세스의 스레드에서 돈다(`python.loopback-server.address` 가 설정된다). 그래서 로컬에서는 모듈 전역 리스트가 갱신되고 subtask 수만큼 스레드가 보인다. `thread` 모드는 JVM 에 내장된 Python 인터프리터(pemja) 에서 돌아 `os.getpid()` 가 JVM 의 pid 다. 클러스터 배포에서는 process 모드가 진짜 별도 worker 프로세스(Beam) 라 전역 상태를 공유할 수 없다 — CLAUDE.md 의 "전역 카운터로 호출 횟수를 셀 수 없다" 는 거기 기준.
- **thread 모드의 의존성**: 내장 인터프리터는 `tests/` 를 `sys.path` 에 갖고 있지 않아 모듈에 정의한 UDF 클래스를 `ModuleNotFoundError` 로 못 찾는다. `tenv.add_python_file(__file__)` 로 올린다(`__main__` 에 정의한 함수는 값으로 pickle 되어 문제가 없다).

## 헷갈렸던 점 / 함정
- **SQL 함수 이름이 내장 함수와 겹치면** `Function 'split' cannot be used as a table function` — 등록은 되지만 호출이 내장 `SPLIT` 으로 해석된다. 접두어를 붙인다(`my_words`).
- **잘못된 result_type** 은 실행 때(`Job execution failed`) 터진다. 02장의 output_type 과 같다.
- **로컬 기본 병렬도는 CPU 코어 수**(이 머신 48). 셔플(GROUP BY) 이 있는 잡을 그대로 돌리면 MiniCluster 네트워크 버퍼가 모자라 `Insufficient number of network buffers: required 49, but only 39 available` 로 실패한다. 같은 JVM 에서 앞서 MiniCluster 를 한 번 돌린 뒤에는 실패 대신 **멈춰 버려서** 찾는 데 오래 걸렸다. 테스트는 항상 `parallelism.default` 를 작게 고정한다(conftest 는 2). 48 케이스는 새 프로세스에서 돌려 확인한다.
- 테스트 안에서 PyFlink 를 subprocess 로 띄울 때는 `-I` 없이 `sys.path` 에 tests/ 를 넣고, 환경에서 `PYFLINK_*` 를 빼서 깨끗이 시작한다.

## 오해 → 실제
- **오해**: 일반 Python UDAF 는 배치/스트리밍 어디서나 된다.
  **실제**: 스트리밍 전용. 배치는 pandas UDAF 만. 반대로 pandas UDAF 는 스트리밍에서 안 된다. (`test_general_udaf_is_streaming_only_and_pandas_udaf_is_batch_only`)
- **오해**: process 모드면 로컬에서도 UDF 가 별도 프로세스에서 돈다.
  **실제**: 로컬(MiniCluster) 은 loopback — 드라이버 프로세스의 스레드. 전역 리스트가 갱신된다. (`test_local_process_mode_is_loopback_and_thread_mode_runs_in_the_jvm`, `test_loopback_shares_module_globals_with_the_driver`)
- **오해**: thread 모드는 설정 하나만 바꾸면 된다.
  **실제**: 모듈에 정의한 UDF 는 `add_python_file` 없이는 `ModuleNotFoundError`. (같은 테스트)
- **오해**: pandas UDF 는 행마다 호출되고 타입만 Series 다.
  **실제**: 배치 한 번에 호출된다 — 3행이 `Series:3` 한 번. (`test_pandas_udf_receives_a_whole_batch_as_series`)

## 스스로 답해볼 질문
1. 스트리밍에서 pandas 의 벡터 성능이 필요하면? (pandas scalar UDF 는 스트리밍에서도 된다 — 집계만 안 된다.)
2. `python.fn-execution.bundle.size` 가 pandas UDF 의 배치 크기와 어떤 관계인가? 04장에서 1 로 줄였던 이유를 떠올려 보자.
3. thread 모드는 직렬화를 줄여 빠르지만 GIL 을 JVM 스레드들이 공유한다. 어떤 UDF 에서 이득이 사라지나?

## 대응 테스트
- [tests/test_10_udf.py](../tests/test_10_udf.py)

## 참고
- 일반 UDF (scalar/table/aggregate): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/table/udfs/python_udfs/
- 벡터화(pandas) UDF: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/table/udfs/vectorized_python_udfs/
- 실행 모드 process/thread: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/python_execution_mode/
- 의존성 관리 (add_python_file, python.files): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/dependency_management/
- Python 설정 키 (python.execution-mode, bundle.size): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/python_config/
