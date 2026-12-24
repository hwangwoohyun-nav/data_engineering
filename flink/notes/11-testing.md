# 11. 테스트 전략과 디버깅: 결정적 테스트, explain, REST(Web UI) 로 잡 들여다보기

**한 줄 요약**: 상태 없는 함수는 클러스터 없이 그냥 호출해 테스트하고, 파이프라인은 MiniCluster 에서 `execute_and_collect` 로 모아 `sorted`/`limit` 로 결정적으로 만든다. 계획은 `explain(ExplainDetail…)`, 돌고 있는 잡은 REST API(`rest.port`) 로 vertex 상태·사용자 메트릭·잡 파라미터를 본다.

## 핵심 개념
- **단위 테스트**: `ProcessFunction.process_element(value, ctx)` 는 제너레이터라 `list(f.process_element("a b", None))` 로 결과를 받는다. `MapFunction.map` 도 그냥 호출. PyFlink 에는 Java 의 TestHarness 가 없어 **상태/타이머가 있는 함수는 MiniCluster 로** 돌려야 한다(06장 패턴).
- **결정적으로 만들기**: 병렬도 1 이면 `from_collection` 순서가 유지된다. 병렬도 2 이상은 키마다 subtask 가 달라 **키 간 순서를 믿지 말고 `sorted`** 로 비교한다(같은 키 안의 순서는 유지, 05장). 무한 소스는 `execute_and_collect(limit=n)` 이 n 개를 받고 잡을 취소한다.
- **explain**: `table.explain()` 은 AST / Optimized Physical Plan / Optimized Execution Plan 세 섹션. `ExplainDetail.CHANGELOG_MODE`(각 노드가 내는 RowKind, 집계는 `[I,UA]`), `ESTIMATED_COST`(rowcount, cumulative cost), `JSON_EXECUTION_PLAN`(물리 실행 계획 JSON) 은 명시해야 나온다. `tenv.explain_sql(sql)` 도 같다. DataStream 은 `env.get_execution_plan()`(JSON) — 체인된 Python 연산자가 `"Map, Map, Map"` 처럼 한 노드로 보인다(`print()` 가 변환용 Map 하나를 더 끼운다).
- **REST API = Web UI 의 데이터**: `rest.port` 를 주면 MiniCluster 도 REST 서버를 띄운다(`execute_async` 로 돌리는 동안). `/jobs/overview`, `/jobs/<jid>`(vertex 별 병렬도/상태), `/jobs/<jid>/vertices/<vid>/metrics`(메트릭 id 목록), `?get=id1,id2`(값), `/jobs/<jid>/config`(`user-config` 에 `set_global_job_parameters` 값), `/jobmanager/config`. 메트릭 id 는 `<subtask>.<operator name>.<metric>` 꼴이라 `.name("counting")` 을 붙여 두면 찾기 쉽다.
- **사용자 메트릭**: `open(ctx)` 에서 `ctx.get_metrics_group().counter("my_counter")`, `map` 에서 `.inc()`. 분산 환경에서 "몇 번 호출됐나" 는 전역 변수가 아니라 이 카운터로 센다. `ctx.get_job_parameter("key", default)` 로 잡 파라미터를 읽고 `ctx.get_index_of_this_subtask()` 로 subtask 를 식별한다.
- **print 디버깅**: 로컬(loopback, 10장) 에서는 UDF 의 `print` 가 드라이버 stdout 으로 와서 pytest `capsys` 에 잡힌다. 클러스터에선 TaskManager 의 Python worker 로그로 간다.

## 헷갈렸던 점 / 함정
- **메트릭은 바로 안 보인다**: REST 의 메트릭은 fetcher 가 주기적으로(기본 10초) 모아 온다. 잡 시작 직후 조회하면 목록이 비어 있다. 폴링한다.
- **잡이 취소되면 MiniCluster 도 내려간다**(01장). `cancel().result()` 직후 `get_job_status()` 는 `CANCELED` 를 주거나 `MiniCluster is not yet running or has already been shut down` 을 던진다 — 둘 다 허용해야 안정적이다.
- UDF 안의 `logging` 은 loopback 에서도 pytest `caplog` 에 잡혔다 안 잡혔다 한다. 디버깅은 `print`(로컬) 나 메트릭(어디서나) 으로.
- `rest.port` 를 고정하면 09장처럼 좀비 JVM 이 포트를 쥘 수 있다. 테스트는 빈 포트를 골라 쓴다.

## 오해 → 실제
- **오해**: `explain()` 에 changelog 모드와 비용이 기본으로 나온다.
  **실제**: `ExplainDetail` 을 넘겨야 나온다. 기본은 세 섹션의 트리뿐. (`test_explain_shows_three_sections_and_details_are_opt_in`)
- **오해**: `execute_and_collect` 는 입력 순서대로 돌려준다.
  **실제**: 병렬도 1 에서만. 병렬도 2 의 keyed 파이프라인은 키 간 순서가 섞여 `sorted` 로 비교해야 한다. (`test_deterministic_patterns_order_sort_and_limit`)
- **오해**: 로컬 MiniCluster 에는 REST/Web UI 가 없다.
  **실제**: `rest.port` 를 주면 뜬다. vertex 상태, 사용자 카운터 값, 잡 파라미터까지 REST 로 읽었다. (`test_rest_api_exposes_running_job_metrics_and_stdout_reaches_the_driver`)

## 스스로 답해볼 질문
1. 상태가 있는 `KeyedProcessFunction` 을 MiniCluster 없이 테스트하고 싶다면 무엇을 가짜로 만들어야 하나? (RuntimeContext, state descriptor, timer service)
2. 메트릭 카운터와 `numRecordsIn` 의 차이는? 체인된 연산자 사이의 `numRecordsIn` 이 0 인 이유는?
3. Web UI 의 backpressure 표시는 어느 REST 경로에서 오나? (`/jobs/<jid>/vertices/<vid>/backpressure`)

## 대응 테스트
- [tests/test_11_testing.py](../tests/test_11_testing.py)

## 참고
- REST API: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/ops/rest_api/
- 메트릭 (사용자 메트릭, 스코프, REST 조회): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/ops/metrics/
- Table explain / ExplainDetail: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/sql/explain/
- PyFlink 디버깅 (print/logging/원격 디버그): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/debugging/
- 테스트 가이드 (Java 기준, TestHarness): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/testing/
