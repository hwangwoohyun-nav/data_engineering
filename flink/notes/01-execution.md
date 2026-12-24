# 01. 실행 모델: lazy 그래프, execute, BATCH vs STREAMING, 병렬도와 체이닝

**한 줄 요약**: DataStream 연산은 계획(StreamGraph)만 쌓고 `execute()`/`execute_and_collect()` 에서 JobGraph 로 바뀌어 MiniCluster 에 제출된다. 같은 파이프라인이라도 STREAMING 모드는 이벤트마다 결과를 내보내고 BATCH 모드는 최종값만 낸다.

## 핵심 개념
- **lazy**: `from_collection → map → ...` 은 transformation 목록에 쌓일 뿐 실행되지 않는다. `env.get_execution_plan()` 으로 StreamGraph 를 JSON 으로 볼 수 있다 (노드 타입·병렬도·`ship_strategy`).
- **StreamGraph → JobGraph**: 제출 직전에 체이닝 가능한 연산자들이 하나의 JobVertex (`"Map -> Sink"`) 로 합쳐진다. PyFlink 는 그 전에 **Python 연산자끼리 먼저 하나로 묶는** 최적화(`PythonOperatorChainingOptimizer`)를 한 번 더 한다. 그래서 `map.filter.map` 은 JobGraph 에서 `"Map, Filter, Map -> Sink"` 한 vertex 다 (쉼표 = Python 체인, `->` = Flink 체인).
- **체인이 끊기는 조건**: 병렬도가 바뀔 때, `key_by`/`rebalance` 같은 재분배가 있을 때, `disable_chaining()`/`start_new_chain()` 을 부를 때. `env.disable_operator_chaining()` 은 Flink 체인(`->`)만 끊고 Python 체인(`,`)은 그대로다.
- **ship_strategy**: 같은 병렬도의 체인 안은 `FORWARD`, 병렬도가 달라지면 `REBALANCE`(round-robin), `key_by` 뒤는 `HASH`.
- **병렬도**: `env.set_parallelism(n)` 이 기본값, 연산자마다 `.set_parallelism()` 으로 덮어쓴다. `from_collection` 은 **비병렬 소스(병렬도 1)** 라 다음 연산자로 REBALANCE 된다. `max_parallelism` 은 기본 -1(미설정).
- **execute vs execute_and_collect**:
  - `env.execute(name)` → `JobExecutionResult` (job id, net runtime). transformation 목록을 **비운다**. 한 번 더 부르면 `No operators defined in streaming topology`.
  - `ds.execute_and_collect(limit=None)` → 결과를 driver 로 가져오는 iterator. 목록을 비우지 않아 같은 DataStream 으로 다시 돌릴 수 있다.
  - `env.execute_async()` → `JobClient`. 로컬에서는 잡이 끝나면 MiniCluster 가 내려가 그 뒤 `get_job_status()` 는 `IllegalStateException`.
  - 싱크 없이 `execute()` 해도 에러는 없다 (Python 연산자가 있으면 그래프가 있으니 돈다).
- **RuntimeExecutionMode**: 기본 STREAMING. 유한 소스는 STREAMING 에서도 끝난다. 차이는 **출력 방식과 실행 방식**: STREAMING 은 `key_by().reduce()` 가 이벤트마다 누적값을 내보내고 모든 연산자가 동시에 뜬다. BATCH 는 키별 최종값만 내고, 셔플을 블로킹으로 하며 stage 단위로 돈다.
- **순서**: 한 subtask 안에서는 입력 순서가 유지되지만, 병렬도 2 로 REBALANCE 되면 전체 출력 순서는 보장되지 않는다. 순서가 필요하면 병렬도 1 또는 키 단위 순서(key_by)만 믿는다.
- **subtask 정보**: `MapFunction.open(ctx)` 의 `ctx.get_index_of_this_subtask()` 로 지금 몇 번째 병렬 인스턴스인지 안다.

## 헷갈렸던 점 / 함정
- `get_execution_plan()` 의 `nodes` 는 토폴로지 순이 아니라 **노드 ID 순** 이다. 체이닝 최적화로 ID 가 재배치돼 `key_by` 뒤 Map 이 앞에 나오기도 한다. 테스트에서는 타입→전략 dict 로 바꿔 비교했다.
- `DataStream.get_parallelism()` 은 없다. `set_parallelism()` 만 있고, 읽으려면 `ds._j_data_stream.getParallelism()`.
- JobGraph 를 Python 에서 보려면 `env._generate_stream_graph(False).getJobGraph().getVerticesAsArray()`. `getVertices()` 는 Java Iterable 이라 Python `for` 로 못 돈다.
- Spark 와 다른 점: Spark 는 action 마다 처음부터 재계산하고 job/stage/task 로 나뉜다. Flink 는 STREAMING 모드에서 모든 연산자가 **동시에** 떠 있는 장기 실행 잡이고, "stage" 개념은 BATCH 모드에서만 비슷하게 나타난다.
- `execute_and_collect(limit=3)` 로 일찍 끊으면 Beam worker 의 gRPC `CANCELLED: Multiplexer hanging up` 스택이 로그에 찍히지만 정상이다.

## 오해 → 실제
- **오해**: `key_by().reduce()` 는 키별로 합친 값 하나를 낸다 (Spark `reduceByKey` 처럼).
  **실제**: STREAMING 모드에선 `('a',1),('a',3),('b',5),('a',6)` 처럼 이벤트마다 누적값을 내보낸다. BATCH 모드로 바꿔야 `('a',6),('b',5)`. (`test_streaming_reduce_emits_every_update_but_batch_emits_final_only`)
- **오해**: `env.disable_operator_chaining()` 하면 map 과 filter 가 각각 별도 vertex 가 된다.
  **실제**: `"Map, Filter"` 한 vertex 다. Python 연산자 간 묶기는 Flink 체이닝과 별개의 최적화라 안 풀린다. 연산자 단위로 끊으려면 `.disable_chaining()` 을 그 연산자에 붙인다. (`test_python_operators_chain_into_one_vertex_and_how_to_break_it`)
- **오해**: `from_collection` 소스도 env 병렬도(2) 로 돈다.
  **실제**: 병렬도 1 인 비병렬 소스이고 다음 연산자로 REBALANCE 된다. 그래서 `map` 의 출력 순서가 `[0,2,4,…,1,3,5,…]` 처럼 섞인다. (`test_graph_is_lazy_and_plan_shows_source_parallelism_one`, `test_rebalance_round_robins_and_each_subtask_keeps_order`)
- **오해**: `execute()` 와 `execute_and_collect()` 모두 실행 후 그래프를 비운다.
  **실제**: `execute()` 만 비운다. `execute_and_collect()` 는 같은 DataStream 으로 두 번 돌릴 수 있다. (`test_execute_clears_graph_but_execute_and_collect_does_not`)
- **오해**: `execute_async()` 의 JobClient 로 잡이 끝난 뒤에도 상태(FINISHED)를 조회할 수 있다.
  **실제**: 로컬 MiniCluster 는 잡 종료와 함께 내려가 `MiniCluster is not yet running or has already been shut down`. 상태 조회는 실행 중에만. (`test_execute_returns_result_and_minicluster_dies_with_the_job`)

## 스스로 답해볼 질문
1. STREAMING 모드에서 `key_by().reduce()` 의 중간 결과를 그대로 싱크에 쓰면 어떤 문제가 생기나? 어떤 싱크가 이를 올바르게 처리하나? (03장 changelog, 09장)
2. 병렬도 2 짜리 `map` 뒤에 병렬도 2 `filter` 를 두면 체인이 되는데, 둘 사이에 `rebalance()` 를 넣으면 무엇이 달라지고 언제 그렇게 해야 하나?
3. `max_parallelism` 을 미리 정해 두지 않으면 나중에 무엇이 곤란해지나? (07장)

## 대응 테스트
- [tests/test_01_execution.py](../tests/test_01_execution.py)

## 참고
- 실행 모드 (BATCH/STREAMING): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/execution_mode/
- DataStream 개요 (lazy evaluation, execute): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/overview/
- 병렬도: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/execution/parallel/
- 연산자 체이닝 / 태스크 슬롯: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/concepts/flink-architecture/#tasks-and-operator-chains
- 물리 파티셔닝 (rebalance/forward 등): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/operators/overview/#physical-partitioning
- PyFlink StreamExecutionEnvironment API: https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/reference/pyflink.datastream/stream_execution_environment.html
